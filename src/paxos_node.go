package paxocache

import (
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	mapset "github.com/deckarep/golang-set/v3"
)

const (
	SLOT_BACKFILL_MIN_INTERVAL = time.Second
	SLOT_BACKFILL_MAX_INTERVAL = 2 *  time.Second
)

// Handles Multipaxos for one log
type PaxosNode[TOp comparable, TRes any] struct {
	PaxosPersistentData[TOp, TRes]

	mutex sync.Mutex

	client    PaxosClient[TOp]
	logger    *slog.Logger
	persistor PaxosPersistor[TOp, TRes]

	// Ballot we're using to claim leadership
	LeaderBallot *Ballot
	// Our pool for determining current leadership
	LeadershipVoters mapset.Set[string]
	// Who's promised our latest leader ballot
	BallotPromisedBy mapset.Set[string]
	// Acceptances we've seen while taking leadership
	PhaseOneAcceptances map[uint64]Slot[TOp]
	RecoveredSlots      mapset.Set[uint64]

	// Tracks proposals we're coordinating
	PendingAcceptances map[uint64]PendingSlot[TOp]

	ProcessOperation func(op TOp, prev TRes) TRes
	// Mutex is NOT locked while this runs!
	onCommit func(op TOp, from string)

	hasCachedState bool
	CachedSlot uint64
	CachedState TRes

	missingSlots mapset.Set[uint64]
	highestMissingSlot uint64
	requestedSlotBackfillAt time.Time

	closed sync.Once
	backfillWg sync.WaitGroup
	done chan struct{}
}

func NewPaxosNode[TOp comparable, TRes any](id string, partition string, client PaxosClient[TOp], logger *slog.Logger, persistor PaxosPersistor[TOp, TRes], startingPool mapset.Set[string]) *PaxosNode[TOp, TRes] {
	data := PaxosPersistentData[TOp, TRes]{
		Id: id,
		Partition:   partition,
		HighestSlot: POOL_DELAY - 1,
		Pools:       make(map[uint64]mapset.Set[string]),
		Chosen:      make(map[uint64]ChosenSlot[TOp]),
		Acceptances: make(map[uint64]Slot[TOp]),
	}

	node := NewPaxosNodeFromPersistentData(id, client, logger, persistor, &data)

	// Bootstrap our starting pools
	for i := range uint64(POOL_DELAY) {
		node.Pools[i] = startingPool

		var none TOp
		slot := ChosenSlot[TOp]{
			Number:    i,
			Operation: none,
		}
		node.Chosen[i] = slot

		persistor.AppendChosen(&slot)
	}

	return node
}

func NewPaxosNodeFromPersistentData[TOp comparable, TRes any](id string, client PaxosClient[TOp], logger *slog.Logger, persistor PaxosPersistor[TOp, TRes], data *PaxosPersistentData[TOp, TRes]) *PaxosNode[TOp, TRes] {
	node := PaxosNode[TOp, TRes]{
		PaxosPersistentData: *data,

		client:    client,
		logger:    logger,
		persistor: persistor,

		LeadershipVoters:    mapset.NewSet[string](),
		BallotPromisedBy:    mapset.NewSet[string](),
		PhaseOneAcceptances: make(map[uint64]Slot[TOp]),
		RecoveredSlots:      mapset.NewSet[uint64](),

		PendingAcceptances: make(map[uint64]PendingSlot[TOp]),

		missingSlots: mapset.NewSet[uint64](),
		highestMissingSlot: 0,
		requestedSlotBackfillAt: time.Now(),
	}

	persistor.WriteSingleData(SingleData(&node.PaxosPersistentData))

	node.done = make(chan struct{})
	node.backfillWg.Go(node.periodicBackfill)

	return &node
}

func (this *PaxosNode[TOp, TRes]) getCoreData() PaxosCoreData[TOp, TRes] {
	this.mutex.Lock()
	defer this.mutex.Unlock()

	// Copy everything in the core data struct
	data := this.PaxosCoreData
	data.Chosen = maps.Clone(data.Chosen)

	data.Pools = make(map[uint64]mapset.Set[string])
	for slot, pool := range this.Pools {
		data.Pools[slot] = pool.Clone()
	}

	return data
}

// Lock beforehand
func (this *PaxosNode[TOp, TRes]) quorumSize(slot uint64) int {
	pool := this.GetPoolForSlot(slot)
	if pool == nil {
		return math.MaxInt
	}

	return pool.Cardinality()/2 + 1
}

// Lock beforehand. Returns (is in pool, could determine)
func (this *PaxosNode[TOp, TRes]) isInPool(slot uint64, id string) (bool, bool) {
	pool := this.GetPoolForSlot(slot)
	if pool == nil {
		return false, false
	}

	return pool.ContainsOne(id), true
}

func applyPoolChange(prev mapset.Set[string], op PoolChangeOp) mapset.Set[string] {
	changeSet := mapset.NewSet(op.Id)
	if op.Op == PoolChangeAdd {
		return prev.Union(changeSet)
	}

	return prev.Difference(changeSet)
}

// Lock beforehand. Returns nil if we can't determine the pool
func (this *PaxosCoreData[TOp, TRes]) GetPoolForSlot(slot uint64) mapset.Set[string] {
	if pool, ok := this.Pools[slot]; ok {
		return pool
	}

	if slot < POOL_DELAY {
		return nil
	}

	prevPool := this.GetPoolForSlot(slot - 1)
	if prevPool == nil {
		return nil
	}

	prevSlot, ok := this.Chosen[slot - POOL_DELAY]
	if !ok {
		return nil
	}

	if prevSlot.Type != ChosenSlotPoolChange {
		this.Pools[slot] = prevPool
		return prevPool
	}

	this.Pools[slot] = applyPoolChange(prevPool, *prevSlot.PoolChange)
	return this.Pools[slot]
}

// Blocks until leadership is gained or time runs out
func (this *PaxosNode[TOp, TRes]) TryTakeLeadership(timeout time.Duration) error {
	this.mutex.Lock()

	if pool := this.GetPoolForSlot(this.HighestSlot); pool == nil {
		err := "PaxosNode tried to take leadership, but could not determine pool!"
		this.logger.Error(err, this.Id, this.HighestSlot)
		this.mutex.Unlock()
		return errors.New(err)
	}

	nextBallot := this.PromisedBallot.Number + 1
	if this.LeaderBallot != nil && this.LeaderBallot.Number > this.PromisedBallot.Number {
		nextBallot = this.LeaderBallot.Number + 1
	}

	this.LeaderBallot = &Ballot{
		Number:  nextBallot,
		OwnerId: this.Id,
	}

	this.LeadershipVoters = this.GetPoolForSlot(this.HighestSlot)
	this.BallotPromisedBy = mapset.NewSet[string]()
	this.PhaseOneAcceptances = make(map[uint64]Slot[TOp])
	this.RecoveredSlots = mapset.NewSet[uint64]()
	this.PendingAcceptances = make(map[uint64]PendingSlot[TOp])

	this.logger.Debug("TryTakeLeadership", "id", this.Id, "partition", this.Partition, "ballot", this.LeaderBallot)

	leaderBallot := *this.LeaderBallot
	this.mutex.Unlock() // Unlock before outgoing messages with client

	this.client.Prepare(leaderBallot)

	wait := 50 * time.Millisecond
	for timeout > 0 {
		// Don't read leader without holding mutex!
		this.mutex.Lock()
		this.logger.Debug("Not yet leader", "id", this.Id, "partition", this.Partition, "leader", this.Leader, "timeout remaining", timeout.String(), "wait", wait.String())
		this.mutex.Unlock()

		time.Sleep(wait)

		timeout -= wait
		wait *= 2

		this.mutex.Lock()
		leader := this.Leader
		this.mutex.Unlock()

		if leader == this.Id {
			this.mutex.Lock()
			this.logger.Debug("TryTakeLeadership succeeded!", "id", this.Id, "partition", this.Partition)
			this.mutex.Unlock()

			return nil
		}
	}

	return errors.New("Could not take leadership within timeout!")
}

// Lock before calling
func (this *PaxosNode[TOp, TRes]) gainLeadership() {
	this.logger.Debug("Gained leadership", "id", this.Id, "partition", this.Partition)
	this.Leader = this.Id

	this.persistor.WriteSingleData(SingleData(&this.PaxosPersistentData))
}

// Lock beforehand. Checks that the ballot we're using for leadership has been promised by a quorum
func (this *PaxosNode[TOp, TRes]) isPhaseOneComplete(slot uint64) bool {
	pool := this.GetPoolForSlot(slot)
	
	return pool != nil && pool.Intersect(this.BallotPromisedBy).Cardinality() >= this.quorumSize(slot)
}

// Lock beforehand
func (this *PaxosNode[TOp, TRes]) IsLeader() bool {
	return this.Leader == this.Id
}

// Returns whether we lost leadership. Lock beforehand
func (this *PaxosNode[TOp, TRes]) promiseBallot(ballot Ballot) (bool, error) {
	this.logger.Debug("promiseBallot", "id", this.Id, "partition", this.Partition, "IsLeader", this.IsLeader(), "ballot", ballot, "previous", this.PromisedBallot)

	if this.PromisedBallot.GreaterThan(ballot) {
		return false, nil // Never promise a lower ballot
	}

	oldPromisedBallot := this.PromisedBallot
	this.PromisedBallot = ballot
	
	oldLeader := this.Leader
	oldLeaderBallot := this.LeaderBallot
	
	lostLeadership := this.LeaderBallot != nil && ballot.GreaterThan(*this.LeaderBallot)
	if lostLeadership {
		this.Leader = ""
		this.LeaderBallot = nil
	}

	err := this.persistor.WriteSingleData(SingleData(&this.PaxosPersistentData))
	if err != nil {
		// Restore old leadership
		this.PromisedBallot = oldPromisedBallot
		this.Leader = oldLeader
		this.LeaderBallot = oldLeaderBallot
		return false, err
	}

	return lostLeadership, nil
}

// Returns (success, acceptances, promised ballot)
func (this *PaxosNode[TOp, TRes]) ReceivePrepare(from string, ballot Ballot) (bool, []Slot[TOp], Ballot) {
	this.mutex.Lock()
	defer this.mutex.Unlock()

	if this.PromisedBallot.GreaterThan(ballot) {
		this.logger.Debug("ReceivePrepare", "id", this.Id, "partition", this.Partition, "from", from, "ballot", ballot, "success", false, "acceptances", nil)
		return false, nil, this.PromisedBallot
	}

	_, err :=	this.promiseBallot(ballot)
	if err != nil {
		return false, slices.Collect(maps.Values(this.Acceptances)), this.PromisedBallot
	}

	this.logger.Debug("ReceivePrepare", "id", this.Id, "partition", this.Partition, "from", from, "ballot", ballot, "success", true, "acceptances", this.Acceptances)

	acceptances := slices.Collect(maps.Values(this.Acceptances))
	if acceptances == nil {
		acceptances = []Slot[TOp]{}
	}
	return true, acceptances, this.PromisedBallot // Return a fixed snapshot of acceptances
}

func (this *PaxosNode[TOp, TRes]) ReceiveRequestAcceptance(from string, slot Slot[TOp]) (bool, Ballot) {
	this.mutex.Lock()
	defer this.mutex.Unlock()

	if this.PromisedBallot.GreaterThan(slot.Ballot) {
		this.logger.Debug("ReceiveRequestAcceptance", "id", this.Id, "partition", this.Partition, "from", from, "ballot", slot.Ballot, "slot", slot, "success", false, "reason", "Promised higher ballot")
		return false, this.PromisedBallot
	}

	if accepted, ok := this.Acceptances[slot.Number]; ok && accepted.Ballot == slot.Ballot {
		// Check if we've already accepted this exact proposal. If so, it's an idempotent retry and we don't need to do anything
		if !accepted.equal(&slot) {
			this.logger.Debug("ReceiveRequestAcceptance", "id", this.Id, "partition", this.Partition, "from", from, "ballot", slot.Ballot, "slot", slot, "success", false, "reason", "Already accepted slot with the same ballot")
			return false, this.PromisedBallot
		}

		return true, this.PromisedBallot
	}

	inPool, determinable := this.isInPool(slot.Number, this.Id)
	if !determinable {
		this.logger.Debug("ReceiveRequestAcceptance", "id", this.Id, "partition", this.Partition, "from", from, "ballot", slot.Ballot, "slot", slot, "success", false, "reason", "Could not determine pool for that slot", "pool", this.GetPoolForSlot(slot.Number))
		return false, this.PromisedBallot
	}

	if !inPool {
		this.logger.Debug("ReceiveRequestAcceptance", "id", this.Id, "partition", this.Partition, "from", from, "ballot", slot.Ballot, "slot", slot, "success", false, "reason", "Not in pool for that slot", "pool", this.GetPoolForSlot(slot.Number))
		return false, this.PromisedBallot
	}

	// Ballot is validate, update now
	prevLeader := this.Leader
	this.Leader = from

	if prevLeader != this.Leader {
		err := this.persistor.WriteSingleData(SingleData(&this.PaxosPersistentData))
		if err != nil {
			return false, this.PromisedBallot
		}
	}

	if slot.Number > this.HighestSlot {
		this.HighestSlot = slot.Number

		err := this.persistor.WriteSingleData(SingleData(&this.PaxosPersistentData))
		if err != nil {
			return false, this.PromisedBallot
		}
	}

	if this.persistor.AppendAcceptance(&slot) != nil {
		return false, this.PromisedBallot
	}
	this.Acceptances[slot.Number] = slot
	// Never accept anything below this ballot now
	this.promiseBallot(slot.Ballot)

	this.logger.Debug("ReceiveRequestAcceptance", "id", this.Id, "partition", this.Partition, "from", from, "ballot", slot.Ballot, "slot", slot, "success", true)

	return true, this.PromisedBallot
}

// Response from sending Prepare
func (this *PaxosNode[TOp, TRes]) ReceivePromise(from string, ballot Ballot, success bool, acceptances []Slot[TOp]) {
	this.mutex.Lock()

	this.logger.Debug("ReceivePromise", "id", this.Id, "partition", this.Partition, "from", from, "ballot", ballot, "success", success, "acceptances", acceptances)

	if !success {
		this.logger.Debug("ReceivePromise", "id", this.Id, "partition", this.Partition, "from", from, "accepted", false, "reason", "From did not promise successfully")
		this.mutex.Unlock() // Make sure to unlock!
		return
	}

	if this.LeaderBallot == nil {
		this.logger.Debug("ReceivePromise", "id", this.Id, "partition", this.Partition, "from", from, "accepted", false, "reason", "Not trying to claim leadership")
		this.mutex.Unlock()
		return
	}

	if ballot != *this.LeaderBallot {
		this.logger.Debug("ReceivePromise", "id", this.Id, "partition", this.Partition, "from", from, "accepted", false, "reason", "Promised ballot is not leader ballot", "leader ballot", this.LeaderBallot, "promised ballot", ballot)
		this.mutex.Unlock()
		return
	}

	// Might be older than our current voter pool, but we still need it for recovery
	this.BallotPromisedBy.Add(from)

	for _, val := range acceptances {
		// If val has a higher ballot or is the first we've seen, record it
		if prev, ok := this.PhaseOneAcceptances[val.Number]; !this.RecoveredSlots.Contains(val.Number) && (!ok || val.Ballot.GreaterThan(prev.Ballot)) {
			this.PhaseOneAcceptances[val.Number] = val
		}
	}

	if this.BallotPromisedBy.Intersect(this.LeadershipVoters).Cardinality() >= this.LeadershipVoters.Cardinality()/2+1 {
		// We're the leader!
		this.gainLeadership()
	}

	// Convert phase 1 acceptances into pending acceptances
	toRequest := []Slot[TOp]{}
	for num, val := range this.PhaseOneAcceptances {
		if pool := this.GetPoolForSlot(num); pool == nil || pool.Intersect(this.BallotPromisedBy).Cardinality() < this.quorumSize(num) {
			continue
		}

		val.Ballot = *this.LeaderBallot
		this.PendingAcceptances[num] = PendingSlot[TOp]{
			Proposal:   val,
			AcceptedBy: mapset.NewSet[string](),
			ExpiresAt: time.Now().Add(TIMEOUT),
		}
		delete(this.PhaseOneAcceptances, num)
		this.RecoveredSlots.Add(num)

		toRequest = append(toRequest, val)
	}

	this.logger.Debug("ReceivePromise", "id", this.Id, "partition", this.Partition, "from", from, "accepted", true)

	this.mutex.Unlock()

	// Try to choose things already accepted
	for _, slot := range toRequest {
		go this.client.RequestAcceptance(slot)
	}
}

// Response from sending RequestAcceptance
func (this *PaxosNode[TOp, TRes]) ReceiveAccept(from string, ballot Ballot, success bool, slotIndex uint64) {
	this.mutex.Lock()

	this.logger.Debug("ReceiveAccept", "id", this.Id, "partition", this.Partition, "from", from, "ballot", ballot, "success", success, "slotIndex", slotIndex)

	inPool, determinable := this.isInPool(slotIndex, from)
	if !success || !inPool || !determinable {
		this.mutex.Unlock()
		return
	}

	_, err := this.promiseBallot(ballot)
	if err != nil {
		this.mutex.Unlock()
		return
	}

	pending, ok := this.PendingAcceptances[slotIndex]
	if !ok || pending.AcceptedBy.Cardinality() >= this.quorumSize(slotIndex) || this.PendingAcceptances[slotIndex].Proposal.Ballot != ballot {
		this.mutex.Unlock()
		return
	}

	this.PendingAcceptances[slotIndex].AcceptedBy.Add(from)
	if this.PendingAcceptances[slotIndex].AcceptedBy.Cardinality() < this.quorumSize(slotIndex) {
		this.mutex.Unlock()
		return
	}

	proposal := this.PendingAcceptances[slotIndex].Proposal
	this.mutex.Unlock()
	this.client.Commit(proposal) // No reading fields after unlocking!
}

// Sewt from to COMMIT_REPLAY_FROM_PLACEHOLDER to avoid setting leader
func (this *PaxosNode[TOp, TRes]) ReceiveCommit(from string, slot Slot[TOp]) {
	this.mutex.Lock()

	this.logger.Debug("ReceiveCommit", "id", this.Id, "partition", this.Partition, "from", from, "slot", slot)

	if _, ok := this.Chosen[slot.Number]; ok {
		// Duplicate commit, do nothing
		this.mutex.Unlock()
		return
	}

	this.missingSlots.Remove(slot.Number)

	if slot.Number > this.HighestSlot {
		this.HighestSlot = slot.Number
	}

	delete(this.PendingAcceptances, slot.Number)
	this.Chosen[slot.Number] = ChosenSlot[TOp]{
		Number:     slot.Number,
		Type:       slot.Type,
		Operation:  slot.Operation,
		PoolChange: slot.PoolChange,
	}
	
	err := this.persistor.AppendChosen(&slot.ChosenSlot)
	if err != nil {
		this.logger.Error("ReceiveCommit", "id", this.Id, "partition", this.Partition, "from", from, "slot", slot, "error", err)
	}

	runOnCommit := slot.Type == ChosenSlotOperation && this.onCommit != nil
	this.mutex.Unlock()

	go this.findAndBackfillMissingSlots()

	if runOnCommit {
		this.onCommit(slot.Operation, from)
	}
}

// Blocks until value is committed. Also see ProposePoolChange and ProposeNoOp
func (this *PaxosNode[TOp, TRes]) Propose(val TOp) (uint64, error) {
	return this.ProposeWithTimeout(ChosenSlotOperation, val, TIMEOUT)
}

// Blocks until value is committed.
func (this *PaxosNode[TOp, TRes]) ProposePoolChange(op PoolChange, id string) (uint64, error) {
	return this.ProposeWithTimeout(ChosenSlotPoolChange, PoolChangeOp{
		Op: op,
		Id: id,
	}, TIMEOUT)
}

func (this *PaxosNode[TOp, TRes]) ProposeNoOp() (uint64, error) {
	return this.ProposeWithTimeout(ChosenSlotNoOp, nil, TIMEOUT)
}

// Returns (selected slot, error). Returns 0 for the slot number if there's an error.
func (this *PaxosNode[TOp, TRes]) ProposeWithTimeout(slotType ChosenSlotType, val any, timeout time.Duration) (uint64, error) {
	this.mutex.Lock()

	if this.Leader == "" {
		this.logger.Debug("Cannot propose while we don't have a leader!", "type", slotType, "val", val, "timeout", timeout)
		this.mutex.Unlock()
		
		return 0, errors.New("Cannot propose while we don't have a leader!")
	}

	if this.Leader != this.Id {
		this.logger.Debug("Forwarding proposal to leader...", "type", slotType, "val", val, "timeout", timeout)

		this.mutex.Unlock()
		err := this.client.Propose(slotType, val)
		
		return 0, err
	}
	
	if !this.isPhaseOneComplete(this.HighestSlot + 1) {
		this.logger.Debug("Cannot propose while phase 1 is in progress...", "type", slotType, "val", val, "timeout", timeout)

		this.mutex.Unlock()
		return 0, errors.New("Cannot propose while phase 1 is in progress...")
	}

	// Only reserve a slot once we know we'll at least propose for that slot
	slotNumber := this.reserveSlot()

	return this.proposeForSlotWithTimeoutAndUnlock(slotNumber, slotType, val, timeout, true)
}

// Lock beforehand! Will unlock itself though! Returns 0 for the slot number if there's an error.
func (this *PaxosNode[TOp, TRes]) proposeForSlotWithTimeoutAndUnlock(slotNumber uint64, slotType ChosenSlotType, val any, timeout time.Duration, retryWithHigherSlot bool) (uint64, error) {
	this.logger.Debug("Proposing...", "slot", slotNumber, "type", slotType, "val", val, "timeout", timeout)

	if this.LeaderBallot == nil {
		this.mutex.Unlock()
		return 0, errors.New("Tried to propose with nil LeaderBallot!")
	}

	if pending, ok := this.PendingAcceptances[slotNumber]; ok && !pending.isExpired() {
		this.mutex.Unlock()
		return 0, errors.New("Slot already has a pending acceptance!")
	}

	var castedVal any
	
	slot := Slot[TOp]{
		Number: slotNumber,
		Ballot: *this.LeaderBallot,
		Type:   slotType,
	}

	switch slotType {
	case ChosenSlotOperation:
		var casted TOp

		raw, ok := val.(json.RawMessage)
		if ok {
			err := json.Unmarshal(raw, &casted)

			if err != nil {
				this.mutex.Unlock()
				return 0, err
			}
		} else {
			casted = val.(TOp)
		}

		castedVal = casted
		slot.Operation = casted
	case ChosenSlotPoolChange:
		var casted PoolChangeOp

		raw, ok := val.(json.RawMessage)
		if ok {
			err := json.Unmarshal(raw, &casted)

			if err != nil {
				this.mutex.Unlock()
				return 0, err
			}
		} else {
			casted = val.(PoolChangeOp)
		}

		castedVal = casted
		slot.PoolChange = &casted
	}

	pending := PendingSlot[TOp]{
		Proposal:   slot,
		AcceptedBy: mapset.NewSet[string](),
		// Technically slightly shorter than it should be, given we don't
		ExpiresAt: time.Now().Add(timeout),
	}
	this.PendingAcceptances[slotNumber] = pending 

	this.mutex.Unlock() // Unlock while call runs
	go this.client.RequestAcceptance(slot)

	// Wait for something to be committed in that slot
	wait := INITIAL_POLL_DELAY
	for !pending.isExpired() {
		time.Sleep(wait)

		wait *= 2

		this.mutex.Lock()
		_, ok := this.Chosen[slotNumber]
		this.mutex.Unlock()
		if ok {
			break
		}
	}

	this.mutex.Lock()
	chosen, ok := this.Chosen[slotNumber]
	this.mutex.Unlock()

	if !ok {
		return 0, errors.New("Ran out of time")
	}

	this.logger.Debug("Something was chosen", "chosen", chosen, "type", slotType, "val", val, "slot", slotNumber, "equal", chosen.equal(slotType, castedVal))
	if retryWithHigherSlot && !chosen.equal(slotType, castedVal) {
		// Something else was chosen, try again if we have time left
		if pending.isExpired() {
			return 0, errors.New("Something else was chosen and no time was left to retry")
		}

		return this.ProposeWithTimeout(slotType, val, time.Until(pending.ExpiresAt))
	}

	return chosen.Number, nil
}

// Lock beforehand. Returns the reserved slot.
func (this *PaxosNode[TOp, TRes]) reserveSlot() uint64 {
	this.HighestSlot++; // Ensure we don't repropose this slot even if our proposal fails

	return this.HighestSlot
}

func (this *PaxosNode[TOp, TRes]) GetState() TRes {
	this.mutex.Lock()
	defer this.mutex.Unlock()

	var res TRes

	if this.CachedSlot != 0 {
		res = this.CachedState
	}

	expectedSlot := this.CachedSlot
	slot := this.CachedSlot
	if this.hasCachedState {
		expectedSlot++
		slot++
	}
	
	for ; slot <= this.HighestSlot; slot++ {
		if slot > expectedSlot {
			break
		}

		val, ok := this.Chosen[slot]
		if !ok {
			break
		}
		
		expectedSlot++

		if val.Type == ChosenSlotOperation {
			res = this.ProcessOperation(val.Operation, res)
		}
	}

	if expectedSlot > 0 {
		this.CachedSlot = expectedSlot - 1
		this.CachedState = res
		this.hasCachedState = true
	}

	return res
}

// Do not lock beforehand
func (this *PaxosNode[TOp, TRes]) findAndBackfillMissingSlots() {
	this.mutex.Lock()

	newHighestMissing := this.highestMissingSlot
	for slot := this.HighestSlot; slot > this.highestMissingSlot; slot-- {
		if _, ok := this.Chosen[slot]; !ok {
			this.missingSlots.Add(slot)
			newHighestMissing = max(newHighestMissing, slot)
		}
	}

	this.highestMissingSlot = newHighestMissing

	// Can't do - and > than times/durations
	request := time.Now().Add(-SLOT_BACKFILL_MIN_INTERVAL).Compare(this.requestedSlotBackfillAt) > 0

	this.mutex.Unlock()

	if request {
		this.requestSlotBackfill()
	}
}

// Do not lock beforehand
func (this *PaxosNode[TOp, TRes]) requestSlotBackfill() {
	this.mutex.Lock()

	nextHighestSlot := this.HighestSlot + 1

	missing := this.missingSlots.ToSlice()
	// Pull highestSlot + 1 if it exists
	missing = append(missing, nextHighestSlot)

	var pool mapset.Set[string]
	for poolSlot := this.HighestSlot; pool == nil; poolSlot-- {
		pool = this.GetPoolForSlot(poolSlot)

		if poolSlot == 0 {
			break
		}
	}
	this.requestedSlotBackfillAt = time.Now()

	this.mutex.Unlock()

	if pool == nil {
		return
	}

	seenNextHighest := false

	for _, host := range pool.ToSlice() {
		backfilled, err := this.client.RequestBackfill(missing, host)

		if slices.Contains(backfilled, nextHighestSlot) {
			seenNextHighest = true
		}

		this.mutex.Lock()
		if err == nil {
			this.missingSlots = this.missingSlots.Difference(mapset.NewSet(backfilled...))
		}
		done := err == nil && this.missingSlots.IsEmpty() && seenNextHighest
		this.mutex.Unlock()

		if done {
			// Backfill requested successfully. Do not continue to propose no ops for the missing slots
			return
		}
	}

	this.mutex.Lock()
	// Technically this might be slightly different than the slice of slots we checked
	toFill := this.missingSlots.ToSlice()
	this.mutex.Unlock()

	// Some slots are empty and no known node has them. Propose no-ops for those slots.
	// This is safe because we can't establish a quorum containing only nodes missing those slots if a quorum previously accepted them.
	for _, slot := range toFill {
		go func() {
			var slotType ChosenSlotType = ChosenSlotNoOp
			var val any = nil

			this.mutex.Lock()
			hasLeadership := this.IsLeader()
			phaseOneComplete := this.isPhaseOneComplete(slot)
			_, chosen := this.Chosen[slot]
			pending, ok := this.PendingAcceptances[slot]

			if chosen || !hasLeadership || !phaseOneComplete {
				// No need or ability to backfill
				this.mutex.Unlock()
				return
			}

			if ok {
				if !pending.isExpired() {
					// Original proposal is still in flight, don't try again
					this.mutex.Unlock()
					return
				}

				slotType = pending.Proposal.Type
				val = pending.Proposal.val()
			}

			this.proposeForSlotWithTimeoutAndUnlock(slot, ChosenSlotType(slotType), val, TIMEOUT, false)
		}()
	}
}

func (this *PaxosNode[TOp, TRes]) periodicBackfill() {
	ticker := time.NewTicker(SLOT_BACKFILL_MAX_INTERVAL)
	// Make sure to stop ticker!
	defer ticker.Stop()

	for {
		select {
		case <-this.done:
			return
		case <-ticker.C:
			this.findAndBackfillMissingSlots()
		}
	}
}

func (this *PaxosNode[TOp, TRes]) Close() error {
	this.closed.Do(func() {
		// Signal backfill that it should shutdown and then wait on it
		close(this.done)
		this.backfillWg.Wait()
	})

	return nil
}