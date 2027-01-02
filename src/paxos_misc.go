package paxocache

import (
	"fmt"
	"time"

	mapset "github.com/deckarep/golang-set/v3"
)

const PAXOS_PREPARE_ROUTE = "/cache/prepare"
const PAXOS_REQUEST_ACCEPTANCE_ROUTE = "/cache/request-acceptance"
const PAXOS_COMMIT_ROUTE = "/cache/commit"
const PAXOS_PULL_ROUTE = "/cache/pull"
const PAXOS_JOIN_ROUTE = "/cache/join"
const PAXOS_PROPOSE_ROUTE = "/cache/propose"
const PAXOS_BACKFILL_ROUTE = "/cache/backfill"

// Allow 5 slots before pool changes take effect
const POOL_DELAY = 5

const TIMEOUT = 120 * time.Second
const INITIAL_POLL_DELAY = time.Millisecond

const COMMIT_REPLAY_FROM_PLACEHOLDER = "<from>"

type PoolChange int

const (
	PoolChangeAdd = iota
	PoolChangeRemove
)

type PoolChangeOp struct {
	Op PoolChange
	Id string
}

type PaxosClient[T comparable] interface {
	Prepare(Ballot)
	RequestAcceptance(Slot[T])
	Commit(Slot[T])
	ResendCommit(Slot[T], string) error
	// Attempt to be added to the pool
	Join(from string) error
	Propose(slotType ChosenSlotType, val any) error
	RequestBackfill(slots []uint64, host string) ([]uint64, error)
}

// Should be comparable by default
type Ballot struct {
	Number uint64
	OwnerId string
}

func (this Ballot) String() string {
	return fmt.Sprintf("ballot:%v:%v", this.Number, this.OwnerId)
}

func (this Ballot) LessThan(other Ballot) bool {
	if this.Number == other.Number {
		return this.OwnerId < other.OwnerId
	}
	
	return this.Number < other.Number
}

func (this Ballot) GreaterThan(other Ballot) bool {
	return this != other && !this.LessThan(other)
}

func (this Ballot) equal(other Ballot) bool {
	return this.Number == other.Number && this.OwnerId == other.OwnerId
}

type Slot[T comparable] struct {
	ChosenSlot[T]
	// Highest ballot this slot was accepted with
	Ballot Ballot
}

func (this *Slot[T]) equal(other *Slot[T]) bool {
	if !this.Ballot.equal(other.Ballot) {
		return false
	}

	return this.ChosenSlot.equal(other.Type, other.val())
}
 
type PendingSlot[T comparable] struct {
	Proposal Slot[T]
	AcceptedBy mapset.Set[string]
	ExpiresAt time.Time
}

func (this *PendingSlot[T]) isExpired() bool {
	return this.ExpiresAt.Before(time.Now())
}

type ChosenSlot[T comparable] struct {
	Number uint64
	Type ChosenSlotType
	Operation T `json:"Operation,omitempty"`
	PoolChange *PoolChangeOp `json:"PoolChange,omitempty"`
}

func (this *ChosenSlot[T]) val() any {
	switch this.Type {
	case ChosenSlotOperation:
		return this.Operation
	case ChosenSlotPoolChange:
		return *this.PoolChange
	default:
		return nil
	}
}

func (this *ChosenSlot[T]) equal(slotType ChosenSlotType, val any) bool {
	if this.Type != slotType {
		return false
	}

	if this.Type == ChosenSlotOperation {
		return this.Operation == val.(T)
	}

	if this.Type == ChosenSlotPoolChange {
		return *this.PoolChange == val.(PoolChangeOp)
	}

	// NoOps are always equal
	return true
}

type ChosenSlotType string
const (
	ChosenSlotOperation = "operation"
	ChosenSlotPoolChange = "pool_change"
	ChosenSlotNoOp = "no_op"
)