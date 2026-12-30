package paxocache

import (
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"

	mapset "github.com/deckarep/golang-set/v3"
)

const ROOT_SERVER_PREFIX = "/root"
const ROOT_PARTITION = "root"

type PaxosPartition[TOp comparable, TRes any] struct {
	node *PaxosNode[TOp, TRes]
	client PaxosClient[TOp]
}

type PartitionOperationType int
const (
	PartitionCreate = iota
)

type PartitionOperation struct {
	Op PartitionOperationType
	Partition string
}

func processPartitionOperation(op PartitionOperation, prev mapset.Set[string]) mapset.Set[string] {
	if prev == nil {
		prev = mapset.NewSet[string]()
	}

	switch (op.Op) {
	case PartitionCreate: {
		prev.Add(op.Partition)
		return prev
	}
	}

	return nil
}

type Paxos[TOp comparable, TRes any] struct {
	partitions map[string]PaxosPartition[TOp, TRes]
	partitionMutex sync.RWMutex

	rootNode *PaxosNode[PartitionOperation, mapset.Set[string]]
	rootServer PaxosServer[PartitionOperation, mapset.Set[string]]

	server PaxosServer[TOp, TRes]
	discovery *ServerDiscoveryService
	client HttpClient
	token string
	CreateRootPersistor func() PaxosPersistor[PartitionOperation, mapset.Set[string]]
	CreatePersistor func(partition string) PaxosPersistor[TOp, TRes]
	processOp func(op TOp, prev TRes) TRes

	logger *slog.Logger

	reservedInittingPartitions map[string]chan struct{}
	reservedInittingPartitionsMutex sync.RWMutex

	inittedPartitions mapset.Set[string]
	inittedPartitionsMutex sync.RWMutex
}

func NewPaxos[TOp comparable, TRes any](logger *slog.Logger, discovery *ServerDiscoveryService, createRootPersistor func() PaxosPersistor[PartitionOperation, mapset.Set[string]], createPersistor func(partition string) PaxosPersistor[TOp, TRes]) *Paxos[TOp, TRes] {
	paxos := Paxos[TOp, TRes]{
		partitions: make(map[string]PaxosPartition[TOp, TRes]),
		rootServer: PaxosServer[PartitionOperation, mapset.Set[string]]{
			logger: logger,
			nodes: make(map[string]*PaxosNode[PartitionOperation, mapset.Set[string]]),
			prefix: ROOT_SERVER_PREFIX,
		},
		server: PaxosServer[TOp, TRes]{
			logger: logger,
			nodes: make(map[string]*PaxosNode[TOp, TRes]),
		},
		discovery: discovery,
		CreateRootPersistor: createRootPersistor,
		CreatePersistor: createPersistor,
		logger: logger,
		reservedInittingPartitions: make(map[string]chan struct{}),
		inittedPartitions: mapset.NewSet[string](),
	}

	paxos.server.paxos = &paxos

	return &paxos
}

func (this *Paxos[TOp, TRes]) RegisterListener(listener *Listener) {
	this.logger.Debug("Registering paxos with listener...")

	this.token = listener.Token
	this.client = *Http(this.token, this.logger)

	this.server.RegisterListener(listener)
	this.rootServer.RegisterListener(listener)
}

// Make this Paxos[T] ready to function
func (this *Paxos[TOp, TRes]) Bootstrap() error {
	if this.discovery.GetKnownHosts().Difference(mapset.NewSet(this.discovery.Address)).IsEmpty() {
		return this.BootstrapCluster()
	}
	
	return this.BootstrapFromExisting()
}

func (this *Paxos[TA, TB]) getDataIfExistsForPartition[TOp comparable, TRes any](persistor PaxosPersistor[TOp, TRes]) (*PaxosPersistentData[TOp, TRes], error) {
	var data *PaxosPersistentData[TOp, TRes]

	exists, err := persistor.HasData();
	if err != nil {
		return nil, err
	}
	if exists {
		data, err = persistor.Recover()

		if err != nil {
			return nil, err
		}
	}

	return data, nil
}

// Creates and sets rootNode. Pass nil for data if this is the first node in the cluster
func (this *Paxos[TOp, TRes]) createRootNode(data *PaxosPersistentData[PartitionOperation, mapset.Set[string]], persistor *PaxosPersistor[PartitionOperation, mapset.Set[string]]) error {
	rootClient := HttpPaxosClient[PartitionOperation, mapset.Set[string]]{
		client: Http(this.token, this.logger),
		logger: this.logger,
		node: nil, // Make sure to set node later!
		prefix: this.rootServer.prefix,
		getRecipients: func(slot uint64) []string {
			this.rootNode.mutex.Lock()
			defer this.rootNode.mutex.Unlock()

			return this.rootNode.GetPoolForSlot(slot).ToSlice()
		},
		getAllRecipients: func(slot uint64) []string {
			this.rootNode.mutex.Lock()
			defer this.rootNode.mutex.Unlock()

			return this.rootNode.GetPoolForSlot(slot).Union(this.discovery.GetKnownHosts()).ToSlice()
		},
	}

	if data != nil {
		this.rootNode = NewPaxosNodeFromPersistentData(this.discovery.Address, &rootClient, this.logger, *persistor, data)
	} else {
		this.rootNode = NewPaxosNode(this.discovery.Address, "", &rootClient, this.logger, *persistor, mapset.NewSet(this.discovery.Address))
	}

	this.rootNode.ProcessOperation = processPartitionOperation
	this.rootNode.Partition = ROOT_PARTITION

	// Pull a new partition when it's committed
	this.rootNode.onCommit = func(op PartitionOperation, from string) {
		exists := this.HasPartitionCloned(op.Partition)
		this.logger.Debug("Partition was committed", "partition", op.Partition, "exists", exists)

		if !exists {
			this.BootstrapPartitionFromExisting(op.Partition)
		}
	}

	rootClient.node = this.rootNode

	this.rootServer.nodesMutex.Lock()
	this.rootServer.nodes[this.rootNode.Partition] = this.rootNode
	this.rootServer.nodesMutex.Unlock()

	if data == nil {
		return this.rootNode.TryTakeLeadership(TIMEOUT)
	}

	return nil
}

func (this *Paxos[TOp, TRes]) createNodeForPartition(partition string, data *PaxosPersistentData[TOp, TRes], defaultLeader *string) (*HttpPaxosClient[TOp, TRes], *PaxosNode[TOp, TRes]) {
	client := HttpPaxosClient[TOp, TRes]{
		client: Http(this.token, this.logger),
		logger: this.logger,
		node: nil, // Make sure to set node later!
		getRecipients: func(slot uint64) []string {
			this.partitionMutex.RLock()
			node := this.partitions[partition].node
			this.partitionMutex.RUnlock()

			node.mutex.Lock()
			defer node.mutex.Unlock()

			pool := node.GetPoolForSlot(slot)

			if pool == nil {
				return nil
			}
			return pool.ToSlice()
		},
		getAllRecipients: func(slot uint64) []string {
			this.partitionMutex.RLock()
			node := this.partitions[partition].node
			this.partitionMutex.RUnlock()

			node.mutex.Lock()
			defer node.mutex.Unlock()

			return node.GetPoolForSlot(slot).Union(this.discovery.GetKnownHosts()).ToSlice()
		},
	}

	var node *PaxosNode[TOp, TRes]
	if data != nil {
		node = NewPaxosNodeFromPersistentData(this.discovery.Address, &client, this.logger, &NoOpPersistor[TOp, TRes]{}, data)
	} else {
		node = NewPaxosNode(this.discovery.Address, partition, &client, this.logger, &NoOpPersistor[TOp, TRes]{}, mapset.NewSet(this.discovery.Address))
	}

	node.ProcessOperation = this.processOp
	
	client.node = node

	this.partitionMutex.Lock()
	this.partitions[partition] = PaxosPartition[TOp, TRes]{
		node, &client,
	}
	this.partitionMutex.Unlock()

	this.server.nodesMutex.Lock()
	this.server.nodes[partition] = node
	this.server.nodesMutex.Unlock()

	if data == nil && defaultLeader == nil {
		node.TryTakeLeadership(TIMEOUT)
	} else if defaultLeader != nil {
		node.mutex.Lock()
		node.Leader = *defaultLeader
		node.mutex.Unlock()
	}

	return &client, node
}

// Call when we're the first server to start, e.g. we haven't discovered anyone else
func (this *Paxos[TOp, TRes]) BootstrapCluster() error {
	this.logger.Info("Bootstrapping cluster...")

	persistor := this.CreateRootPersistor()
	data, err := this.getDataIfExistsForPartition(persistor)
	if err != nil {
		this.logger.Error("Couldn't get recovery data (if any) for root node.", "error", err)
		return err
	}

	err = this.createRootNode(data, &persistor)
	if err != nil {
		this.logger.Error("Couldn't create root node.", "error", err)
		return err
	}

	this.logger.Info("Bootstrapped cluster!")
	return nil
}

func (this *Paxos[TOp, TRes]) pullRootData(hosts []string, index int) (*PaxosCoreData[PartitionOperation, mapset.Set[string]], error) {
	// Never pull from ourselves!
	if index >= len(hosts) {
		return nil, errors.New("All hosts failed")
	}

	host := hosts[index]
	if host == this.discovery.Address {
		return this.pullRootData(hosts, index + 1)
	}

	var data PaxosCoreData[PartitionOperation, mapset.Set[string]]
	_, err := this.client.Get(host, ROOT_SERVER_PREFIX + PAXOS_PULL_ROUTE + "/" + ROOT_PARTITION, nil, &data)

	if err != nil {
		if index < this.discovery.GetKnownHosts().Cardinality() - 1 {
			return this.pullRootData(hosts, index + 1)
		}
		return nil, err
	}

	return &data, nil
}

// Call if another server has already started. Will also bootstrap any existing partitions
func (this *Paxos[TOp, TRes]) BootstrapFromExisting() error {
	this.logger.Info("Bootstrapping from existing...")

	pulled, err := this.pullRootData(this.discovery.GetKnownHosts().ToSlice(), 0)
	if err != nil {
		return err
	}

	persistor := this.CreateRootPersistor()
	data, err := this.getDataIfExistsForPartition(persistor)

	if err != nil {
		this.logger.Error("Couldn't get recovery data (if any) for root node.", "error", err)
		return err
	}

	data = MergeRecoveredAndPullData(this.discovery.Address, data, pulled)

	err = this.createRootNode(data, &persistor)
	if err != nil {
		this.logger.Error("Couldn't bootstrap from existing.", "error", err)
		return err
	}

	// Join the cluster if we haven't already
	inPool, determinable := this.rootNode.isInPool(this.rootNode.HighestSlot, this.rootNode.Id)
	if !inPool || !determinable {
		err := this.rootNode.client.Join(this.rootNode.Id)
		if err != nil {
			this.logger.Error("Couldn't bootstrap from existing.", "error", err)
			return err
		}
	}

	partitions := this.rootNode.GetState()
	this.logger.Info("Bootstrapping individual partitions", "partitions", partitions)

	if partitions != nil {
		// Use a WaitGroup to block until all partitions are pulled
		var wg sync.WaitGroup
		wg.Add(partitions.Cardinality())

		for partition := range partitions.Iter() {
			go func() {
				this.BootstrapPartitionFromExisting(partition)
				wg.Done()
			}()
		}

		wg.Wait()
	}

	this.logger.Info("Bootstrapped from existing!")
	return nil
}

func (this *Paxos[TOp, TRes]) BootstrapPartition(partition string) error {
	if this.GetPartitions().Contains(partition) {
		return this.BootstrapPartitionFromExisting(partition)
	}

	return this.BootstrapPartitionForCluster(partition)
}

// Reserves and creates a partition locally. Doesn't handle joining or pulling, but does handle recovery. Reserve the partition beforehand
func (this *Paxos[TOp, TRes]) initLocalPartition(partition string, pulled *PaxosCoreData[TOp, TRes], ifNew func() error, markInitted bool, defaultLeader *string) (error, *HttpPaxosClient[TOp, TRes], *PaxosNode[TOp, TRes]) {
	if this.HasPartitionCloned(partition) {
		this.logger.Error("Tried to init already-initted partition", "partition", partition)
		return &PaxosError{
			PAXOS_ERROR_PARTITION_ALREADY_INITTED,
			partition,
		}, nil, nil
	}

	this.logger.Debug("Initializing partition locally", "partition", partition)

	persistor := this.CreatePersistor(partition)
	data, err := this.getDataIfExistsForPartition(persistor)

	if err != nil {
		this.logger.Error("Couldn't get recovery data (if any) for partition.", "partition", partition, "error", err)
		
		this.UnreservePartition(partition)
		return err, nil, nil
	}

	if pulled != nil {
		data = MergeRecoveredAndPullData(this.discovery.Address, data, pulled)
	}

	client, node := this.createNodeForPartition(partition, data, defaultLeader)

	if ifNew != nil {
		// Propose creating partition as it doesn't exist
		err := ifNew()

		if err != nil {
			this.logger.Error("Couldn't init partition.", "error", err)

			this.UnreservePartition(partition)
			return err, nil, nil
		}
	}

	if markInitted {
		this.MarkPartitionInitted(partition)
	}

	this.logger.Debug("Initialized partition", "partition", partition)
	return nil, client, node
}

// Globally creates a partition
func (this *Paxos[TOp, TRes]) BootstrapPartitionForCluster(partition string) error {
	this.logger.Debug("Bootstrapping partition for cluster", "id", this.discovery.Address, "partition", partition)

	ifNew := func() error {
		return this.rootNode.client.Propose(ChosenSlotOperation, PartitionOperation{
			PartitionCreate,
			partition,
		})
	}

	if !this.TryReservePartitionForCreation(partition) {
		success := this.WaitForPartitionToInit(partition)
		if !success {
			return errors.New("Waited for partition to init, but init failed!")
		}
		return nil
	}
	
	err, _, _ := this.initLocalPartition(partition, nil, ifNew, true, nil)

	if err != nil {
		return err
	}

	this.logger.Info("Bootstrapped partition!")
	return nil
}

// Pulls and locally creates one partition
func (this *Paxos[TOp, TRes]) BootstrapPartitionFromExisting(partition string) error {
	if this.rootNode == nil {
		return errors.New("Root node is still initializing!")
	}

	// Don't re-bootstrap a partition
	if this.WaitForPartitionToInit(partition) {
		// Partition initted by other thread
		return nil
	}

	for !this.TryReservePartitionForCreation(partition) {
		if this.WaitForPartitionToInit(partition) {
			return nil
		}
	}

	this.logger.Debug("Bootstrapping partition from existing", "id", this.discovery.Address, "partition", partition)

	var pulled PaxosCoreData[TOp, TRes]

	this.rootNode.mutex.Lock()
	pool := this.rootNode.GetPoolForSlot(this.rootNode.HighestSlot)
	this.rootNode.mutex.Unlock()

	if pool == nil {
		this.UnreservePartition(partition)
		return errors.New("Indeterminate pool for root!")
	}

	successfulPull := false
	for _, node := range pool.ToSlice() {
		if node == this.rootNode.Id {
			continue
		}

		_, err := this.client.Get(node,  PAXOS_PULL_ROUTE + "/" + partition, nil, &pulled)
		if err == nil {
			successfulPull = true
			break
		}
	}

	if !successfulPull {
		this.UnreservePartition(partition)
		return errors.New("Failed pulling from every node in pool!")
	}

	err, client, node := this.initLocalPartition(partition, &pulled, nil, false, nil)
	if err != nil {
		return err
	}

	// Err, client, and node can all be nil when another thread reserved and initted the partition
	if client != nil && node != nil {
		err = client.Join(node.Id)
		if err != nil {
			this.UnreservePartition(partition)
			return err
		}
	}

	this.MarkPartitionInitted(partition)
	return nil
}

func (this *Paxos[TOp, TRes]) GetPartitions() mapset.Set[string] {
	res := this.rootNode.GetState()

	// Zero partitions is nil, not an empty set
	if res == nil {
		return mapset.NewSet[string]()
	}

	return res
}

// Do not lock partitions beforehand!
func (this *Paxos[TOp, TRes]) GetLocalPartitions() mapset.Set[string] {
		this.partitionMutex.RLock()
		defer this.partitionMutex.RUnlock()

	return mapset.NewSet(slices.Collect(maps.Keys(this.partitions))...)
}

func (this *Paxos[TOp, TRes]) HasPartitionCloned(partition string) bool {
	this.partitionMutex.RLock()
	defer this.partitionMutex.RUnlock()

	_, ok := this.partitions[partition]
	return ok
}

// Returns what the root node's pool will be after all committed pool changes take effect (effectively HighestSlot + POOL_DELAY)
func (this *Paxos[TOp, TRes]) GetRootPool() mapset.Set[string] {
	this.rootNode.mutex.Lock()
	defer this.rootNode.mutex.Unlock()

	return this.rootNode.GetPoolForSlot(this.rootNode.HighestSlot + POOL_DELAY)
}

func (this *Paxos[TOp, TRes]) GetRootLeader() string {
	this.rootNode.mutex.Lock()
	defer this.rootNode.mutex.Unlock()

	return this.rootNode.Leader
}

func (this *Paxos[TOp, TRes]) GetPartitionLeader(partition string) string {
	this.partitionMutex.RLock()
	node := this.partitions[partition].node
	this.partitionMutex.RUnlock()

	node.mutex.Lock()
	defer node.mutex.Unlock()

	return node.Leader
}

func (this *Paxos[TOp, TRes]) GetPartitionState(partition string) TRes {
	this.partitionMutex.RLock()
	node := this.partitions[partition].node
	this.partitionMutex.RUnlock()

	return node.GetState()
}

func (this *Paxos[TOp, TRes]) GetPartition(partition string) (*PaxosNode[TOp, TRes], error) {
	this.partitionMutex.RLock()
	paxosPartition, ok := this.partitions[partition]
	this.partitionMutex.RUnlock()

	if !ok {
		return nil, errors.New("Could not find partition: " + partition)
	}

	return paxosPartition.node, nil
}

func (this *Paxos[TOp, TRes]) IsPartitionReserved(partition string) bool {
	this.reservedInittingPartitionsMutex.RLock()
	defer this.reservedInittingPartitionsMutex.RUnlock()

	_, ok := this.reservedInittingPartitions[partition]
	return ok
}

func (this *Paxos[TOp, TRes]) IsPartitionInitted(partition string) bool {
	this.inittedPartitionsMutex.RLock()
	defer this.inittedPartitionsMutex.RUnlock()

	return this.inittedPartitions.ContainsOne(partition)
}

// Waits for a partition to init. Returns whether the partition was created. Returns false is partition is unreserved.
func (this *Paxos[TOp, TRes]) WaitForPartitionToInit(partition string) bool {
	this.reservedInittingPartitionsMutex.Lock()
	channel, ok := this.reservedInittingPartitions[partition]
	this.reservedInittingPartitionsMutex.Unlock()

	if ok {
		// Wait for channel to close
		<-channel
	}

	return this.HasPartitionCloned(partition)
}

// Returns success
func (this *Paxos[TOp, TRes]) TryReservePartitionForCreation(partition string) bool {
	// Lock reservations first so the partition can't unreserve while we're checking
	this.reservedInittingPartitionsMutex.Lock()
	defer this.reservedInittingPartitionsMutex.Unlock()

	if this.IsPartitionInitted(partition) {
		return false
	}

	_, exists := this.reservedInittingPartitions[partition]
	if !exists {
		this.reservedInittingPartitions[partition] = make(chan struct{})
	}
	
	return !exists
}

func (this *Paxos[TOp, TRes]) MarkPartitionInitted(partition string) {
	this.inittedPartitionsMutex.Lock()
	this.inittedPartitions.Add(partition)
	this.inittedPartitionsMutex.Unlock()

	// Not a deadlock with reserving since we already unlocked inittedPartitions
	this.UnreservePartition(partition)
}

func (this *Paxos[TOp, TRes]) UnreservePartition(partition string) {
	this.reservedInittingPartitionsMutex.Lock()
	defer this.reservedInittingPartitionsMutex.Unlock()

	close(this.reservedInittingPartitions[partition])
	delete(this.reservedInittingPartitions, partition)
}

func (this *Paxos[TOp, TRes]) Close() error {
	var wg sync.WaitGroup

	wg.Go(func() {
		this.rootNode.Close()
	})

	this.partitionMutex.RLock()
	for _, partition := range this.partitions {
		wg.Go(func() {
			partition.node.Close()
		})
	}
	this.partitionMutex.RUnlock()

	wg.Wait()
	return nil
}