package paxocache

import (
	"errors"
	"log/slog"
	"net/http"
	"sync"

	mapset "github.com/deckarep/golang-set/v3"
)

type PaxosServer[TOp comparable, TRes any] struct {
	logger *slog.Logger

	nodes map[string]*PaxosNode[TOp, TRes]
	nodesMutex sync.RWMutex

	// Defaults to "" (no prefix)
	prefix string

	paxos *Paxos[TOp, TRes]
}

func (this *PaxosServer[TOp, TRes]) getNode(partition string, bootstrapIfMissing bool) (*PaxosNode[TOp, TRes], error) {
	this.nodesMutex.RLock()
	node, ok := this.nodes[partition]
	this.nodesMutex.RUnlock()

	if ok {
		return node, nil
	}

	// Attempt to clone partition if missing
	if bootstrapIfMissing && this.paxos != nil {
		err := this.paxos.BootstrapPartitionFromExisting(partition)
		if err != nil {
			return nil, err
		}
	} else {
		return nil, errors.New("Partition not found")
	}

	this.nodesMutex.RLock()
	node, ok = this.nodes[partition]
	this.nodesMutex.RUnlock()

	if !ok {
		return nil, errors.New("Partition not found. Reason unknown.")
	}

	return node, nil
}

func (this *PaxosServer[TOp, TRes]) HandlePrepare(ctx RequestContext[WithFrom[Ballot], PromisePayload[TOp]]) {
	this.nodesMutex.RLock()
	node, ok := this.nodes[ctx.Req.PathValue("partition")]
	this.nodesMutex.RUnlock()

	if !ok {
		this.logger.Error(PAXOS_PREPARE_ROUTE + "/" + ctx.Req.PathValue("partition") + ": invalid partition")
		ctx.RespondWithError(http.StatusNotFound,  errors.New("Invalid partition"))
		return
	}

	payload, err := ctx.DecodeBody()
	if err != nil {
		this.logger.Error(PAXOS_PREPARE_ROUTE + "/" + ctx.Req.PathValue("partition") + ": error decoding body", "error", err)
		ctx.RespondWithError(http.StatusInternalServerError,  err)
		return
	}

	ballot := payload.Val
	success, acceptances, promisedBallot := node.ReceivePrepare(payload.From, ballot)

	ctx.Respond(http.StatusOK, PromisePayload[TOp]{
		From: node.Id,
		Ballot: promisedBallot,
		Success: success,
		Acceptances: acceptances,
	})
}

func (this *PaxosServer[TOp, TRes]) HandleRequestAcceptance(ctx RequestContext[WithFrom[Slot[TOp]], AcceptPayload]) {
	node, err := this.getNode(ctx.Req.PathValue("partition"), true)

	if err != nil {
		this.logger.Error(PAXOS_REQUEST_ACCEPTANCE_ROUTE + "/" + ctx.Req.PathValue("partition") + ": invalid partition", "error", err)
		ctx.RespondWithError(http.StatusNotFound,  err)
		return
	}

	payload, err := ctx.DecodeBody()
	if err != nil {
		this.logger.Error(PAXOS_REQUEST_ACCEPTANCE_ROUTE + "/" + ctx.Req.PathValue("partition") + ": error decoding body", "error", err)
		ctx.RespondWithError(http.StatusInternalServerError,  err)
		return
	}

	if payload.From == "" {
		this.logger.Debug("Server:RequestAcceptance", "id", ctx.Req.Header.Get(REQUEST_ID_HEADER), "from", payload.From)
	}
	success, promisedBallot := node.ReceiveRequestAcceptance(payload.From, payload.Val)

	ctx.Respond(http.StatusOK, AcceptPayload{
		From: node.Id,
		Ballot: promisedBallot,
		Success: success,
		SlotIndex: payload.Val.Number,
	})
}

func (this *PaxosServer[TOp, TRes]) HandleCommit(ctx RequestContext[WithFrom[Slot[TOp]], any]) {
	node, err := this.getNode(ctx.Req.PathValue("partition"), true)

	if err != nil {
		this.logger.Error(PAXOS_COMMIT_ROUTE + "/" + ctx.Req.PathValue("partition") + ": invalid partition", "error", err)
		ctx.RespondWithError(http.StatusNotFound,  err)
		return
	}

	payload, err := ctx.DecodeBody()
	if err != nil {
		this.logger.Error(PAXOS_COMMIT_ROUTE + "/" + ctx.Req.PathValue("partition") + ": error decoding body", "error", err)
		ctx.RespondWithError(http.StatusInternalServerError,  err)
		return
	}

	node.ReceiveCommit(payload.From, payload.Val)

	ctx.Respond(http.StatusOK, nil)
}

func (this *PaxosServer[TOp, TRes]) HandlePull(ctx RequestContext[any, PaxosCoreData[TOp, TRes]]) {
	node, err := this.getNode(ctx.Req.PathValue("partition"), false)

	if err != nil {
		this.logger.Error(PAXOS_PULL_ROUTE + "/" + ctx.Req.PathValue("partition") + ": invalid partition", "error", err)
		ctx.RespondWithError(http.StatusNotFound,  err)
		return
	}

	data := node.getCoreData()

	this.logger.Debug("Got core data", "data", data)
	ctx.Respond(http.StatusOK, data)
}

func (this *PaxosServer[TOp, TRes]) HandleJoin(ctx RequestContext[WithFrom[any], uint64]) {
	node, err := this.getNode(ctx.Req.PathValue("partition"), true)

	if err != nil {
		this.logger.Error(PAXOS_JOIN_ROUTE + "/" + ctx.Req.PathValue("partition") + ": invalid partition", "error", err)
		ctx.RespondWithError(http.StatusNotFound,  err)
		return
	}

	payload, err := ctx.DecodeBody()
	if err != nil {
		this.logger.Error(PAXOS_JOIN_ROUTE + "/" + ctx.Req.PathValue("partition") + ": error decoding body", "error", err)
		ctx.RespondWithError(http.StatusInternalServerError,  err)
		return
	}
	
	node.mutex.Lock()
	leader := node.Leader
	node.mutex.Unlock()

	if leader != node.Id {
		// Not the leader, forward request
		err := node.client.Join(payload.From)

		if err != nil {
			ctx.RespondWithError(http.StatusInternalServerError, err)
			return
		}
	}

	// Node is leader, propose pool change
	slot, err := node.ProposePoolChange(PoolChangeAdd, payload.From)

	if err != nil {
		ctx.RespondWithError(http.StatusInternalServerError, err)
		return
	}
	
	// Propose NoOps to fill POOL_DELAY
	node.mutex.Lock()
	highestSlot := node.HighestSlot
	node.mutex.Unlock()

	for highestSlot < slot + POOL_DELAY {
		_, err = node.ProposeNoOp()

		if err != nil {
			ctx.RespondWithError(http.StatusInternalServerError, err)
			return
		}


		node.mutex.Lock()
		highestSlot = node.HighestSlot
		node.mutex.Unlock()
	}


	node.mutex.Lock()
	expectedSlot := node.HighestSlot + POOL_DELAY
	node.mutex.Unlock()

	ctx.Respond(http.StatusOK, expectedSlot)
}

func (this *PaxosServer[TOp, TRes]) HandlePropose(ctx RequestContext[ProposePayload, any]) {
	this.logger.Debug(PAXOS_PROPOSE_ROUTE, "partition", ctx.Req.PathValue("partition"))

	node, err := this.getNode(ctx.Req.PathValue("partition"), true)

	if err != nil {
		this.logger.Error(PAXOS_PROPOSE_ROUTE + "/" + ctx.Req.PathValue("partition") + ": invalid partition", "error", err)
		ctx.RespondWithError(http.StatusNotFound,  err)
		return
	}

	payload, err := ctx.DecodeBody()
	if err != nil {
		this.logger.Error(PAXOS_PROPOSE_ROUTE, "partition", ctx.Req.PathValue("partition"), "success", false, "error", err)
		ctx.RespondWithError(http.StatusInternalServerError,  err)
		return
	}
	
	node.mutex.Lock()
	isLeader := node.Leader == node.Id
	node.mutex.Unlock()
	if !isLeader {
		// Not the leader, forward request
		err := node.client.Propose(payload.Type, payload.Val)

		if err != nil {
			this.logger.Error(PAXOS_PROPOSE_ROUTE, "partition", ctx.Req.PathValue("partition"), "success", false, "error", err)
			ctx.RespondWithError(http.StatusInternalServerError, err)
			return
		}

		return
	}

	// Node is leader, propose change
	_, err = node.ProposeWithTimeout(payload.Type, payload.Val, TIMEOUT)

	if err != nil {
		this.logger.Error(PAXOS_PROPOSE_ROUTE, "partition", ctx.Req.PathValue("partition"), "success", false, "error", err)
		ctx.RespondWithError(http.StatusInternalServerError, err)
		return
	}


	this.logger.Debug(PAXOS_PROPOSE_ROUTE, "partition", ctx.Req.PathValue("partition"), "success", true)
	ctx.Respond(http.StatusOK, nil)
}

// Returns the slice of slots we actually sent
func (this *PaxosServer[TOp, TRes]) HandleRequestBackfill(ctx RequestContext[WithFrom[[]uint64], []uint64]) {
	body, err := ctx.DecodeBody()
	if err != nil {
		this.logger.Error(PAXOS_PROPOSE_ROUTE + "/" + ctx.Req.PathValue("partition") + ": couldn't decode body")
		ctx.RespondWithError(http.StatusUnprocessableEntity, errors.New("Couldn't decode body!"))
		return
	}
	this.logger.Debug(PAXOS_BACKFILL_ROUTE, "partition", ctx.Req.PathValue("partition"), "slots", body.Val)

	node, err := this.getNode(ctx.Req.PathValue("partition"), true)
	if err != nil {
		this.logger.Error(PAXOS_PROPOSE_ROUTE + "/" + ctx.Req.PathValue("partition") + ": invalid partition", "error", err)
		ctx.RespondWithError(http.StatusNotFound,  err)
		return
	}

	res := mapset.NewSet[uint64]()

	for _, slotNum := range body.Val {
		node.mutex.Lock()
		slot, ok := node.Chosen[slotNum]
		ballot := node.PromisedBallot
		node.mutex.Unlock()
		
		if ok {
			err := node.client.ResendCommit(Slot[TOp]{
				slot,
				ballot,
			}, body.From)

			if err != nil {
				ctx.Respond(http.StatusInternalServerError, nil)
				return
			}

			res.Add(slotNum)
		}
	}

	ctx.Respond(http.StatusAccepted, res.ToSlice())
}

func (this *PaxosServer[TOp, TRes]) RegisterListener(listener *Listener) {
	this.logger.Debug("Registering paxos server with listener...")

	listener.RegisterRoute(http.MethodPost, this.prefix + PAXOS_PREPARE_ROUTE + "/{partition}", this.HandlePrepare)
	listener.RegisterRoute(http.MethodPost, this.prefix + PAXOS_REQUEST_ACCEPTANCE_ROUTE + "/{partition}", this.HandleRequestAcceptance)
	listener.RegisterRoute(http.MethodPost, this.prefix + PAXOS_COMMIT_ROUTE + "/{partition}", this.HandleCommit)
	listener.RegisterRoute(http.MethodGet, this.prefix + PAXOS_PULL_ROUTE + "/{partition}", this.HandlePull)
	listener.RegisterRoute(http.MethodPost, this.prefix + PAXOS_JOIN_ROUTE + "/{partition}", this.HandleJoin)
	listener.RegisterRoute(http.MethodPost, this.prefix + PAXOS_PROPOSE_ROUTE + "/{partition}", this.HandlePropose)
	listener.RegisterRoute(http.MethodPost, this.prefix + PAXOS_BACKFILL_ROUTE + "/{partition}", this.HandleRequestBackfill)
}