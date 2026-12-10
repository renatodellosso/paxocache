package paxocache

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"time"
)

const RETRIES = 2
const BACKOFF = 10 * time.Millisecond

// Must export fields for JSON to serialize them!

type WithFrom[T any] struct {
	From string
	Val T
}

type HttpPaxosClient[TOp comparable, TRes any] struct {
	client IHttpClient
	logger *slog.Logger

	node *PaxosNode[TOp, TRes]
	// Defaults to "" (no prefix)
	prefix string

	getRecipients func(slot uint64) []string
	// Gets everyone, including those not in the current pool
	getAllRecipients func(slot uint64) []string
}

// Export fields so JSON serializes them

type PromisePayload[T comparable] struct {
	From string
	Ballot Ballot
	Success bool
	Acceptances []Slot[T]
}

type AcceptPayload struct {
	From string
	Ballot Ballot
	Success bool
	SlotIndex uint64
}

type ProposePayload struct {
	Type ChosenSlotType
	Val json.RawMessage
}

func isServerClosedIdle(err error) bool {
    urlErr, ok := errors.AsType[*url.Error](err)
    return ok && urlErr.Err != nil &&
        urlErr.Err.Error() == "http: server closed idle connection"
}

func isConnectionError(err error) bool {
	_, ok := errors.AsType[*net.OpError](err)
	return ok || errors.Is(err, io.EOF) || isServerClosedIdle(err)
}

func (this *HttpPaxosClient[TOp, TRes]) forEachRecipient(includeAll bool, slot uint64, f func(string)) {
	var recipients []string

	if includeAll {
		recipients = this.getAllRecipients(slot)
	} else {
		recipients = this.getRecipients(slot)
	}

	if recipients == nil {
		return
	}

	for _, host := range recipients {
		go f(host)
	}
}

func (this *HttpPaxosClient[TOp, TRes]) withFrom(payload any) WithFrom[any] {
	if this.node.Id == "" {
		this.logger.Error("Attempted to use withFrom without an ID!", "payload", payload, "partition", this.node.Partition)
	}

	return WithFrom[any] {
		Val: payload,
		From: this.node.Id,
	}
}

func (this *HttpPaxosClient[TOp, TRes]) PostWithLeadershipFallback(url string, path string, payload any, result any) (int, error) {
	status, err := this.client.Post(url, path, payload, result)

	if isConnectionError(err) {
		// Recipient is shutdown, take leadership
		err = this.node.TryTakeLeadership(TIMEOUT)
		if err != nil {
			return http.StatusBadRequest, err
		}

		this.node.mutex.Lock()
		leader := this.node.Leader
		this.node.mutex.Unlock()

		return this.PostWithLeadershipFallback(leader, path, payload, result)
	}

	return status, err
}

func (this *HttpPaxosClient[TOp, TRes]) PostWithRetries(url string, path string, payload any, result any, retries int, backoff time.Duration) (int, error) {
	status, err := this.client.Post(url, path, payload, result)

	if retries > 0 && isConnectionError(err) {
		time.Sleep(backoff)
		return this.PostWithRetries(url, path, payload, result, retries - 1, backoff * 2)
	}

	return status, err
}

func (this *HttpPaxosClient[TOp, TRes]) Prepare(ballot Ballot) {
	send := func(host string) {
		var res PromisePayload[TOp]
		
		// Just regular Post. We prepare as part of elections, so we don't want to fallback to a new election
		status, err := this.client.Post(host, this.prefix + PAXOS_PREPARE_ROUTE + "/" + this.node.Partition, this.withFrom(ballot), &res)
		if err != nil {
			this.logger.Error("Error on Prepare from client", "id", this.node.Id, "partition", this.node.Partition, "host", host, "error", err.Error())
		}
		this.logger.Debug("Prepare result", "host", host, "status", status, "err", err, "res", res)

		this.node.ReceivePromise(res.From, res.Ballot, res.Success, res.Acceptances)
	}

	this.node.mutex.Lock()
	slot := this.node.HighestSlot
	this.node.mutex.Unlock()
	
	this.forEachRecipient(false, slot, send)
}

func (this *HttpPaxosClient[TOp, TRes]) RequestAcceptance(slot Slot[TOp]) {
	send := func(host string) {
		timeout := TIMEOUT
		delay := INITIAL_POLL_DELAY

		for timeout > 0 {
			var res AcceptPayload
			_, err := this.client.Post(host, this.prefix + PAXOS_REQUEST_ACCEPTANCE_ROUTE + "/" + this.node.Partition, this.withFrom(slot), &res)
			
			if err != nil {
				this.logger.Error("Error on RequestAcceptance from client", "id", this.node.Id, "partition", this.node.Partition, "host", host, "error", err.Error())
			}

			// Retry on failure
			if !res.Success {
				time.Sleep(delay)
				timeout -= delay
				delay *= 2
				continue
			}

			this.node.ReceiveAccept(res.From, res.Ballot, res.Success, res.SlotIndex)
			return
		}
	}

	this.forEachRecipient(false, slot.Number, send)
}

func (this *HttpPaxosClient[TOp, TRes]) Commit(slot Slot[TOp]) {
	send := func(host string) {
		var res any
		// No leadership fallback. We're targeting a specific node and it's not the leader
		_, err := this.PostWithRetries(host, this.prefix + PAXOS_COMMIT_ROUTE + "/" + this.node.Partition, this.withFrom(slot), &res, RETRIES, BACKOFF)
		if err != nil {
			this.logger.Error("Error on Commit from client", "id", this.node.Id, "partition", this.node.Partition, "host", host, "error", err.Error())
		}
	}
	
	this.forEachRecipient(true, slot.Number, send)
}

func (this *HttpPaxosClient[TOp, TRes]) ResendCommit(slot Slot[TOp], to string) error {
	var res any
	// No leadership fallback. We're targeting a specific node and it's not the leader
	_, err := this.PostWithRetries(to, this.prefix + PAXOS_COMMIT_ROUTE + "/" + this.node.Partition, WithFrom[Slot[TOp]]{
		COMMIT_REPLAY_FROM_PLACEHOLDER,
		slot,
	}, &res, RETRIES, BACKOFF)
	if err != nil {
		this.logger.Error("Error on ResendCommit from client", "id", this.node.Id, "partition", this.node.Partition, "to", to, "error", err.Error())
	}
	return err
}

func (this *HttpPaxosClient[TOp, TRes]) Join(from string) error {
	if from == "" {
		return fmt.Errorf("Attempted to join without 'from'! Partition: %v, ID: %v", this.node.Partition, this.node.Id)
	}

	this.node.mutex.Lock()
	partition := this.node.Partition
	leader := this.node.Leader
	this.node.mutex.Unlock()

	var expectedJoinSlot uint64
	_, err := this.PostWithLeadershipFallback(leader, this.prefix + PAXOS_JOIN_ROUTE + "/" + partition, WithFrom[any]{
		From: from,
		Val: nil,
	}, &expectedJoinSlot)

	if err != nil {
		return err
	}

	timeout := TIMEOUT
	delay := INITIAL_POLL_DELAY
	for timeout > 0 {
		this.node.mutex.Lock()
		inPool, determinable := this.node.isInPool(expectedJoinSlot, this.node.Id)
		this.node.mutex.Unlock()

		if determinable {
			if !inPool {
				return errors.New("Failed to join pool")
			}

			return nil
		}

		time.Sleep(delay)
		timeout -= delay
		delay *= 2
	}

	return errors.New("Timeout expired while waiting for join to process")
}

func (this *HttpPaxosClient[TOp, TRes]) Propose(slotType ChosenSlotType, val any) error {
	raw, err := json.Marshal(val)
	if err != nil {
		return err
	}

	this.node.mutex.Lock()
	leader := this.node.Leader
	partition := this.node.Partition
	this.node.mutex.Unlock()

	var res bool
	_, err = this.PostWithLeadershipFallback(leader, this.prefix + PAXOS_PROPOSE_ROUTE + "/" + partition, ProposePayload{
		Type: slotType,
		Val: json.RawMessage(raw),
	}, &res)

	if err != nil {
		return err
	}

	if res != false {
		return errors.New("Failed to propose") 
	}

	return nil
}

func (this *HttpPaxosClient[TOp, TRes]) RequestBackfill(slots []uint64, host string) ([]uint64, error) {
	this.node.mutex.Lock()
	partition := this.node.Partition
	this.node.mutex.Unlock()

	var res []uint64
	_, err := this.client.Post(host, this.prefix + PAXOS_BACKFILL_ROUTE + "/" + partition, this.withFrom(slots), &res)

	if err != nil {
		return nil, err
	}

	return res, nil
}