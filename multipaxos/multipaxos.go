package multipaxos

import (
	"fmt"

	"consensus/paxos"
)

// Entry is the chosen log entry for a specific slot in the replicated log.
type Entry struct {
	Slot     int
	Command  any
	Proposal paxos.ProposalID
}

// slotState stores the promise and accepted value tracked for one log slot.
//
// In this simplified implementation, the same structure is also reused for the
// metadata slot that represents the leader-level promise.
type slotState struct {
	promised   paxos.ProposalID
	hasPromise bool

	acceptedProposal paxos.ProposalID
	acceptedValue    any
	hasAccepted      bool
}

// Acceptor stores the acceptor state required by Multi-Paxos.
//
// State is tracked per slot so different log positions can be chosen
// independently, while slot 0 is used here as simplified metadata for the
// leader-level promise established during prepare.
type Acceptor struct {
	ID    string
	slots map[int]*slotState
}

// NewAcceptor creates an acceptor with empty per-slot state.
func NewAcceptor(id string) *Acceptor {
	return &Acceptor{ID: id, slots: make(map[int]*slotState)}
}

// slot returns the state bucket for the given slot, creating it on first use.
func (a *Acceptor) slot(slot int) *slotState {
	state, ok := a.slots[slot]
	if !ok {
		state = &slotState{}
		a.slots[slot] = state
	}
	return state
}

// Prepare handles the leader-level phase-1 request.
//
// In this simplified Multi-Paxos model, a successful prepare lets the leader
// reuse the same active proposal for later slots without repeating phase 1 for
// every slot.
func (a *Acceptor) Prepare(id paxos.ProposalID) bool {
	meta := a.slot(0)
	if meta.hasPromise && meta.promised.Greater(id) {
		return false
	}
	meta.promised = id
	meta.hasPromise = true
	return true
}

// Accept handles a phase-2 request for one log slot.
//
// The request succeeds only if neither the leader-level promise nor the
// slot-specific promise has already advanced beyond the supplied proposal.
func (a *Acceptor) Accept(slot int, id paxos.ProposalID, value any) bool {
	meta := a.slot(0)
	if meta.hasPromise && meta.promised.Greater(id) {
		return false
	}
	meta.promised = id
	meta.hasPromise = true

	state := a.slot(slot)
	if state.hasPromise && state.promised.Greater(id) {
		return false
	}

	state.promised = id
	state.hasPromise = true
	state.acceptedProposal = id
	state.acceptedValue = value
	state.hasAccepted = true
	return true
}

// Accepted returns the accepted proposal and value for a slot, if any.
func (a *Acceptor) Accepted(slot int) (paxos.ProposalID, any, bool) {
	state := a.slot(slot)
	if !state.hasAccepted {
		return paxos.ProposalID{}, nil, false
	}
	return state.acceptedProposal, state.acceptedValue, true
}

// Cluster is a small in-memory harness for coordinating Multi-Paxos acceptors.
//
// It provides quorum calculation and stores the chosen log entries learned for
// each slot.
type Cluster struct {
	Acceptors []*Acceptor
	log       map[int]Entry
}

// NewCluster creates a cluster containing one acceptor per supplied ID.
func NewCluster(ids ...string) *Cluster {
	acceptors := make([]*Acceptor, 0, len(ids))
	for _, id := range ids {
		acceptors = append(acceptors, NewAcceptor(id))
	}
	return &Cluster{Acceptors: acceptors, log: make(map[int]Entry)}
}

// quorum returns the minimum number of acceptors required for a majority.
func (c *Cluster) quorum() int {
	return len(c.Acceptors)/2 + 1
}

// learn records a chosen entry for the slot if the cluster has not already
// stored one.
func (c *Cluster) learn(slot int, proposal paxos.ProposalID, command any) {
	if _, exists := c.log[slot]; exists {
		return
	}
	c.log[slot] = Entry{Slot: slot, Proposal: proposal, Command: command}
}

// Log returns a slot-ordered snapshot of the chosen log entries.
func (c *Cluster) Log() []Entry {
	entries := make([]Entry, 0, len(c.log))
	for slot, entry := range c.log {
		entry.Slot = slot
		entries = append(entries, entry)
	}
	for i := 0; i < len(entries); i++ {
		for j := i + 1; j < len(entries); j++ {
			if entries[j].Slot < entries[i].Slot {
				entries[i], entries[j] = entries[j], entries[i]
			}
		}
	}
	return entries
}

// Leader coordinates Multi-Paxos proposals across multiple slots.
//
// After a successful prepare, the leader keeps an active proposal that can be
// reused for later slots, which is the core optimization of Multi-Paxos.
type Leader struct {
	NodeID         string
	NextNumber     int
	ActiveProposal paxos.ProposalID
	Prepared       bool
}

// NewLeader creates a leader with proposal numbering starting at 1.
func NewLeader(nodeID string) *Leader {
	return &Leader{NodeID: nodeID, NextNumber: 1}
}

// nextProposal allocates the next locally unique proposal identifier for the
// leader.
func (l *Leader) nextProposal() paxos.ProposalID {
	id := paxos.ProposalID{Number: l.NextNumber, NodeID: l.NodeID}
	l.NextNumber++
	return id
}

// Prepare runs the initial phase-1 round for the leader.
//
// On success, the leader records the active proposal and can reuse it for
// subsequent slot proposals.
func (l *Leader) Prepare(cluster *Cluster) bool {
	id := l.nextProposal()
	ok := 0
	for _, acceptor := range cluster.Acceptors {
		if acceptor.Prepare(id) {
			ok++
		}
	}
	if ok < cluster.quorum() {
		return false
	}
	l.ActiveProposal = id
	l.Prepared = true
	return true
}

// Propose proposes a command for a single log slot.
//
// If the leader is not yet prepared, it first performs phase 1. Before sending
// phase-2 requests, it checks whether the slot already has an accepted value
// and, if so, carries that value forward to preserve Paxos safety.
func (l *Leader) Propose(cluster *Cluster, slot int, command any) (Entry, bool) {
	if !l.Prepared {
		if !l.Prepare(cluster) {
			return Entry{}, false
		}
	}

	value := command
	var maxAccepted paxos.ProposalID
	var hasAccepted bool
	for _, acceptor := range cluster.Acceptors {
		proposal, acceptedValue, ok := acceptor.Accepted(slot)
		if ok && (!hasAccepted || proposal.Greater(maxAccepted)) {
			maxAccepted = proposal
			value = acceptedValue
			hasAccepted = true
		}
	}

	accepted := 0
	for _, acceptor := range cluster.Acceptors {
		if acceptor.Accept(slot, l.ActiveProposal, value) {
			accepted++
		}
	}
	if accepted < cluster.quorum() {
		return Entry{}, false
	}

	cluster.learn(slot, l.ActiveProposal, value)
	entry := cluster.log[slot]
	return entry, true
}

// String returns a compact description of the leader state.
func (l *Leader) String() string {
	if !l.Prepared {
		return fmt.Sprintf("leader(%s, inactive)", l.NodeID)
	}
	return fmt.Sprintf("leader(%s, proposal=%s)", l.NodeID, l.ActiveProposal.String())
}
