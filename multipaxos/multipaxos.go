package multipaxos

import (
	"fmt"

	"consensus/paxos"
)

// Entry is the replicated log entry chosen for a slot.
type Entry struct {
	Slot     int
	Command  any
	Proposal paxos.ProposalID
}

type slotState struct {
	promised   paxos.ProposalID
	hasPromise bool

	acceptedProposal paxos.ProposalID
	acceptedValue    any
	hasAccepted      bool
}

// Acceptor stores per-slot state required by Multi-Paxos.
type Acceptor struct {
	ID    string
	slots map[int]*slotState
}

func NewAcceptor(id string) *Acceptor {
	return &Acceptor{ID: id, slots: make(map[int]*slotState)}
}

func (a *Acceptor) slot(slot int) *slotState {
	state, ok := a.slots[slot]
	if !ok {
		state = &slotState{}
		a.slots[slot] = state
	}
	return state
}

// Prepare establishes leadership for all future slots under the proposal.
func (a *Acceptor) Prepare(id paxos.ProposalID) bool {
	meta := a.slot(0)
	if meta.hasPromise && meta.promised.Greater(id) {
		return false
	}
	meta.promised = id
	meta.hasPromise = true
	return true
}

// Accept accepts one log slot under an already established leader proposal.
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

// Accepted returns the local state for a slot.
func (a *Acceptor) Accepted(slot int) (paxos.ProposalID, any, bool) {
	state := a.slot(slot)
	if !state.hasAccepted {
		return paxos.ProposalID{}, nil, false
	}
	return state.acceptedProposal, state.acceptedValue, true
}

// Cluster is a tiny in-memory Multi-Paxos harness.
type Cluster struct {
	Acceptors []*Acceptor
	log       map[int]Entry
}

func NewCluster(ids ...string) *Cluster {
	acceptors := make([]*Acceptor, 0, len(ids))
	for _, id := range ids {
		acceptors = append(acceptors, NewAcceptor(id))
	}
	return &Cluster{Acceptors: acceptors, log: make(map[int]Entry)}
}

func (c *Cluster) quorum() int {
	return len(c.Acceptors)/2 + 1
}

func (c *Cluster) learn(slot int, proposal paxos.ProposalID, command any) {
	if _, exists := c.log[slot]; exists {
		return
	}
	c.log[slot] = Entry{Slot: slot, Proposal: proposal, Command: command}
}

// Log returns the chosen entries snapshot.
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

// Leader can amortize phase-1 across multiple slots.
type Leader struct {
	NodeID         string
	NextNumber     int
	ActiveProposal paxos.ProposalID
	Prepared       bool
}

func NewLeader(nodeID string) *Leader {
	return &Leader{NodeID: nodeID, NextNumber: 1}
}

func (l *Leader) nextProposal() paxos.ProposalID {
	id := paxos.ProposalID{Number: l.NextNumber, NodeID: l.NodeID}
	l.NextNumber++
	return id
}

// Prepare runs the initial leader-election phase once.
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

// Propose appends or confirms a command for one slot.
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

func (l *Leader) String() string {
	if !l.Prepared {
		return fmt.Sprintf("leader(%s, inactive)", l.NodeID)
	}
	return fmt.Sprintf("leader(%s, proposal=%s)", l.NodeID, l.ActiveProposal.String())
}
