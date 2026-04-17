package paxos

import "fmt"

// ProposalID defines a globally ordered proposal number.
type ProposalID struct {
	Number int
	NodeID string
}

func (p ProposalID) Less(other ProposalID) bool {
	if p.Number != other.Number {
		return p.Number < other.Number
	}
	return p.NodeID < other.NodeID
}

func (p ProposalID) Greater(other ProposalID) bool {
	return other.Less(p)
}

func (p ProposalID) Equal(other ProposalID) bool {
	return p.Number == other.Number && p.NodeID == other.NodeID
}

func (p ProposalID) String() string {
	return fmt.Sprintf("%d/%s", p.Number, p.NodeID)
}

type acceptedValue struct {
	Proposal ProposalID
	Value    any
}

// Acceptor keeps the per-instance Paxos acceptor state.
type Acceptor struct {
	ID string

	promised   ProposalID
	hasPromise bool

	accepted    acceptedValue
	hasAccepted bool
}

// Promise is the result of phase-1 against one acceptor.
type Promise struct {
	OK       bool
	Promised ProposalID

	AcceptedProposal ProposalID
	AcceptedValue    any
	HasAccepted      bool
}

// Prepare implements the Paxos promise rule.
func (a *Acceptor) Prepare(id ProposalID) Promise {
	if a.hasPromise && a.promised.Greater(id) {
		return Promise{OK: false, Promised: a.promised}
	}

	a.promised = id
	a.hasPromise = true

	resp := Promise{OK: true, Promised: a.promised}
	if a.hasAccepted {
		resp.AcceptedProposal = a.accepted.Proposal
		resp.AcceptedValue = a.accepted.Value
		resp.HasAccepted = true
	}
	return resp
}

// Accept implements the Paxos accept rule.
func (a *Acceptor) Accept(id ProposalID, value any) bool {
	if a.hasPromise && a.promised.Greater(id) {
		return false
	}

	a.promised = id
	a.hasPromise = true
	a.accepted = acceptedValue{Proposal: id, Value: value}
	a.hasAccepted = true
	return true
}

// Learner stores the chosen result once a quorum accepted it.
type Learner struct {
	ChosenValue    any
	ChosenProposal ProposalID
	Chosen         bool
}

func (l *Learner) Learn(id ProposalID, value any) {
	if l.Chosen {
		return
	}
	l.ChosenProposal = id
	l.ChosenValue = value
	l.Chosen = true
}

// Proposer drives a full single-value Paxos round.
type Proposer struct {
	NodeID     string
	NextNumber int
}

func NewProposer(nodeID string) *Proposer {
	return &Proposer{NodeID: nodeID, NextNumber: 1}
}

func (p *Proposer) nextProposalID() ProposalID {
	id := ProposalID{Number: p.NextNumber, NodeID: p.NodeID}
	p.NextNumber++
	return id
}

// Run executes phase-1 and phase-2 over the provided acceptors.
func (p *Proposer) Run(acceptors []*Acceptor, learner *Learner, proposed any) (ProposalID, any, bool) {
	id := p.nextProposalID()
	quorum := len(acceptors)/2 + 1

	promises := make([]Promise, 0, len(acceptors))
	for _, acceptor := range acceptors {
		promise := acceptor.Prepare(id)
		if promise.OK {
			promises = append(promises, promise)
		}
	}
	if len(promises) < quorum {
		return id, nil, false
	}

	value := proposed
	var maxAccepted ProposalID
	var hasAccepted bool
	for _, promise := range promises {
		if promise.HasAccepted && (!hasAccepted || promise.AcceptedProposal.Greater(maxAccepted)) {
			maxAccepted = promise.AcceptedProposal
			value = promise.AcceptedValue
			hasAccepted = true
		}
	}

	accepted := 0
	for _, acceptor := range acceptors {
		if acceptor.Accept(id, value) {
			accepted++
		}
	}
	if accepted < quorum {
		return id, nil, false
	}

	learner.Learn(id, value)
	return id, value, true
}
