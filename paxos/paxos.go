package paxos

import "fmt"

// ProposalID identifies a Paxos proposal.
//
// A proposal is ordered first by Number and then by NodeID so that any two
// proposals can be compared deterministically across the cluster.
type ProposalID struct {
	Number int
	NodeID string
}

// Less reports whether p is smaller than other in the global proposal order.
func (p ProposalID) Less(other ProposalID) bool {
	if p.Number != other.Number {
		return p.Number < other.Number
	}
	return p.NodeID < other.NodeID
}

// Greater reports whether p is larger than other in the global proposal order.
func (p ProposalID) Greater(other ProposalID) bool {
	return other.Less(p)
}

// Equal reports whether p and other refer to the same proposal.
func (p ProposalID) Equal(other ProposalID) bool {
	return p.Number == other.Number && p.NodeID == other.NodeID
}

// String returns a compact human-readable representation of the proposal.
func (p ProposalID) String() string {
	return fmt.Sprintf("%d/%s", p.Number, p.NodeID)
}

// acceptedValue stores the proposal/value pair most recently accepted by an
// acceptor for this Paxos instance.
type acceptedValue struct {
	Proposal ProposalID
	Value    any
}

// Acceptor stores the acceptor state for a single Paxos instance.
//
// It tracks the highest proposal it has promised not to go below and, if any,
// the value it has already accepted.
type Acceptor struct {
	ID string

	promised   ProposalID
	hasPromise bool

	accepted    acceptedValue
	hasAccepted bool
}

// Promise is the response returned by an acceptor during phase 1.
//
// When OK is true, the acceptor has promised not to accept proposals lower than
// Promised. If the acceptor had already accepted a value, that prior state is
// returned so the proposer can preserve Paxos safety.
type Promise struct {
	OK       bool
	Promised ProposalID

	AcceptedProposal ProposalID
	AcceptedValue    any
	HasAccepted      bool
}

// Prepare handles a phase-1 request for the given proposal.
//
// If the acceptor has not already promised a higher proposal, it records the
// new promise and returns any previously accepted value.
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

// Accept handles a phase-2 accept request for the given proposal and value.
//
// The request succeeds unless the acceptor has already promised a strictly
// higher proposal.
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

// Learner stores the chosen result once a quorum has accepted a value.
//
// This implementation keeps only the first chosen value for the instance.
type Learner struct {
	ChosenValue    any
	ChosenProposal ProposalID
	Chosen         bool
}

// Learn records the chosen proposal and value.
//
// Once a value is marked chosen, later calls are ignored.
func (l *Learner) Learn(id ProposalID, value any) {
	if l.Chosen {
		return
	}
	l.ChosenProposal = id
	l.ChosenValue = value
	l.Chosen = true
}

// Proposer drives a single-value Paxos round.
//
// It generates monotonically increasing proposal numbers scoped by NodeID.
type Proposer struct {
	NodeID     string
	NextNumber int
}

// NewProposer creates a proposer with proposal numbering starting at 1.
func NewProposer(nodeID string) *Proposer {
	return &Proposer{NodeID: nodeID, NextNumber: 1}
}

// nextProposalID allocates the next locally unique proposal identifier for the
// proposer.
func (p *Proposer) nextProposalID() ProposalID {
	id := ProposalID{Number: p.NextNumber, NodeID: p.NodeID}
	p.NextNumber++
	return id
}

// Run executes a full Paxos round over the provided acceptors.
//
// The proposer first collects promises from a quorum. If any acceptor reports a
// previously accepted value, the proposer must carry forward the value attached
// to the highest accepted proposal. It then sends an accept request and, if a
// quorum accepts, informs the learner of the chosen result.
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
