package paxos

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"consensus/simnet"
)

type countingTransport struct {
	delegate     Transport
	mu           sync.Mutex
	prepareCalls int
	acceptCalls  int
	learnCalls   int
}

func (t *countingTransport) SendPrepare(target *Acceptor, id ProposalID) Promise {
	t.mu.Lock()
	t.prepareCalls++
	t.mu.Unlock()
	return t.delegate.SendPrepare(target, id)
}

func (t *countingTransport) SendAccept(target *Acceptor, id ProposalID, value any) bool {
	t.mu.Lock()
	t.acceptCalls++
	t.mu.Unlock()
	return t.delegate.SendAccept(target, id, value)
}

func (t *countingTransport) SendLearn(target *Learner, id ProposalID, value any) {
	t.mu.Lock()
	t.learnCalls++
	t.mu.Unlock()
	t.delegate.SendLearn(target, id, value)
}

type flakyTransport struct {
	delegate              Transport
	mu                    sync.Mutex
	prepareDropsRemaining int
}

func (t *flakyTransport) SendPrepare(target *Acceptor, id ProposalID) Promise {
	t.mu.Lock()
	if t.prepareDropsRemaining > 0 {
		t.prepareDropsRemaining--
		t.mu.Unlock()
		return Promise{}
	}
	t.mu.Unlock()
	return t.delegate.SendPrepare(target, id)
}

func (t *flakyTransport) SendAccept(target *Acceptor, id ProposalID, value any) bool {
	return t.delegate.SendAccept(target, id, value)
}

func (t *flakyTransport) SendLearn(target *Learner, id ProposalID, value any) {
	t.delegate.SendLearn(target, id, value)
}

// TestSingleValuePaxosChoosesValue verifies the happy path:
// one proposer talks to three fresh acceptors and gets a quorum,
// so the originally proposed value should become the chosen value.
func TestSingleValuePaxosChoosesValue(t *testing.T) {
	acceptors := []*Acceptor{
		{ID: "a1"},
		{ID: "a2"},
		{ID: "a3"},
	}
	learner := &Learner{}
	proposer := NewProposer("p1")
	t.Logf("created proposer %q with %d acceptors", proposer.NodeID, len(acceptors))

	id, value, ok := proposer.Run(acceptors, learner, "set x=1")
	if !ok {
		t.Fatalf("proposal %v should succeed", id)
	}
	t.Logf("proposal %s chose value %v", id, value)
	if value != "set x=1" {
		t.Fatalf("unexpected chosen value: %v", value)
	}
	chosenProposal, chosenValue, chosen := learner.Snapshot()
	if !chosen || chosenValue != "set x=1" {
		t.Fatalf("learner state not updated: chosen=%t proposal=%s value=%v", chosen, chosenProposal, chosenValue)
	}
	t.Logf("learner recorded chosen proposal=%s value=%v", chosenProposal, chosenValue)
}

// TestPaxosPreservesPreviouslyAcceptedValue verifies the Paxos safety rule:
// after one value has already been accepted by a quorum, a later proposer may
// use a higher proposal number, but it must carry forward the previously
// accepted value instead of replacing it with a new one.
func TestPaxosPreservesPreviouslyAcceptedValue(t *testing.T) {
	acceptors := []*Acceptor{
		{ID: "a1"},
		{ID: "a2"},
		{ID: "a3"},
	}
	t.Logf("created acceptor set with %d members", len(acceptors))

	first := NewProposer("p1")
	learner := &Learner{}
	firstID, firstValue, ok := first.Run(acceptors, learner, "v1")
	if !ok {
		t.Fatal("first proposal should succeed")
	}
	t.Logf("first proposer %q chose proposal=%s value=%v", first.NodeID, firstID, firstValue)

	second := NewProposer("p2")
	t.Logf("second proposer %q now tries to propose a different value", second.NodeID)
	secondID, value, ok := second.Run(acceptors, &Learner{}, "v2")
	if !ok {
		t.Fatal("second proposal should succeed")
	}
	t.Logf("second proposer completed proposal=%s and observed chosen value=%v", secondID, value)
	if value != "v1" {
		t.Fatalf("expected previously accepted value to win, got %v", value)
	}
}

func TestPaxosUsesTransportInterface(t *testing.T) {
	acceptors := []*Acceptor{
		{ID: "a1"},
		{ID: "a2"},
		{ID: "a3"},
	}
	learner := &Learner{}
	proposer := NewProposer("p1")
	transport := &countingTransport{delegate: InProcessTransport{}}

	id, value, ok := proposer.RunWithTransport(acceptors, learner, transport, "transport-value")
	if !ok {
		t.Fatalf("proposal %v should succeed", id)
	}
	if value != "transport-value" {
		t.Fatalf("unexpected chosen value: %v", value)
	}

	transport.mu.Lock()
	prepareCalls := transport.prepareCalls
	acceptCalls := transport.acceptCalls
	learnCalls := transport.learnCalls
	transport.mu.Unlock()

	quorum := len(acceptors)/2 + 1
	if prepareCalls < quorum || prepareCalls > len(acceptors) {
		t.Fatalf("expected prepare calls in [%d,%d], got %d", quorum, len(acceptors), prepareCalls)
	}
	if acceptCalls < quorum || acceptCalls > len(acceptors) {
		t.Fatalf("expected accept calls in [%d,%d], got %d", quorum, len(acceptors), acceptCalls)
	}
	if learnCalls != 1 {
		t.Fatalf("expected 1 learn call, got %d", learnCalls)
	}
}

func TestPaxosFaultTransportDroppedPrepareBreaksQuorum(t *testing.T) {
	acceptors := []*Acceptor{
		{ID: "a1"},
		{ID: "a2"},
		{ID: "a3"},
	}
	proposer := NewProposer("p1")
	learner := &Learner{}
	transport := NewFaultInjectingTransport()
	transport.DropPrepareTo("a2")
	transport.DropPrepareTo("a3")

	id, value, ok := proposer.RunWithTransport(acceptors, learner, transport, "v1")
	t.Logf("proposal=%s value=%v ok=%t after dropping prepare to a2,a3", id, value, ok)
	if ok {
		t.Fatalf("proposal %s should fail without prepare quorum", id)
	}
}

func TestPersistentAcceptorRestoresAcceptedState(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "a1.json")

	acceptor := NewPersistentAcceptor("a1", statePath)
	proposal := ProposalID{Number: 1, NodeID: "p1"}
	promise := acceptor.Prepare(proposal)
	if !promise.OK {
		t.Fatal("persistent acceptor should accept initial prepare")
	}
	if !acceptor.Accept(proposal, "v1") {
		t.Fatal("persistent acceptor should accept initial value")
	}

	restarted := NewPersistentAcceptor("a1", statePath)
	restartedPromise := restarted.Prepare(ProposalID{Number: 10, NodeID: "p2"})
	if !restartedPromise.OK {
		t.Fatal("restarted acceptor should respond to higher-numbered prepare")
	}
	if !restartedPromise.HasAccepted || restartedPromise.AcceptedValue != "v1" {
		t.Fatalf("expected persisted accepted value v1, got %+v", restartedPromise)
	}
}

func TestPaxosRetriesAfterPrepareTimeout(t *testing.T) {
	acceptors := []*Acceptor{
		NewAcceptor("a1"),
		NewAcceptor("a2"),
		NewAcceptor("a3"),
	}
	proposer := NewProposer("p1")
	proposer.Retry.Timeout = 20 * time.Millisecond
	proposer.Retry.MaxRetries = 1
	proposer.Retry.InitialBackoff = time.Millisecond
	learner := &Learner{}
	transport := &flakyTransport{
		delegate:              InProcessTransport{},
		prepareDropsRemaining: 2,
	}

	id, value, ok := proposer.RunWithTransport(acceptors, learner, transport, "retry-value")
	t.Logf("proposal=%s value=%v ok=%t after retry", id, value, ok)
	if !ok {
		t.Fatal("proposal should succeed after one retry")
	}
	if value != "retry-value" {
		t.Fatalf("unexpected value after retry: %v", value)
	}
}

func TestPaxosNetworkTransportHealsPartition(t *testing.T) {
	network := simnet.NewNetwork()
	transport := NewNetworkTransport("p1", network)
	acceptors := []*Acceptor{
		NewAcceptor("a1"),
		NewAcceptor("a2"),
		NewAcceptor("a3"),
	}
	proposer := NewProposer("p1")
	proposer.Retry.MaxRetries = 0
	learner := &Learner{}

	network.PartitionBidirectional("p1", "a2")
	network.PartitionBidirectional("p1", "a3")
	id, _, ok := proposer.RunWithTransport(acceptors, learner, transport, "v1")
	t.Logf("proposal=%s ok=%t under partition", id, ok)
	if ok {
		t.Fatal("proposal should fail while only one acceptor is reachable")
	}

	network.HealBidirectional("p1", "a2")
	network.HealBidirectional("p1", "a3")
	id, value, ok := proposer.RunWithTransport(acceptors, learner, transport, "v1")
	t.Logf("proposal=%s value=%v ok=%t after heal", id, value, ok)
	if !ok || value != "v1" {
		t.Fatalf("expected healed network proposal to succeed with v1, got ok=%t value=%v", ok, value)
	}
}

func TestPaxosNetworkTransportSupportsDelayAndReorder(t *testing.T) {
	network := simnet.NewNetwork()
	network.SetDefaultDelay(2 * time.Millisecond)
	network.EnableReordering(3 * time.Millisecond)
	transport := NewNetworkTransport("p1", network)
	acceptors := []*Acceptor{
		NewAcceptor("a1"),
		NewAcceptor("a2"),
		NewAcceptor("a3"),
	}
	proposer := NewProposer("p1")
	proposer.Retry.Timeout = 100 * time.Millisecond
	learner := &Learner{}

	id, value, ok := proposer.RunWithTransport(acceptors, learner, transport, "delayed")
	t.Logf("proposal=%s value=%v ok=%t with delay+reorder", id, value, ok)
	if !ok || value != "delayed" {
		t.Fatalf("expected delayed/reordered network proposal to succeed, got ok=%t value=%v", ok, value)
	}
}
