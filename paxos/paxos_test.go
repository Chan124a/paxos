package paxos

import "testing"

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

	id, value, ok := proposer.Run(acceptors, learner, "set x=1")
	if !ok {
		t.Fatalf("proposal %v should succeed", id)
	}
	if value != "set x=1" {
		t.Fatalf("unexpected chosen value: %v", value)
	}
	if !learner.Chosen || learner.ChosenValue != "set x=1" {
		t.Fatalf("learner state not updated: %+v", learner)
	}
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

	first := NewProposer("p1")
	learner := &Learner{}
	if _, _, ok := first.Run(acceptors, learner, "v1"); !ok {
		t.Fatal("first proposal should succeed")
	}

	second := NewProposer("p2")
	_, value, ok := second.Run(acceptors, &Learner{}, "v2")
	if !ok {
		t.Fatal("second proposal should succeed")
	}
	if value != "v1" {
		t.Fatalf("expected previously accepted value to win, got %v", value)
	}
}
