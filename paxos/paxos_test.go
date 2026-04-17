package paxos

import "testing"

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
