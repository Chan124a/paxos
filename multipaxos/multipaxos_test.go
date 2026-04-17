package multipaxos

import "testing"

// TestMultiPaxosReusesLeaderForMultipleSlots verifies the common Multi-Paxos path:
// once a leader has completed the initial prepare phase, it can continue
// proposing values for multiple log slots under the same active proposal.
func TestMultiPaxosReusesLeaderForMultipleSlots(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	leader := NewLeader("leader-1")
	t.Logf("created cluster with %d acceptors and leader %q", len(cluster.Acceptors), leader.NodeID)

	entry1, ok := leader.Propose(cluster, 1, "set x=1")
	if !ok {
		t.Fatal("slot 1 proposal should succeed")
	}
	t.Logf("slot 1 chosen: proposal=%s command=%v", entry1.Proposal, entry1.Command)
	entry2, ok := leader.Propose(cluster, 2, "set y=2")
	if !ok {
		t.Fatal("slot 2 proposal should succeed")
	}
	t.Logf("slot 2 chosen: proposal=%s command=%v", entry2.Proposal, entry2.Command)

	if !leader.Prepared {
		t.Fatal("leader should stay prepared")
	}
	t.Logf("leader remains prepared with active proposal %s", leader.ActiveProposal)
	if entry1.Command != "set x=1" || entry2.Command != "set y=2" {
		t.Fatalf("unexpected entries: %+v %+v", entry1, entry2)
	}

	log := cluster.Log()
	t.Logf("cluster log snapshot: %+v", log)
	if len(log) != 2 {
		t.Fatalf("expected 2 chosen entries, got %d", len(log))
	}
}

// TestMultiPaxosKeepsAcceptedSlotValue verifies the per-slot safety rule:
// if one leader has already caused a slot to be accepted, a later leader may
// take over with a higher proposal number, but it must preserve that slot's
// accepted value instead of overwriting it with a different command.
func TestMultiPaxosKeepsAcceptedSlotValue(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	t.Logf("created cluster with %d acceptors", len(cluster.Acceptors))

	leader1 := NewLeader("leader-1")
	firstEntry, ok := leader1.Propose(cluster, 1, "cmd-1")
	if !ok {
		t.Fatal("first leader should choose slot")
	}
	t.Logf("leader %q chose slot 1: proposal=%s command=%v", leader1.NodeID, firstEntry.Proposal, firstEntry.Command)

	leader2 := NewLeader("leader-2")
	t.Logf("new leader %q attempts to repropose slot 1 with a different command", leader2.NodeID)
	entry, ok := leader2.Propose(cluster, 1, "cmd-2")
	if !ok {
		t.Fatal("second leader should also succeed")
	}
	t.Logf("leader %q observed chosen slot 1 result: proposal=%s command=%v", leader2.NodeID, entry.Proposal, entry.Command)
	if entry.Command != "cmd-1" {
		t.Fatalf("expected chosen slot value to remain cmd-1, got %v", entry.Command)
	}
}
