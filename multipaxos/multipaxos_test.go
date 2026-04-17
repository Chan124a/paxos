package multipaxos

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"consensus/paxos"
	"consensus/simnet"
)

type countingTransport struct {
	delegate           Transport
	mu                 sync.Mutex
	prepareCalls       int
	acceptCalls        int
	queryAcceptedCalls int
	learnCalls         int
	getEntryCalls      int
}

func (t *countingTransport) SendPrepare(target *Acceptor, id paxos.ProposalID) bool {
	t.mu.Lock()
	t.prepareCalls++
	t.mu.Unlock()
	return t.delegate.SendPrepare(target, id)
}

func (t *countingTransport) SendAccept(target *Acceptor, slot int, id paxos.ProposalID, value any) bool {
	t.mu.Lock()
	t.acceptCalls++
	t.mu.Unlock()
	return t.delegate.SendAccept(target, slot, id, value)
}

func (t *countingTransport) SendHeartbeat(target *Acceptor, id paxos.ProposalID, leaseDuration time.Duration) bool {
	return t.delegate.SendHeartbeat(target, id, leaseDuration)
}

func (t *countingTransport) QueryAccepted(target *Acceptor, slot int) (paxos.ProposalID, any, bool) {
	t.mu.Lock()
	t.queryAcceptedCalls++
	t.mu.Unlock()
	return t.delegate.QueryAccepted(target, slot)
}

func (t *countingTransport) Learn(target *Cluster, slot int, proposal paxos.ProposalID, command any) {
	t.mu.Lock()
	t.learnCalls++
	t.mu.Unlock()
	t.delegate.Learn(target, slot, proposal, command)
}

func (t *countingTransport) GetEntry(target *Cluster, slot int) (Entry, bool) {
	t.mu.Lock()
	t.getEntryCalls++
	t.mu.Unlock()
	return t.delegate.GetEntry(target, slot)
}

type flakyTransport struct {
	delegate              Transport
	mu                    sync.Mutex
	prepareDropsRemaining int
}

func (t *flakyTransport) SendPrepare(target *Acceptor, id paxos.ProposalID) bool {
	t.mu.Lock()
	if t.prepareDropsRemaining > 0 {
		t.prepareDropsRemaining--
		t.mu.Unlock()
		return false
	}
	t.mu.Unlock()
	return t.delegate.SendPrepare(target, id)
}

func (t *flakyTransport) SendAccept(target *Acceptor, slot int, id paxos.ProposalID, value any) bool {
	return t.delegate.SendAccept(target, slot, id, value)
}

func (t *flakyTransport) SendHeartbeat(target *Acceptor, id paxos.ProposalID, leaseDuration time.Duration) bool {
	return t.delegate.SendHeartbeat(target, id, leaseDuration)
}

func (t *flakyTransport) QueryAccepted(target *Acceptor, slot int) (paxos.ProposalID, any, bool) {
	return t.delegate.QueryAccepted(target, slot)
}

func (t *flakyTransport) Learn(target *Cluster, slot int, proposal paxos.ProposalID, command any) {
	t.delegate.Learn(target, slot, proposal, command)
}

func (t *flakyTransport) GetEntry(target *Cluster, slot int) (Entry, bool) {
	return t.delegate.GetEntry(target, slot)
}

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

func TestMultiPaxosUsesTransportInterface(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	leader := NewLeader("leader-1")
	transport := &countingTransport{delegate: InProcessTransport{}}

	entry, ok := leader.ProposeWithTransport(cluster, transport, 1, "transport-cmd")
	if !ok {
		t.Fatal("slot proposal should succeed")
	}
	if entry.Command != "transport-cmd" {
		t.Fatalf("unexpected entry command: %v", entry.Command)
	}

	transport.mu.Lock()
	prepareCalls := transport.prepareCalls
	acceptCalls := transport.acceptCalls
	queryAcceptedCalls := transport.queryAcceptedCalls
	learnCalls := transport.learnCalls
	getEntryCalls := transport.getEntryCalls
	transport.mu.Unlock()

	quorum := len(cluster.Acceptors)/2 + 1
	if prepareCalls < quorum || prepareCalls > len(cluster.Acceptors) {
		t.Fatalf("expected prepare calls in [%d,%d], got %d", quorum, len(cluster.Acceptors), prepareCalls)
	}
	if queryAcceptedCalls != len(cluster.Acceptors) {
		t.Fatalf("expected %d accepted queries, got %d", len(cluster.Acceptors), queryAcceptedCalls)
	}
	if acceptCalls < quorum || acceptCalls > len(cluster.Acceptors) {
		t.Fatalf("expected accept calls in [%d,%d], got %d", quorum, len(cluster.Acceptors), acceptCalls)
	}
	if learnCalls != 1 {
		t.Fatalf("expected 1 learn call, got %d", learnCalls)
	}
	if getEntryCalls != 1 {
		t.Fatalf("expected 1 get-entry call, got %d", getEntryCalls)
	}
}

func TestMultiPaxosFaultTransportDisconnectedAcceptorsBreakQuorum(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	leader := NewLeader("leader-1")
	transport := NewFaultInjectingTransport()
	transport.DisconnectAcceptor("a2")
	transport.DisconnectAcceptor("a3")

	entry, ok := leader.ProposeWithTransport(cluster, transport, 1, "cmd-1")
	t.Logf("entry=%+v ok=%t with a2,a3 disconnected", entry, ok)
	if ok {
		t.Fatal("proposal should fail without a majority of reachable acceptors")
	}
}

func TestPersistentAcceptorRestoresSlotState(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "a1.json")

	acceptor := NewPersistentAcceptor("a1", statePath)
	proposal := paxos.ProposalID{Number: 1, NodeID: "leader-1"}
	if !acceptor.Prepare(proposal) {
		t.Fatal("persistent acceptor should accept initial prepare")
	}
	if !acceptor.Accept(1, proposal, "cmd-1") {
		t.Fatal("persistent acceptor should accept initial slot value")
	}

	restarted := NewPersistentAcceptor("a1", statePath)
	proposal, value, ok := restarted.Accepted(1)
	if !ok {
		t.Fatal("restarted acceptor should restore accepted slot state")
	}
	if value != "cmd-1" {
		t.Fatalf("expected persisted slot value cmd-1, got %v", value)
	}
	t.Logf("restored slot 1 state: proposal=%s value=%v", proposal, value)
}

func TestMultiPaxosRetriesAfterPrepareTimeout(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	leader := NewLeader("leader-1")
	leader.Retry.Timeout = 20 * time.Millisecond
	leader.Retry.MaxRetries = 1
	leader.Retry.InitialBackoff = time.Millisecond
	transport := &flakyTransport{
		delegate:              InProcessTransport{},
		prepareDropsRemaining: 2,
	}

	entry, ok := leader.ProposeWithTransport(cluster, transport, 1, "retry-cmd")
	t.Logf("entry=%+v ok=%t after retry", entry, ok)
	if !ok {
		t.Fatal("proposal should succeed after one retry")
	}
	if entry.Command != "retry-cmd" {
		t.Fatalf("unexpected entry command after retry: %v", entry.Command)
	}
}

func TestReplicaAppliesChosenEntriesInSlotOrder(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	stateMachine := &SliceStateMachine{}
	replica := NewReplica("r1", stateMachine)
	cluster.AddReplica(replica)

	leader := NewLeader("leader-1")
	entry1, ok := leader.Propose(cluster, 1, "set x=1")
	if !ok {
		t.Fatal("slot 1 proposal should succeed")
	}
	entry2, ok := leader.Propose(cluster, 2, "set y=2")
	if !ok {
		t.Fatal("slot 2 proposal should succeed")
	}

	commitIndex, applied := replica.Snapshot()
	t.Logf("replica applied entries after %+v %+v: %+v", entry1, entry2, applied)
	if commitIndex != 2 {
		t.Fatalf("expected commit index 2, got %d", commitIndex)
	}
	if len(applied) != 2 {
		t.Fatalf("expected 2 applied commands, got %d", len(applied))
	}
	if applied[0].Slot != 1 || applied[0].Command != "set x=1" {
		t.Fatalf("unexpected first applied command: %+v", applied[0])
	}
	if applied[1].Slot != 2 || applied[1].Command != "set y=2" {
		t.Fatalf("unexpected second applied command: %+v", applied[1])
	}
}

func TestReplicaWaitsForMissingLowerSlotBeforeApply(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	stateMachine := &SliceStateMachine{}
	replica := NewReplica("r1", stateMachine)
	cluster.AddReplica(replica)

	replica.Learn(Entry{Slot: 2, Proposal: paxos.ProposalID{Number: 1, NodeID: "leader-1"}, Command: "cmd-2"})
	commitIndex, applied := replica.Snapshot()
	if commitIndex != 0 {
		t.Fatalf("expected commit index 0 before slot 1 arrives, got %d", commitIndex)
	}
	if len(applied) != 0 {
		t.Fatalf("expected no applied commands before slot 1 arrives, got %+v", applied)
	}

	replica.Learn(Entry{Slot: 1, Proposal: paxos.ProposalID{Number: 1, NodeID: "leader-1"}, Command: "cmd-1"})
	commitIndex, applied = replica.Snapshot()
	t.Logf("replica applied after filling slot 1 gap: %+v", applied)
	if commitIndex != 2 {
		t.Fatalf("expected commit index 2 after filling gap, got %d", commitIndex)
	}
	if len(applied) != 2 {
		t.Fatalf("expected 2 applied commands after filling gap, got %d", len(applied))
	}
	if applied[0].Slot != 1 || applied[1].Slot != 2 {
		t.Fatalf("expected slot order [1,2], got %+v", applied)
	}
}

// TestLeaderFillGapChoosesNoOp verifies that a leader can explicitly repair a
// missing slot with a reserved no-op entry so ordered replica apply can resume.
func TestLeaderFillGapChoosesNoOp(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	stateMachine := &SliceStateMachine{}
	replica := NewReplica("r1", stateMachine)
	cluster.AddReplica(replica)

	leader := NewLeader("leader-1")
	entry2, ok := leader.Propose(cluster, 2, "cmd-2")
	if !ok {
		t.Fatal("slot 2 proposal should succeed before gap repair")
	}
	t.Logf("slot 2 chosen before repair: %+v", entry2)

	commitIndex, applied := replica.Snapshot()
	if commitIndex != 0 {
		t.Fatalf("expected commit index 0 before gap repair, got %d", commitIndex)
	}
	if len(applied) != 0 {
		t.Fatalf("expected no applied commands before gap repair, got %+v", applied)
	}

	entry1, ok := leader.FillGap(cluster, 1)
	if !ok {
		t.Fatal("gap fill for slot 1 should succeed")
	}
	t.Logf("slot 1 repaired with entry: %+v", entry1)
	if entry1.Command != NoOpCommand {
		t.Fatalf("expected no-op command for repaired slot, got %v", entry1.Command)
	}

	commitIndex, applied = replica.Snapshot()
	t.Logf("replica applied after gap repair: %+v", applied)
	if commitIndex != 2 {
		t.Fatalf("expected commit index 2 after gap repair, got %d", commitIndex)
	}
	if len(applied) != 2 {
		t.Fatalf("expected 2 applied commands after gap repair, got %d", len(applied))
	}
	if applied[0].Slot != 1 || applied[0].Command != NoOpCommand {
		t.Fatalf("expected slot 1 no-op apply, got %+v", applied[0])
	}
	if applied[1].Slot != 2 || applied[1].Command != "cmd-2" {
		t.Fatalf("expected slot 2 command to remain cmd-2, got %+v", applied[1])
	}
}

// TestLeaderFillGapPreservesExistingSlotValue verifies that gap repair still
// follows Paxos safety and does not overwrite a slot that already has a value.
func TestLeaderFillGapPreservesExistingSlotValue(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")

	leader1 := NewLeader("leader-1")
	entry, ok := leader1.Propose(cluster, 1, "cmd-1")
	if !ok {
		t.Fatal("slot 1 proposal should succeed")
	}
	t.Logf("leader %q chose slot 1: %+v", leader1.NodeID, entry)

	leader2 := NewLeader("leader-2")
	repaired, ok := leader2.FillGap(cluster, 1)
	if !ok {
		t.Fatal("fill-gap on an already chosen slot should still succeed")
	}
	t.Logf("leader %q fill-gap result for slot 1: %+v", leader2.NodeID, repaired)
	if repaired.Command != "cmd-1" {
		t.Fatalf("expected existing slot value cmd-1 to be preserved, got %v", repaired.Command)
	}
}

func TestMultiPaxosContinuesUnderMinorityNetworkPartition(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3", "a4", "a5")
	stateMachine := &SliceStateMachine{}
	replica := NewReplica("r1", stateMachine)
	cluster.AddReplica(replica)

	leader := NewLeader("leader-1")
	transport := NewFaultInjectingTransport()
	transport.DisconnectAcceptor("a4")
	transport.DisconnectAcceptor("a5")

	entry1, ok := leader.ProposeWithTransport(cluster, transport, 1, "set x=1")
	if !ok {
		t.Fatal("slot 1 should still succeed with a reachable majority")
	}
	entry2, ok := leader.ProposeWithTransport(cluster, transport, 2, "set y=2")
	if !ok {
		t.Fatal("slot 2 should still succeed with a reachable majority")
	}

	commitIndex, applied := replica.Snapshot()
	t.Logf("entries under minority partition: %+v %+v", entry1, entry2)
	t.Logf("replica applied under minority partition: %+v", applied)
	if commitIndex != 2 {
		t.Fatalf("expected commit index 2, got %d", commitIndex)
	}
	if len(applied) != 2 {
		t.Fatalf("expected 2 applied commands, got %d", len(applied))
	}
}

func TestMultiPaxosRecoversAfterAcceptorRestart(t *testing.T) {
	dir := t.TempDir()
	a1 := NewPersistentAcceptor("a1", filepath.Join(dir, "a1.json"))
	a2 := NewPersistentAcceptor("a2", filepath.Join(dir, "a2.json"))
	a3 := NewPersistentAcceptor("a3", filepath.Join(dir, "a3.json"))

	cluster := &Cluster{Acceptors: []*Acceptor{a1, a2, a3}}
	stateMachine := &SliceStateMachine{}
	replica := NewReplica("r1", stateMachine)
	cluster.AddReplica(replica)

	leader1 := NewLeader("leader-1")
	entry1, ok := leader1.Propose(cluster, 1, "cmd-1")
	if !ok {
		t.Fatal("first proposal should succeed before restart")
	}

	cluster.Acceptors[0] = NewPersistentAcceptor("a1", filepath.Join(dir, "a1.json"))
	cluster.Acceptors[1] = NewPersistentAcceptor("a2", filepath.Join(dir, "a2.json"))
	cluster.Acceptors[2] = NewPersistentAcceptor("a3", filepath.Join(dir, "a3.json"))

	leader2 := NewLeader("leader-2")
	entry1Recovered, ok := leader2.Propose(cluster, 1, "cmd-overwrite")
	if !ok {
		t.Fatal("recovery proposal for slot 1 should succeed after restart")
	}
	if entry1Recovered.Command != "cmd-1" {
		t.Fatalf("expected slot 1 value to remain cmd-1 after restart, got %v", entry1Recovered.Command)
	}

	entry2, ok := leader2.Propose(cluster, 2, "cmd-2")
	if !ok {
		t.Fatal("new proposal after restart should succeed")
	}

	commitIndex, applied := replica.Snapshot()
	t.Logf("pre-restart entry: %+v", entry1)
	t.Logf("post-restart recovered slot 1: %+v", entry1Recovered)
	t.Logf("post-restart new slot 2: %+v", entry2)
	t.Logf("replica applied after restart: %+v", applied)
	if commitIndex != 2 {
		t.Fatalf("expected commit index 2 after restart, got %d", commitIndex)
	}
	if len(applied) != 2 || applied[0].Command != "cmd-1" || applied[1].Command != "cmd-2" {
		t.Fatalf("unexpected applied commands after restart: %+v", applied)
	}
}

func TestReplicaRecoversHistoricalLogOnLateJoin(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	leader := NewLeader("leader-1")

	entry1, ok := leader.Propose(cluster, 1, "set x=1")
	if !ok {
		t.Fatal("slot 1 proposal should succeed")
	}
	entry2, ok := leader.Propose(cluster, 2, "set y=2")
	if !ok {
		t.Fatal("slot 2 proposal should succeed")
	}

	stateMachine := &SliceStateMachine{}
	lateReplica := NewReplica("late-r1", stateMachine)
	cluster.AddReplica(lateReplica)

	commitIndex, applied := lateReplica.Snapshot()
	t.Logf("existing cluster log before late join: %+v %+v", entry1, entry2)
	t.Logf("late replica recovered applied history: %+v", applied)
	if commitIndex != 2 {
		t.Fatalf("expected late replica commit index 2, got %d", commitIndex)
	}
	if len(applied) != 2 {
		t.Fatalf("expected late replica to recover 2 commands, got %d", len(applied))
	}
	if applied[0].Slot != 1 || applied[1].Slot != 2 {
		t.Fatalf("expected recovered slot order [1,2], got %+v", applied)
	}
}

func TestPersistentClusterRestoresChosenLogAfterRestart(t *testing.T) {
	dir := t.TempDir()
	clusterPath := filepath.Join(dir, "cluster.json")
	a1 := NewPersistentAcceptor("a1", filepath.Join(dir, "a1.json"))
	a2 := NewPersistentAcceptor("a2", filepath.Join(dir, "a2.json"))
	a3 := NewPersistentAcceptor("a3", filepath.Join(dir, "a3.json"))

	cluster := NewPersistentCluster(clusterPath, a1, a2, a3)
	leader := NewLeader("leader-1")
	entry1, ok := leader.Propose(cluster, 1, "set x=1")
	if !ok {
		t.Fatal("slot 1 proposal should succeed")
	}
	entry2, ok := leader.Propose(cluster, 2, "set y=2")
	if !ok {
		t.Fatal("slot 2 proposal should succeed")
	}

	restartedCluster := NewPersistentCluster(
		clusterPath,
		NewPersistentAcceptor("a1", filepath.Join(dir, "a1.json")),
		NewPersistentAcceptor("a2", filepath.Join(dir, "a2.json")),
		NewPersistentAcceptor("a3", filepath.Join(dir, "a3.json")),
	)
	log := restartedCluster.Log()
	t.Logf("entries before restart: %+v %+v", entry1, entry2)
	t.Logf("restored cluster log: %+v", log)
	if len(log) != 2 {
		t.Fatalf("expected restored cluster log length 2, got %d", len(log))
	}
	if log[0].Slot != 1 || log[1].Slot != 2 {
		t.Fatalf("expected restored slot order [1,2], got %+v", log)
	}
}

func TestPersistentReplicaRestoresCommitStateAfterRestart(t *testing.T) {
	dir := t.TempDir()
	clusterPath := filepath.Join(dir, "cluster.json")
	replicaPath := filepath.Join(dir, "replica.json")
	a1 := NewPersistentAcceptor("a1", filepath.Join(dir, "a1.json"))
	a2 := NewPersistentAcceptor("a2", filepath.Join(dir, "a2.json"))
	a3 := NewPersistentAcceptor("a3", filepath.Join(dir, "a3.json"))

	cluster := NewPersistentCluster(clusterPath, a1, a2, a3)
	stateMachine := &SliceStateMachine{}
	replica := NewPersistentReplica("r1", replicaPath, stateMachine)
	cluster.AddReplica(replica)

	leader := NewLeader("leader-1")
	if _, ok := leader.Propose(cluster, 1, "cmd-1"); !ok {
		t.Fatal("slot 1 proposal should succeed")
	}
	if _, ok := leader.Propose(cluster, 2, "cmd-2"); !ok {
		t.Fatal("slot 2 proposal should succeed")
	}

	restartedStateMachine := &SliceStateMachine{}
	restartedReplica := NewPersistentReplica("r1", replicaPath, restartedStateMachine)
	commitIndex, applied := restartedReplica.Snapshot()
	t.Logf("restored replica before rejoin: commitIndex=%d applied=%+v", commitIndex, applied)
	if commitIndex != 2 {
		t.Fatalf("expected restored commit index 2, got %d", commitIndex)
	}
	if len(applied) != 2 {
		t.Fatalf("expected restored applied length 2, got %d", len(applied))
	}

	restartedCluster := NewPersistentCluster(
		clusterPath,
		NewPersistentAcceptor("a1", filepath.Join(dir, "a1.json")),
		NewPersistentAcceptor("a2", filepath.Join(dir, "a2.json")),
		NewPersistentAcceptor("a3", filepath.Join(dir, "a3.json")),
	)
	restartedCluster.AddReplica(restartedReplica)

	leader2 := NewLeader("leader-2")
	if _, ok := leader2.Propose(restartedCluster, 3, "cmd-3"); !ok {
		t.Fatal("slot 3 proposal should succeed after replica restart")
	}

	commitIndex, applied = restartedReplica.Snapshot()
	t.Logf("restored replica after new slot: commitIndex=%d applied=%+v", commitIndex, applied)
	if commitIndex != 3 {
		t.Fatalf("expected commit index 3 after restart and new slot, got %d", commitIndex)
	}
	if len(applied) != 3 || applied[2].Command != "cmd-3" {
		t.Fatalf("unexpected applied history after restart: %+v", applied)
	}
}

func TestLeaderHeartbeatKeepsLeaseAlive(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	leader := NewLeader("leader-1")
	leader.Lease.LeaseDuration = 40 * time.Millisecond
	leader.Lease.HeartbeatInterval = 10 * time.Millisecond
	leader.Retry.MaxRetries = 0

	if !leader.Prepare(cluster) {
		t.Fatal("leader prepare should succeed")
	}
	initialProposal := leader.ActiveProposal
	leader.StartHeartbeats(cluster, InProcessTransport{})
	defer leader.StopHeartbeats()

	time.Sleep(90 * time.Millisecond)
	if !leader.IsLeaseActive() {
		t.Fatal("leader lease should remain active while heartbeats are running")
	}

	entry, ok := leader.Propose(cluster, 1, "cmd-1")
	t.Logf("entry after heartbeats: %+v", entry)
	if !ok {
		t.Fatal("proposal should succeed with active heartbeat-maintained lease")
	}
	if !leader.ActiveProposal.Equal(initialProposal) {
		t.Fatalf("expected active proposal to stay %s, got %s", initialProposal, leader.ActiveProposal)
	}
}

func TestLeaderRepreparesAfterLeaseExpiry(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	leader := NewLeader("leader-1")
	leader.Lease.LeaseDuration = 20 * time.Millisecond
	leader.Lease.HeartbeatInterval = 5 * time.Millisecond
	leader.Retry.MaxRetries = 0

	if !leader.Prepare(cluster) {
		t.Fatal("leader prepare should succeed")
	}
	initialProposal := leader.ActiveProposal
	time.Sleep(35 * time.Millisecond)
	if leader.IsLeaseActive() {
		t.Fatal("lease should expire without heartbeats")
	}

	entry, ok := leader.Propose(cluster, 1, "cmd-1")
	t.Logf("entry after lease expiry: %+v", entry)
	if !ok {
		t.Fatal("proposal should succeed after re-prepare")
	}
	if !leader.ActiveProposal.Greater(initialProposal) {
		t.Fatalf("expected re-prepare to advance proposal beyond %s, got %s", initialProposal, leader.ActiveProposal)
	}
}

func TestConcurrentLeadersConvergeOnSingleSlotValue(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	leader1 := NewLeader("leader-1")
	leader2 := NewLeader("leader-2")

	start := make(chan struct{})
	type result struct {
		leader string
		entry  Entry
		ok     bool
	}
	results := make(chan result, 2)

	go func() {
		<-start
		entry, ok := leader1.Propose(cluster, 1, "cmd-from-leader-1")
		results <- result{leader: leader1.NodeID, entry: entry, ok: ok}
	}()
	go func() {
		<-start
		entry, ok := leader2.Propose(cluster, 1, "cmd-from-leader-2")
		results <- result{leader: leader2.NodeID, entry: entry, ok: ok}
	}()

	close(start)
	first := <-results
	second := <-results
	log := cluster.Log()
	t.Logf("concurrent results: %+v %+v", first, second)
	t.Logf("final log after concurrent leaders: %+v", log)

	if len(log) != 1 {
		t.Fatalf("expected exactly one chosen entry for slot 1, got %+v", log)
	}
	if log[0].Slot != 1 {
		t.Fatalf("expected chosen slot 1, got %+v", log[0])
	}
	if first.ok && first.entry.Command != log[0].Command {
		t.Fatalf("first leader observed %v, but chosen value is %v", first.entry.Command, log[0].Command)
	}
	if second.ok && second.entry.Command != log[0].Command {
		t.Fatalf("second leader observed %v, but chosen value is %v", second.entry.Command, log[0].Command)
	}
	if !first.ok && !second.ok {
		t.Fatal("expected at least one concurrent leader attempt to succeed")
	}
}

func TestRepeatedLeaderTakeoverPreservesChosenSlotValue(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")

	leader1 := NewLeader("leader-1")
	entry1, ok := leader1.Propose(cluster, 1, "cmd-1")
	if !ok {
		t.Fatal("first leader should choose slot 1")
	}

	leader2 := NewLeader("leader-2")
	entry2, ok := leader2.Propose(cluster, 1, "cmd-2")
	if !ok {
		t.Fatal("second leader should complete slot 1 takeover")
	}

	leader3 := NewLeader("leader-3")
	entry3, ok := leader3.Propose(cluster, 1, "cmd-3")
	if !ok {
		t.Fatal("third leader should complete slot 1 takeover")
	}

	t.Logf("repeated takeover results: %+v %+v %+v", entry1, entry2, entry3)
	if entry1.Command != "cmd-1" {
		t.Fatalf("expected initial chosen value cmd-1, got %v", entry1.Command)
	}
	if entry2.Command != "cmd-1" || entry3.Command != "cmd-1" {
		t.Fatalf("expected later takeovers to preserve cmd-1, got entry2=%+v entry3=%+v", entry2, entry3)
	}
}

func TestLeaderRetriesAcrossMultipleFailedPrepareRounds(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")
	leader := NewLeader("leader-1")
	leader.Retry.Timeout = 20 * time.Millisecond
	leader.Retry.MaxRetries = 2
	leader.Retry.InitialBackoff = time.Millisecond
	transport := &flakyTransport{
		delegate:              InProcessTransport{},
		prepareDropsRemaining: 5,
	}

	entry, ok := leader.ProposeWithTransport(cluster, transport, 1, "retry-after-many-failures")
	t.Logf("entry after repeated failed prepare rounds: %+v", entry)
	if !ok {
		t.Fatal("proposal should succeed after exhausting multiple failed prepare rounds")
	}
	if entry.Command != "retry-after-many-failures" {
		t.Fatalf("unexpected command after repeated retries: %v", entry.Command)
	}
	if leader.ActiveProposal.Number < 3 {
		t.Fatalf("expected proposal number to advance across retries, got %s", leader.ActiveProposal)
	}
}

func TestStaleLeaderCanRecoverAfterBeingPreempted(t *testing.T) {
	cluster := NewCluster("a1", "a2", "a3")

	leader1 := NewLeader("leader-1")
	leader1.Retry.Timeout = 20 * time.Millisecond
	leader1.Retry.MaxRetries = 1
	leader1.Retry.InitialBackoff = time.Millisecond
	if !leader1.Prepare(cluster) {
		t.Fatal("leader1 prepare should succeed")
	}
	initialProposal := leader1.ActiveProposal

	leader2 := NewLeader("leader-2")
	entry1, ok := leader2.Propose(cluster, 1, "cmd-from-leader-2")
	if !ok {
		t.Fatal("leader2 should preempt and choose slot 1")
	}

	entry2, ok := leader1.Propose(cluster, 2, "cmd-from-leader-1")
	t.Logf("leader2 chosen entry: %+v", entry1)
	t.Logf("leader1 recovered entry after preemption: %+v", entry2)
	if !ok {
		t.Fatal("stale leader should recover by re-preparing and then choose slot 2")
	}
	if !leader1.ActiveProposal.Greater(initialProposal) {
		t.Fatalf("expected stale leader to advance proposal beyond %s, got %s", initialProposal, leader1.ActiveProposal)
	}
	if entry2.Slot != 2 || entry2.Command != "cmd-from-leader-1" {
		t.Fatalf("unexpected recovered slot 2 entry: %+v", entry2)
	}
}

func TestMultiPaxosNetworkTransportHealsPartitionAndContinues(t *testing.T) {
	network := simnet.NewNetwork()
	transport := NewNetworkTransport("leader-1", network)
	cluster := NewCluster("a1", "a2", "a3", "a4", "a5")
	leader := NewLeader("leader-1")
	leader.Retry.MaxRetries = 0

	network.PartitionBidirectional("leader-1", "a3")
	network.PartitionBidirectional("leader-1", "a4")
	network.PartitionBidirectional("leader-1", "a5")
	entry, ok := leader.ProposeWithTransport(cluster, transport, 1, "cmd-1")
	t.Logf("entry=%+v ok=%t under majority partition", entry, ok)
	if ok {
		t.Fatal("proposal should fail when the leader cannot reach a majority")
	}

	network.HealBidirectional("leader-1", "a3")
	network.HealBidirectional("leader-1", "a4")
	network.HealBidirectional("leader-1", "a5")
	entry, ok = leader.ProposeWithTransport(cluster, transport, 1, "cmd-1")
	t.Logf("entry=%+v ok=%t after heal", entry, ok)
	if !ok || entry.Command != "cmd-1" {
		t.Fatalf("expected proposal to succeed after heal, got ok=%t entry=%+v", ok, entry)
	}
}

func TestMultiPaxosNetworkTransportSupportsDelayAndReorder(t *testing.T) {
	network := simnet.NewNetwork()
	network.SetDefaultDelay(2 * time.Millisecond)
	network.EnableReordering(3 * time.Millisecond)
	transport := NewNetworkTransport("leader-1", network)
	cluster := NewCluster("a1", "a2", "a3")
	stateMachine := &SliceStateMachine{}
	replica := NewReplica("r1", stateMachine)
	cluster.AddReplica(replica)

	leader := NewLeader("leader-1")
	leader.Retry.Timeout = 100 * time.Millisecond
	entry1, ok := leader.ProposeWithTransport(cluster, transport, 1, "cmd-1")
	if !ok {
		t.Fatal("slot 1 should succeed with delayed/reordered transport")
	}
	entry2, ok := leader.ProposeWithTransport(cluster, transport, 2, "cmd-2")
	if !ok {
		t.Fatal("slot 2 should succeed with delayed/reordered transport")
	}

	commitIndex, applied := replica.Snapshot()
	t.Logf("entries with delay+reorder: %+v %+v", entry1, entry2)
	t.Logf("replica applied with delay+reorder: %+v", applied)
	if commitIndex != 2 {
		t.Fatalf("expected commit index 2, got %d", commitIndex)
	}
}
