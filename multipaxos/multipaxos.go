package multipaxos

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"consensus/paxos"
)

// Entry is the chosen log entry for a specific slot in the replicated log.
type Entry struct {
	Slot     int
	Command  any
	Proposal paxos.ProposalID
}

// NoOpCommand is the placeholder command used to fill an empty log slot.
//
// This implementation treats it as a reserved sentinel value for educational
// gap-repair scenarios.
const NoOpCommand = "__multi_paxos_noop__"

// StateMachine applies committed log commands in slot order.
type StateMachine interface {
	Apply(slot int, command any) error
}

// AppliedCommand records one state-machine application event.
type AppliedCommand struct {
	Slot    int
	Command any
}

// SliceStateMachine is a tiny in-memory state machine that records applied commands.
type SliceStateMachine struct {
	mu      sync.Mutex
	applied []AppliedCommand
}

// Apply appends the command to the applied history.
func (s *SliceStateMachine) Apply(slot int, command any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = append(s.applied, AppliedCommand{Slot: slot, Command: command})
	return nil
}

// Applied returns a snapshot of the applied command history.
func (s *SliceStateMachine) Applied() []AppliedCommand {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]AppliedCommand, len(s.applied))
	copy(out, s.applied)
	return out
}

// Restore replaces the applied history with a previously persisted snapshot.
func (s *SliceStateMachine) Restore(applied []AppliedCommand) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = make([]AppliedCommand, len(applied))
	copy(s.applied, applied)
}

// slotState stores the promise and accepted value tracked for one log slot.
//
// In this simplified implementation, the same structure is also reused for the
// metadata slot that represents the leader-level promise.
type slotState struct {
	promised   paxos.ProposalID
	hasPromise bool
	leaseUntil time.Time

	acceptedProposal paxos.ProposalID
	acceptedValue    any
	hasAccepted      bool
}

// prepareRequest is the internal actor message for leader-level phase 1.
type prepareRequest struct {
	id   paxos.ProposalID
	resp chan bool
}

// acceptRequest is the internal actor message for one slot phase 2 request.
type acceptRequest struct {
	slot  int
	id    paxos.ProposalID
	value any
	resp  chan bool
}

// acceptedRequest asks an acceptor actor for the accepted state of one slot.
type acceptedRequest struct {
	slot int
	resp chan acceptedResponse
}

// heartbeatRequest renews the active leader lease on one acceptor.
type heartbeatRequest struct {
	id            paxos.ProposalID
	leaseDuration time.Duration
	resp          chan bool
}

// acceptedResponse is the internal reply for acceptedRequest.
type acceptedResponse struct {
	proposal paxos.ProposalID
	value    any
	ok       bool
}

// acceptedStateResult is the fan-in result shape used by the leader while
// collecting accepted slot state from multiple acceptors.
type acceptedStateResult struct {
	proposal paxos.ProposalID
	value    any
	ok       bool
}

// acceptorState is the mutable state owned by one Multi-Paxos acceptor actor.
type acceptorState struct {
	slots map[int]*slotState
}

// persistedAcceptorState is the on-disk JSON form of acceptorState.
type persistedAcceptorState struct {
	Slots map[int]persistedSlotState `json:"slots"`
}

// persistedSlotState is the JSON form of one slotState bucket.
type persistedSlotState struct {
	Promised         paxos.ProposalID `json:"promised"`
	HasPromise       bool             `json:"has_promise"`
	LeaseUntil       time.Time        `json:"lease_until"`
	AcceptedProposal paxos.ProposalID `json:"accepted_proposal"`
	AcceptedValue    any              `json:"accepted_value"`
	HasAccepted      bool             `json:"has_accepted"`
}

// acceptorStateStore abstracts loading and saving acceptor snapshots.
type acceptorStateStore interface {
	Load() (persistedAcceptorState, bool, error)
	Save(persistedAcceptorState) error
}

// fileAcceptorStateStore persists one acceptor snapshot in one JSON file.
type fileAcceptorStateStore struct {
	path string
}

// Load reads the latest persisted acceptor snapshot from disk.
func (s *fileAcceptorStateStore) Load() (persistedAcceptorState, bool, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return persistedAcceptorState{}, false, nil
		}
		return persistedAcceptorState{}, false, err
	}

	var state persistedAcceptorState
	if err := json.Unmarshal(data, &state); err != nil {
		return persistedAcceptorState{}, false, err
	}
	return state, true, nil
}

// Save writes the current acceptor snapshot to disk.
func (s *fileAcceptorStateStore) Save(state persistedAcceptorState) error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.path, data, 0o644)
}

// Acceptor stores the acceptor state required by Multi-Paxos.
//
// State is tracked per slot so different log positions can be chosen
// independently, while slot 0 is used here as simplified metadata for the
// leader-level promise established during prepare.
type Acceptor struct {
	ID string

	startOnce sync.Once
	inbox     chan any
	store     acceptorStateStore
}

// NewAcceptor creates an acceptor with empty per-slot state.
func NewAcceptor(id string) *Acceptor {
	return &Acceptor{ID: id}
}

// NewPersistentAcceptor creates an acceptor backed by a file on disk.
//
// The acceptor reloads leader promise state and all per-slot accepted values
// when started again.
func NewPersistentAcceptor(id string, path string) *Acceptor {
	return &Acceptor{
		ID:    id,
		store: &fileAcceptorStateStore{path: path},
	}
}

// slot returns the state bucket for the given slot, creating it on first use.
func (s *acceptorState) slot(slot int) *slotState {
	state, ok := s.slots[slot]
	if !ok {
		state = &slotState{}
		s.slots[slot] = state
	}
	return state
}

// Prepare handles the leader-level phase-1 request.
//
// In this simplified Multi-Paxos model, a successful prepare lets the leader
// reuse the same active proposal for later slots without repeating phase 1 for
// every slot.
func (a *Acceptor) Prepare(id paxos.ProposalID) bool {
	a.ensureLoop()
	resp := make(chan bool, 1)
	a.inbox <- prepareRequest{id: id, resp: resp}
	return <-resp
}

// Accept handles a phase-2 request for one log slot.
//
// The request succeeds only if neither the leader-level promise nor the
// slot-specific promise has already advanced beyond the supplied proposal.
func (a *Acceptor) Accept(slot int, id paxos.ProposalID, value any) bool {
	a.ensureLoop()
	resp := make(chan bool, 1)
	a.inbox <- acceptRequest{slot: slot, id: id, value: value, resp: resp}
	return <-resp
}

// Accepted returns the accepted proposal and value for a slot, if any.
func (a *Acceptor) Accepted(slot int) (paxos.ProposalID, any, bool) {
	a.ensureLoop()
	resp := make(chan acceptedResponse, 1)
	a.inbox <- acceptedRequest{slot: slot, resp: resp}
	result := <-resp
	return result.proposal, result.value, result.ok
}

// Heartbeat renews the leader lease for the active proposal.
func (a *Acceptor) Heartbeat(id paxos.ProposalID, leaseDuration time.Duration) bool {
	a.ensureLoop()
	resp := make(chan bool, 1)
	a.inbox <- heartbeatRequest{id: id, leaseDuration: leaseDuration, resp: resp}
	return <-resp
}

// ensureLoop lazily starts the acceptor goroutine on first use.
func (a *Acceptor) ensureLoop() {
	a.startOnce.Do(func() {
		a.inbox = make(chan any)
		go a.loop()
	})
}

// loop serializes all per-slot acceptor state transitions.
func (a *Acceptor) loop() {
	state := a.loadState()
	for msg := range a.inbox {
		switch req := msg.(type) {
		case prepareRequest:
			ok, changed := state.handlePrepare(req.id)
			if changed {
				a.saveState(state)
			}
			req.resp <- ok
		case acceptRequest:
			ok, changed := state.handleAccept(req.slot, req.id, req.value)
			if changed {
				a.saveState(state)
			}
			req.resp <- ok
		case heartbeatRequest:
			ok, changed := state.handleHeartbeat(req.id, req.leaseDuration)
			if changed {
				a.saveState(state)
			}
			req.resp <- ok
		case acceptedRequest:
			proposal, value, ok := state.handleAccepted(req.slot)
			req.resp <- acceptedResponse{proposal: proposal, value: value, ok: ok}
		}
	}
}

// loadState restores persisted slot state when storage is configured.
func (a *Acceptor) loadState() acceptorState {
	if a.store == nil {
		return acceptorState{slots: make(map[int]*slotState)}
	}
	persisted, ok, err := a.store.Load()
	if err != nil {
		panic(fmt.Sprintf("multipaxos acceptor %s failed to load persisted state: %v", a.ID, err))
	}
	if !ok || persisted.Slots == nil {
		return acceptorState{slots: make(map[int]*slotState)}
	}
	slots := make(map[int]*slotState, len(persisted.Slots))
	for slot, persistedSlot := range persisted.Slots {
		slots[slot] = &slotState{
			promised:         persistedSlot.Promised,
			hasPromise:       persistedSlot.HasPromise,
			leaseUntil:       persistedSlot.LeaseUntil,
			acceptedProposal: persistedSlot.AcceptedProposal,
			acceptedValue:    persistedSlot.AcceptedValue,
			hasAccepted:      persistedSlot.HasAccepted,
		}
	}
	return acceptorState{slots: slots}
}

// saveState persists the current slot state when storage is configured.
func (a *Acceptor) saveState(state acceptorState) {
	if a.store == nil {
		return
	}
	slots := make(map[int]persistedSlotState, len(state.slots))
	for slot, slotState := range state.slots {
		slots[slot] = persistedSlotState{
			Promised:         slotState.promised,
			HasPromise:       slotState.hasPromise,
			LeaseUntil:       slotState.leaseUntil,
			AcceptedProposal: slotState.acceptedProposal,
			AcceptedValue:    slotState.acceptedValue,
			HasAccepted:      slotState.hasAccepted,
		}
	}
	if err := a.store.Save(persistedAcceptorState{Slots: slots}); err != nil {
		panic(fmt.Sprintf("multipaxos acceptor %s failed to persist state: %v", a.ID, err))
	}
}

// handlePrepare applies the leader-level phase-1 rules.
func (s *acceptorState) handlePrepare(id paxos.ProposalID) (bool, bool) {
	meta := s.slot(0)
	if meta.hasPromise && meta.leaseUntil.After(time.Now()) && !meta.promised.Equal(id) {
		return false, false
	}
	if meta.hasPromise && meta.promised.Greater(id) {
		return false, false
	}
	meta.promised = id
	meta.hasPromise = true
	meta.leaseUntil = time.Now()
	return true, true
}

// handleAccept applies the phase-2 rules for one log slot.
func (s *acceptorState) handleAccept(slot int, id paxos.ProposalID, value any) (bool, bool) {
	meta := s.slot(0)
	if meta.hasPromise && meta.promised.Greater(id) {
		return false, false
	}
	meta.promised = id
	meta.hasPromise = true

	state := s.slot(slot)
	if state.hasPromise && state.promised.Greater(id) {
		return false, false
	}

	state.promised = id
	state.hasPromise = true
	state.acceptedProposal = id
	state.acceptedValue = value
	state.hasAccepted = true
	return true, true
}

// handleAccepted returns the accepted state currently recorded for one slot.
func (s *acceptorState) handleAccepted(slot int) (paxos.ProposalID, any, bool) {
	state := s.slot(slot)
	if !state.hasAccepted {
		return paxos.ProposalID{}, nil, false
	}
	return state.acceptedProposal, state.acceptedValue, true
}

// handleHeartbeat renews the lease for the currently active leader proposal.
func (s *acceptorState) handleHeartbeat(id paxos.ProposalID, leaseDuration time.Duration) (bool, bool) {
	meta := s.slot(0)
	if !meta.hasPromise || !meta.promised.Equal(id) {
		return false, false
	}
	meta.leaseUntil = time.Now().Add(leaseDuration)
	return true, true
}

// learnRequest is the internal actor message for recording one chosen entry.
type learnRequest struct {
	slot     int
	proposal paxos.ProposalID
	command  any
	done     chan struct{}
}

// addReplicaRequest registers a replica and asks for historical log replay.
type addReplicaRequest struct {
	replica *Replica
	done    chan struct{}
}

// logRequest asks the cluster actor for a sorted log snapshot.
type logRequest struct {
	resp chan []Entry
}

// getEntryRequest asks the cluster actor for one chosen slot.
type getEntryRequest struct {
	slot int
	resp chan getEntryResponse
}

// getEntryResponse is the internal reply for getEntryRequest.
type getEntryResponse struct {
	entry Entry
	ok    bool
}

// clusterState is the mutable state owned by the cluster actor.
type clusterState struct {
	log      map[int]Entry
	replicas []*Replica
}

// persistedClusterState is the on-disk JSON form of clusterState.
type persistedClusterState struct {
	Log map[int]Entry `json:"log"`
}

// clusterStateStore abstracts loading and saving chosen-log snapshots.
type clusterStateStore interface {
	Load() (persistedClusterState, bool, error)
	Save(persistedClusterState) error
}

// fileClusterStateStore persists one cluster log snapshot in JSON form.
type fileClusterStateStore struct {
	path string
}

// Load reads the latest persisted chosen-log snapshot from disk.
func (s *fileClusterStateStore) Load() (persistedClusterState, bool, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return persistedClusterState{}, false, nil
		}
		return persistedClusterState{}, false, err
	}

	var state persistedClusterState
	if err := json.Unmarshal(data, &state); err != nil {
		return persistedClusterState{}, false, err
	}
	return state, true, nil
}

// Save writes the current chosen-log snapshot to disk.
func (s *fileClusterStateStore) Save(state persistedClusterState) error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.path, data, 0o644)
}

// Transport abstracts message delivery between Multi-Paxos roles.
//
// The default implementation forwards requests inside the current process, but
// the leader only depends on this interface instead of calling acceptors and
// cluster state holders directly.
type Transport interface {
	SendPrepare(target *Acceptor, id paxos.ProposalID) bool
	SendAccept(target *Acceptor, slot int, id paxos.ProposalID, value any) bool
	SendHeartbeat(target *Acceptor, id paxos.ProposalID, leaseDuration time.Duration) bool
	QueryAccepted(target *Acceptor, slot int) (paxos.ProposalID, any, bool)
	Learn(target *Cluster, slot int, proposal paxos.ProposalID, command any)
	GetEntry(target *Cluster, slot int) (Entry, bool)
}

// InProcessTransport delivers Multi-Paxos messages inside the current process.
type InProcessTransport struct{}

// SendPrepare forwards a leader prepare request to the target acceptor.
func (InProcessTransport) SendPrepare(target *Acceptor, id paxos.ProposalID) bool {
	return target.Prepare(id)
}

// SendAccept forwards a slot accept request to the target acceptor.
func (InProcessTransport) SendAccept(target *Acceptor, slot int, id paxos.ProposalID, value any) bool {
	return target.Accept(slot, id, value)
}

// SendHeartbeat forwards a leader heartbeat request to the target acceptor.
func (InProcessTransport) SendHeartbeat(target *Acceptor, id paxos.ProposalID, leaseDuration time.Duration) bool {
	return target.Heartbeat(id, leaseDuration)
}

// QueryAccepted asks the target acceptor for its currently accepted slot value.
func (InProcessTransport) QueryAccepted(target *Acceptor, slot int) (paxos.ProposalID, any, bool) {
	return target.Accepted(slot)
}

// Learn forwards a chosen log entry notification to the cluster log holder.
func (InProcessTransport) Learn(target *Cluster, slot int, proposal paxos.ProposalID, command any) {
	target.learn(slot, proposal, command)
}

// GetEntry retrieves one learned log entry from the cluster log holder.
func (InProcessTransport) GetEntry(target *Cluster, slot int) (Entry, bool) {
	return target.getEntry(slot)
}

// RetryConfig controls leader timeout and retry behavior.
type RetryConfig struct {
	Timeout           time.Duration
	MaxRetries        int
	InitialBackoff    time.Duration
	BackoffMultiplier float64
}

// LeaseConfig controls leader lease renewal and heartbeat scheduling.
type LeaseConfig struct {
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
}

// Cluster is a small in-memory harness for coordinating Multi-Paxos acceptors.
//
// It provides quorum calculation and stores the chosen log entries learned for
// each slot.
type Cluster struct {
	Acceptors []*Acceptor

	startOnce sync.Once
	inbox     chan any
	store     clusterStateStore
}

// NewCluster creates a cluster containing one acceptor per supplied ID.
func NewCluster(ids ...string) *Cluster {
	acceptors := make([]*Acceptor, 0, len(ids))
	for _, id := range ids {
		acceptors = append(acceptors, NewAcceptor(id))
	}
	return &Cluster{Acceptors: acceptors}
}

// NewPersistentCluster creates a cluster whose chosen log is backed by a file.
func NewPersistentCluster(path string, acceptors ...*Acceptor) *Cluster {
	return &Cluster{
		Acceptors: acceptors,
		store:     &fileClusterStateStore{path: path},
	}
}

// AddReplica registers a replica that should receive learned log entries.
func (c *Cluster) AddReplica(replica *Replica) {
	c.ensureLoop()
	done := make(chan struct{}, 1)
	c.inbox <- addReplicaRequest{replica: replica, done: done}
	<-done
}

// quorum returns the minimum number of acceptors required for a majority.
func (c *Cluster) quorum() int {
	return len(c.Acceptors)/2 + 1
}

// learn records a chosen entry for the slot if the cluster has not already
// stored one.
func (c *Cluster) learn(slot int, proposal paxos.ProposalID, command any) {
	c.ensureLoop()
	done := make(chan struct{}, 1)
	c.inbox <- learnRequest{slot: slot, proposal: proposal, command: command, done: done}
	<-done
}

// Log returns a slot-ordered snapshot of the chosen log entries.
func (c *Cluster) Log() []Entry {
	c.ensureLoop()
	resp := make(chan []Entry, 1)
	c.inbox <- logRequest{resp: resp}
	return <-resp
}

// getEntry returns one chosen entry for the requested slot, if present.
func (c *Cluster) getEntry(slot int) (Entry, bool) {
	c.ensureLoop()
	resp := make(chan getEntryResponse, 1)
	c.inbox <- getEntryRequest{slot: slot, resp: resp}
	result := <-resp
	return result.entry, result.ok
}

// ensureLoop lazily starts the cluster goroutine on first use.
func (c *Cluster) ensureLoop() {
	c.startOnce.Do(func() {
		c.inbox = make(chan any)
		go c.loop()
	})
}

// loop serializes chosen-log updates and replica registrations.
func (c *Cluster) loop() {
	state := c.loadState()
	for msg := range c.inbox {
		switch req := msg.(type) {
		case learnRequest:
			if _, exists := state.log[req.slot]; !exists {
				entry := Entry{Slot: req.slot, Proposal: req.proposal, Command: req.command}
				state.log[req.slot] = entry
				c.saveState(state)
				for _, replica := range state.replicas {
					replica.Learn(entry)
				}
			}
			req.done <- struct{}{}
		case addReplicaRequest:
			state.replicas = append(state.replicas, req.replica)
			entries := state.snapshot()
			for _, entry := range entries {
				req.replica.Learn(entry)
			}
			req.done <- struct{}{}
		case logRequest:
			req.resp <- state.snapshot()
		case getEntryRequest:
			entry, ok := state.log[req.slot]
			req.resp <- getEntryResponse{entry: entry, ok: ok}
		}
	}
}

// loadState restores the chosen log when persistence is configured.
func (c *Cluster) loadState() clusterState {
	if c.store == nil {
		return clusterState{log: make(map[int]Entry)}
	}
	persisted, ok, err := c.store.Load()
	if err != nil {
		panic(fmt.Sprintf("multipaxos cluster failed to load persisted state: %v", err))
	}
	if !ok || persisted.Log == nil {
		return clusterState{log: make(map[int]Entry)}
	}
	return clusterState{log: persisted.Log}
}

// saveState persists the chosen log when persistence is configured.
func (c *Cluster) saveState(state clusterState) {
	if c.store == nil {
		return
	}
	logCopy := make(map[int]Entry, len(state.log))
	for slot, entry := range state.log {
		logCopy[slot] = entry
	}
	if err := c.store.Save(persistedClusterState{Log: logCopy}); err != nil {
		panic(fmt.Sprintf("multipaxos cluster failed to persist state: %v", err))
	}
}

// snapshot returns the current chosen log ordered by slot number.
func (s *clusterState) snapshot() []Entry {
	entries := make([]Entry, 0, len(s.log))
	for _, entry := range s.log {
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
	mu             sync.Mutex
	NodeID         string
	NextNumber     int
	ActiveProposal paxos.ProposalID
	Prepared       bool
	Retry          RetryConfig
	Lease          LeaseConfig
	leaseExpiresAt time.Time
	heartbeatStop  chan struct{}
}

// NewLeader creates a leader with proposal numbering starting at 1.
func NewLeader(nodeID string) *Leader {
	return &Leader{
		NodeID:     nodeID,
		NextNumber: 1,
		Retry: RetryConfig{
			Timeout:           200 * time.Millisecond,
			MaxRetries:        2,
			InitialBackoff:    10 * time.Millisecond,
			BackoffMultiplier: 2,
		},
		Lease: LeaseConfig{
			LeaseDuration:     150 * time.Millisecond,
			HeartbeatInterval: 50 * time.Millisecond,
		},
	}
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
	return l.PrepareWithTransport(cluster, InProcessTransport{})
}

// PrepareWithTransport runs the initial phase-1 round through the supplied transport.
func (l *Leader) PrepareWithTransport(cluster *Cluster, transport Transport) bool {
	attempts := l.Retry.MaxRetries + 1
	if attempts < 1 {
		attempts = 1
	}
	for attempt := 0; attempt < attempts; attempt++ {
		if l.prepareOnce(cluster, transport) {
			return true
		}
		if attempt < attempts-1 {
			time.Sleep(l.backoffForAttempt(attempt))
		}
	}
	return false
}

// HeartbeatWithTransport renews the leader lease across a quorum of acceptors.
func (l *Leader) HeartbeatWithTransport(cluster *Cluster, transport Transport) bool {
	id, leaseDuration, prepared := l.leaseState()
	if !prepared {
		return false
	}

	respCh := make(chan bool, len(cluster.Acceptors))
	for _, acceptor := range cluster.Acceptors {
		go func(acceptor *Acceptor) {
			respCh <- transport.SendHeartbeat(acceptor, id, leaseDuration)
		}(acceptor)
	}

	ok := countBoolResponses(respCh, len(cluster.Acceptors), cluster.quorum(), l.Retry.Timeout)
	if ok < cluster.quorum() {
		l.clearLease()
		return false
	}
	l.extendLease(leaseDuration)
	return true
}

// StartHeartbeats starts a background heartbeat loop for the active leader lease.
func (l *Leader) StartHeartbeats(cluster *Cluster, transport Transport) {
	l.mu.Lock()
	if l.heartbeatStop != nil {
		l.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	l.heartbeatStop = stop
	interval := l.Lease.HeartbeatInterval
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	l.mu.Unlock()

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				l.HeartbeatWithTransport(cluster, transport)
			case <-stop:
				return
			}
		}
	}()
}

// StopHeartbeats stops the background heartbeat loop.
func (l *Leader) StopHeartbeats() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.heartbeatStop == nil {
		return
	}
	close(l.heartbeatStop)
	l.heartbeatStop = nil
}

// IsLeaseActive reports whether the local leader lease is still considered valid.
func (l *Leader) IsLeaseActive() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.Prepared && time.Now().Before(l.leaseExpiresAt)
}

// Propose proposes a command for a single log slot.
//
// If the leader is not yet prepared, it first performs phase 1. Before sending
// phase-2 requests, it checks whether the slot already has an accepted value
// and, if so, carries that value forward to preserve Paxos safety.
func (l *Leader) Propose(cluster *Cluster, slot int, command any) (Entry, bool) {
	return l.ProposeWithTransport(cluster, InProcessTransport{}, slot, command)
}

// FillGap proposes a reserved no-op command for a missing log slot.
//
// If the slot already has an accepted or chosen value, normal Paxos safety
// rules still apply and that value is preserved instead of being overwritten by
// the no-op.
func (l *Leader) FillGap(cluster *Cluster, slot int) (Entry, bool) {
	return l.FillGapWithTransport(cluster, InProcessTransport{}, slot)
}

// ProposeWithTransport proposes a command for one slot through the supplied transport.
func (l *Leader) ProposeWithTransport(cluster *Cluster, transport Transport, slot int, command any) (Entry, bool) {
	attempts := l.Retry.MaxRetries + 1
	if attempts < 1 {
		attempts = 1
	}

	for attempt := 0; attempt < attempts; attempt++ {
		entry, ok := l.proposeOnce(cluster, transport, slot, command)
		if ok {
			return entry, true
		}
		l.Prepared = false
		if attempt < attempts-1 {
			time.Sleep(l.backoffForAttempt(attempt))
		}
	}
	return Entry{}, false
}

// FillGapWithTransport proposes a reserved no-op command for a missing slot
// through the supplied transport.
func (l *Leader) FillGapWithTransport(cluster *Cluster, transport Transport, slot int) (Entry, bool) {
	return l.ProposeWithTransport(cluster, transport, slot, NoOpCommand)
}

// prepareOnce performs one leader-level phase-1 round without retries.
func (l *Leader) prepareOnce(cluster *Cluster, transport Transport) bool {
	id := l.nextProposal()
	respCh := make(chan bool, len(cluster.Acceptors))
	for _, acceptor := range cluster.Acceptors {
		go func(acceptor *Acceptor) {
			respCh <- transport.SendPrepare(acceptor, id)
		}(acceptor)
	}

	ok := countBoolResponses(respCh, len(cluster.Acceptors), cluster.quorum(), l.Retry.Timeout)
	if ok < cluster.quorum() {
		return false
	}
	l.setActiveProposal(id)
	l.extendLease(l.Lease.LeaseDuration)
	return true
}

// proposeOnce performs one slot proposal attempt without retries.
func (l *Leader) proposeOnce(cluster *Cluster, transport Transport, slot int, command any) (Entry, bool) {
	if !l.IsLeaseActive() {
		l.clearLease()
	}
	if !l.isPrepared() {
		if !l.prepareOnce(cluster, transport) {
			return Entry{}, false
		}
	}

	acceptedCh := make(chan acceptedStateResult, len(cluster.Acceptors))
	for _, acceptor := range cluster.Acceptors {
		go func(acceptor *Acceptor) {
			proposal, acceptedValue, ok := transport.QueryAccepted(acceptor, slot)
			acceptedCh <- acceptedStateResult{proposal: proposal, value: acceptedValue, ok: ok}
		}(acceptor)
	}

	results := collectAccepted(acceptedCh, len(cluster.Acceptors), l.Retry.Timeout)
	responses := 0
	value := command
	var maxAccepted paxos.ProposalID
	var hasAccepted bool
	for _, accepted := range results {
		responses++
		if accepted.ok && (!hasAccepted || accepted.proposal.Greater(maxAccepted)) {
			maxAccepted = accepted.proposal
			value = accepted.value
			hasAccepted = true
		}
	}
	if responses < cluster.quorum() {
		return Entry{}, false
	}

	respCh := make(chan bool, len(cluster.Acceptors))
	activeProposal := l.currentProposal()
	for _, acceptor := range cluster.Acceptors {
		go func(acceptor *Acceptor) {
			respCh <- transport.SendAccept(acceptor, slot, activeProposal, value)
		}(acceptor)
	}

	acceptedCount := countBoolResponses(respCh, len(cluster.Acceptors), cluster.quorum(), l.Retry.Timeout)
	if acceptedCount < cluster.quorum() {
		return Entry{}, false
	}

	done := make(chan struct{}, 1)
	go func() {
		transport.Learn(cluster, slot, activeProposal, value)
		done <- struct{}{}
	}()
	if !waitForDone(done, l.Retry.Timeout) {
		return Entry{}, false
	}

	entryCh := make(chan getEntryResponse, 1)
	go func() {
		entry, ok := transport.GetEntry(cluster, slot)
		entryCh <- getEntryResponse{entry: entry, ok: ok}
	}()
	entryResults := collectEntryResponses(entryCh, 1, l.Retry.Timeout)
	if len(entryResults) == 0 {
		return Entry{}, false
	}
	return entryResults[0].entry, entryResults[0].ok
}

// setActiveProposal records the proposal that won the latest prepare round.
func (l *Leader) setActiveProposal(id paxos.ProposalID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ActiveProposal = id
	l.Prepared = true
}

// currentProposal returns the leader's currently active proposal.
func (l *Leader) currentProposal() paxos.ProposalID {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ActiveProposal
}

// extendLease pushes the local lease expiry forward after prepare or heartbeat.
func (l *Leader) extendLease(duration time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.leaseExpiresAt = time.Now().Add(duration)
	l.Prepared = true
}

// clearLease invalidates the local prepared/lease state.
func (l *Leader) clearLease() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Prepared = false
}

// isPrepared reports whether the leader currently considers itself active.
func (l *Leader) isPrepared() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.Prepared
}

// leaseState returns the current proposal plus the configured lease duration.
func (l *Leader) leaseState() (paxos.ProposalID, time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ActiveProposal, l.Lease.LeaseDuration, l.Prepared
}

// backoffForAttempt computes the delay before the next retry attempt.
func (l *Leader) backoffForAttempt(attempt int) time.Duration {
	backoff := l.Retry.InitialBackoff
	if backoff <= 0 {
		return 0
	}
	multiplier := l.Retry.BackoffMultiplier
	if multiplier <= 1 {
		multiplier = 1
	}
	for i := 0; i < attempt; i++ {
		backoff = time.Duration(float64(backoff) * multiplier)
	}
	return backoff
}

// countBoolResponses counts successful boolean replies up to quorum or timeout.
func countBoolResponses(ch <-chan bool, total int, quorum int, timeout time.Duration) int {
	accepted := 0
	if timeout <= 0 {
		for i := 0; i < total; i++ {
			if <-ch {
				accepted++
			}
		}
		return accepted
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for i := 0; i < total; i++ {
		if accepted >= quorum {
			return accepted
		}
		select {
		case ok := <-ch:
			if ok {
				accepted++
			}
		case <-timer.C:
			return accepted
		}
	}
	return accepted
}

// collectAccepted gathers accepted-state responses until all arrive or timeout.
func collectAccepted(ch <-chan acceptedStateResult, total int, timeout time.Duration) []acceptedStateResult {
	results := make([]acceptedStateResult, 0, total)
	if timeout <= 0 {
		for i := 0; i < total; i++ {
			results = append(results, <-ch)
		}
		return results
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for i := 0; i < total; i++ {
		select {
		case result := <-ch:
			results = append(results, result)
		case <-timer.C:
			return results
		}
	}
	return results
}

// collectEntryResponses gathers chosen-entry lookup results until timeout.
func collectEntryResponses(ch <-chan getEntryResponse, total int, timeout time.Duration) []getEntryResponse {
	results := make([]getEntryResponse, 0, total)
	if timeout <= 0 {
		for i := 0; i < total; i++ {
			results = append(results, <-ch)
		}
		return results
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for i := 0; i < total; i++ {
		select {
		case result := <-ch:
			results = append(results, result)
		case <-timer.C:
			return results
		}
	}
	return results
}

// waitForDone waits for one asynchronous action to finish with timeout protection.
func waitForDone(done <-chan struct{}, timeout time.Duration) bool {
	if timeout <= 0 {
		<-done
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// replicaLearnRequest is the internal actor message for one learned entry.
type replicaLearnRequest struct {
	entry Entry
	done  chan struct{}
}

// replicaSnapshot is a point-in-time view of replica progress.
type replicaSnapshot struct {
	CommitIndex int
	Applied     []AppliedCommand
}

// replicaSnapshotRequest asks the replica actor for its current snapshot.
type replicaSnapshotRequest struct {
	resp chan replicaSnapshot
}

// replicaState is the mutable state owned by one replica actor.
type replicaState struct {
	learned     map[int]Entry
	commitIndex int
}

// persistedReplicaState is the on-disk JSON form of replicaState.
type persistedReplicaState struct {
	Learned     map[int]Entry    `json:"learned"`
	CommitIndex int              `json:"commit_index"`
	Applied     []AppliedCommand `json:"applied"`
}

// replicaStateStore abstracts loading and saving replica snapshots.
type replicaStateStore interface {
	Load() (persistedReplicaState, bool, error)
	Save(persistedReplicaState) error
}

// fileReplicaStateStore persists one replica snapshot in one JSON file.
type fileReplicaStateStore struct {
	path string
}

// Load reads the latest persisted replica snapshot from disk.
func (s *fileReplicaStateStore) Load() (persistedReplicaState, bool, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return persistedReplicaState{}, false, nil
		}
		return persistedReplicaState{}, false, err
	}

	var state persistedReplicaState
	if err := json.Unmarshal(data, &state); err != nil {
		return persistedReplicaState{}, false, err
	}
	return state, true, nil
}

// Save writes the current replica snapshot to disk.
func (s *fileReplicaStateStore) Save(state persistedReplicaState) error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.path, data, 0o644)
}

// Replica receives learned log entries and applies them to a state machine in slot order.
type Replica struct {
	ID string

	stateMachine StateMachine

	startOnce sync.Once
	inbox     chan any
	store     replicaStateStore
}

// NewReplica creates a replica bound to the supplied state machine.
func NewReplica(id string, stateMachine StateMachine) *Replica {
	return &Replica{ID: id, stateMachine: stateMachine}
}

// NewPersistentReplica creates a replica backed by a file on disk.
//
// Learned entries, commit index, and applied command history are restored on restart.
func NewPersistentReplica(id string, path string, stateMachine StateMachine) *Replica {
	return &Replica{
		ID:           id,
		stateMachine: stateMachine,
		store:        &fileReplicaStateStore{path: path},
	}
}

// Learn delivers one learned entry to the replica.
func (r *Replica) Learn(entry Entry) {
	r.ensureLoop()
	done := make(chan struct{}, 1)
	r.inbox <- replicaLearnRequest{entry: entry, done: done}
	<-done
}

// Snapshot returns the replica's commit index and applied command history.
func (r *Replica) Snapshot() (int, []AppliedCommand) {
	r.ensureLoop()
	resp := make(chan replicaSnapshot, 1)
	r.inbox <- replicaSnapshotRequest{resp: resp}
	snapshot := <-resp
	return snapshot.CommitIndex, snapshot.Applied
}

// ensureLoop lazily starts the replica goroutine on first use.
func (r *Replica) ensureLoop() {
	r.startOnce.Do(func() {
		r.inbox = make(chan any)
		go r.loop()
	})
}

// loop serializes learned-entry delivery and snapshot reads.
func (r *Replica) loop() {
	state := r.loadState()
	for msg := range r.inbox {
		switch req := msg.(type) {
		case replicaLearnRequest:
			if _, exists := state.learned[req.entry.Slot]; !exists {
				state.learned[req.entry.Slot] = req.entry
				state.applyReady(r.stateMachine)
				r.saveState(state)
			}
			req.done <- struct{}{}
		case replicaSnapshotRequest:
			req.resp <- replicaSnapshot{
				CommitIndex: state.commitIndex,
				Applied:     snapshotApplied(r.stateMachine),
			}
		}
	}
}

// loadState restores learned entries and apply progress when persistence is configured.
func (r *Replica) loadState() replicaState {
	if r.store == nil {
		return replicaState{
			learned:     make(map[int]Entry),
			commitIndex: 0,
		}
	}
	persisted, ok, err := r.store.Load()
	if err != nil {
		panic(fmt.Sprintf("replica %s failed to load persisted state: %v", r.ID, err))
	}
	if !ok {
		return replicaState{
			learned:     make(map[int]Entry),
			commitIndex: 0,
		}
	}
	restoreApplied(r.stateMachine, persisted.Applied)
	if persisted.Learned == nil {
		persisted.Learned = make(map[int]Entry)
	}
	return replicaState{
		learned:     persisted.Learned,
		commitIndex: persisted.CommitIndex,
	}
}

// saveState persists learned entries and apply progress when configured.
func (r *Replica) saveState(state replicaState) {
	if r.store == nil {
		return
	}
	learned := make(map[int]Entry, len(state.learned))
	for slot, entry := range state.learned {
		learned[slot] = entry
	}
	persisted := persistedReplicaState{
		Learned:     learned,
		CommitIndex: state.commitIndex,
		Applied:     snapshotApplied(r.stateMachine),
	}
	if err := r.store.Save(persisted); err != nil {
		panic(fmt.Sprintf("replica %s failed to persist state: %v", r.ID, err))
	}
}

// applyReady advances the state machine while the next contiguous slot exists.
func (s *replicaState) applyReady(stateMachine StateMachine) {
	for {
		nextSlot := s.commitIndex + 1
		entry, ok := s.learned[nextSlot]
		if !ok {
			return
		}
		if err := stateMachine.Apply(entry.Slot, entry.Command); err != nil {
			panic(fmt.Sprintf("replica state machine apply failed at slot %d: %v", entry.Slot, err))
		}
		s.commitIndex = nextSlot
	}
}

// snapshotApplied extracts applied command history from state machines that expose it.
func snapshotApplied(stateMachine StateMachine) []AppliedCommand {
	switch sm := stateMachine.(type) {
	case interface{ Applied() []AppliedCommand }:
		return sm.Applied()
	default:
		return nil
	}
}

// restoreApplied pushes persisted apply history back into state machines that support it.
func restoreApplied(stateMachine StateMachine, applied []AppliedCommand) {
	switch sm := stateMachine.(type) {
	case interface{ Restore([]AppliedCommand) }:
		sm.Restore(applied)
	}
}

// String returns a compact description of the leader state.
func (l *Leader) String() string {
	if !l.Prepared {
		return fmt.Sprintf("leader(%s, inactive)", l.NodeID)
	}
	return fmt.Sprintf("leader(%s, proposal=%s)", l.NodeID, l.ActiveProposal.String())
}
