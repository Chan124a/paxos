package paxos

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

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

// acceptorState is the mutable state owned by one acceptor actor.
type acceptorState struct {
	promised   ProposalID
	hasPromise bool

	accepted    acceptedValue
	hasAccepted bool
}

// persistedAcceptorState is the on-disk JSON form of acceptorState.
type persistedAcceptorState struct {
	Promised    ProposalID    `json:"promised"`
	HasPromise  bool          `json:"has_promise"`
	Accepted    acceptedValue `json:"accepted"`
	HasAccepted bool          `json:"has_accepted"`
}

// prepareRequest is the internal actor message for phase 1.
type prepareRequest struct {
	id   ProposalID
	resp chan Promise
}

// acceptRequest is the internal actor message for phase 2.
type acceptRequest struct {
	id    ProposalID
	value any
	resp  chan bool
}

// acceptorStateStore abstracts loading and saving acceptor snapshots.
type acceptorStateStore interface {
	Load() (acceptorState, bool, error)
	Save(acceptorState) error
}

// fileAcceptorStateStore persists one acceptor snapshot in one JSON file.
type fileAcceptorStateStore struct {
	path string
}

// Load reads the latest persisted acceptor state from disk.
func (s *fileAcceptorStateStore) Load() (acceptorState, bool, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return acceptorState{}, false, nil
		}
		return acceptorState{}, false, err
	}

	var persisted persistedAcceptorState
	if err := json.Unmarshal(data, &persisted); err != nil {
		return acceptorState{}, false, err
	}
	return acceptorState{
		promised:    persisted.Promised,
		hasPromise:  persisted.HasPromise,
		accepted:    persisted.Accepted,
		hasAccepted: persisted.HasAccepted,
	}, true, nil
}

// Save writes the current acceptor state to disk.
func (s *fileAcceptorStateStore) Save(state acceptorState) error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	persisted := persistedAcceptorState{
		Promised:    state.promised,
		HasPromise:  state.hasPromise,
		Accepted:    state.accepted,
		HasAccepted: state.hasAccepted,
	}
	data, err := json.MarshalIndent(persisted, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.path, data, 0o644)
}

// Acceptor stores the acceptor state for a single Paxos instance.
//
// It tracks the highest proposal it has promised not to go below and, if any,
// the value it has already accepted.
type Acceptor struct {
	ID string

	startOnce sync.Once
	inbox     chan any
	store     acceptorStateStore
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
	a.ensureLoop()
	resp := make(chan Promise, 1)
	a.inbox <- prepareRequest{id: id, resp: resp}
	return <-resp
}

// Accept handles a phase-2 accept request for the given proposal and value.
//
// The request succeeds unless the acceptor has already promised a strictly
// higher proposal.
func (a *Acceptor) Accept(id ProposalID, value any) bool {
	a.ensureLoop()
	resp := make(chan bool, 1)
	a.inbox <- acceptRequest{id: id, value: value, resp: resp}
	return <-resp
}

// NewAcceptor creates an in-memory acceptor with no persistent storage.
func NewAcceptor(id string) *Acceptor {
	return &Acceptor{ID: id}
}

// NewPersistentAcceptor creates an acceptor backed by a file on disk.
//
// The acceptor reloads its last promised and accepted state when started again.
func NewPersistentAcceptor(id string, path string) *Acceptor {
	return &Acceptor{
		ID:    id,
		store: &fileAcceptorStateStore{path: path},
	}
}

// ensureLoop lazily starts the acceptor goroutine on first use.
func (a *Acceptor) ensureLoop() {
	a.startOnce.Do(func() {
		a.inbox = make(chan any)
		go a.loop()
	})
}

// loop serializes all reads and writes to acceptorState.
func (a *Acceptor) loop() {
	state := a.loadState()
	for msg := range a.inbox {
		switch req := msg.(type) {
		case prepareRequest:
			resp, changed := state.handlePrepare(req.id)
			if changed {
				a.saveState(state)
			}
			req.resp <- resp
		case acceptRequest:
			ok, changed := state.handleAccept(req.id, req.value)
			if changed {
				a.saveState(state)
			}
			req.resp <- ok
		}
	}
}

// loadState restores persisted state when storage is configured.
func (a *Acceptor) loadState() acceptorState {
	if a.store == nil {
		return acceptorState{}
	}
	state, ok, err := a.store.Load()
	if err != nil {
		panic(fmt.Sprintf("paxos acceptor %s failed to load persisted state: %v", a.ID, err))
	}
	if !ok {
		return acceptorState{}
	}
	return state
}

// saveState persists the current state when storage is configured.
func (a *Acceptor) saveState(state acceptorState) {
	if a.store == nil {
		return
	}
	if err := a.store.Save(state); err != nil {
		panic(fmt.Sprintf("paxos acceptor %s failed to persist state: %v", a.ID, err))
	}
}

// handlePrepare applies the phase-1 promise rules to one request.
func (s *acceptorState) handlePrepare(id ProposalID) (Promise, bool) {
	if s.hasPromise && s.promised.Greater(id) {
		return Promise{OK: false, Promised: s.promised}, false
	}

	s.promised = id
	s.hasPromise = true

	resp := Promise{OK: true, Promised: s.promised}
	if s.hasAccepted {
		resp.AcceptedProposal = s.accepted.Proposal
		resp.AcceptedValue = s.accepted.Value
		resp.HasAccepted = true
	}
	return resp, true
}

// handleAccept applies the phase-2 acceptance rules to one request.
func (s *acceptorState) handleAccept(id ProposalID, value any) (bool, bool) {
	if s.hasPromise && s.promised.Greater(id) {
		return false, false
	}

	s.promised = id
	s.hasPromise = true
	s.accepted = acceptedValue{Proposal: id, Value: value}
	s.hasAccepted = true
	return true, true
}

// learnerState is the mutable state owned by the learner actor.
type learnerState struct {
	chosenValue    any
	chosenProposal ProposalID
	chosen         bool
}

// learnRequest is the internal actor message for publishing a chosen value.
type learnRequest struct {
	id    ProposalID
	value any
	done  chan struct{}
}

// learnerSnapshot is a point-in-time view of learnerState.
type learnerSnapshot struct {
	ChosenValue    any
	ChosenProposal ProposalID
	Chosen         bool
}

// learnerSnapshotRequest asks the learner actor for its current snapshot.
type learnerSnapshotRequest struct {
	resp chan learnerSnapshot
}

// Transport abstracts message delivery between Paxos roles.
//
// The default implementation in this package is in-process and forwards
// requests to actor-backed nodes over channels, but callers can replace it with
// a custom transport later.
type Transport interface {
	SendPrepare(target *Acceptor, id ProposalID) Promise
	SendAccept(target *Acceptor, id ProposalID, value any) bool
	SendLearn(target *Learner, id ProposalID, value any)
}

// InProcessTransport delivers Paxos messages inside the current process.
type InProcessTransport struct{}

// SendPrepare forwards a phase-1 request to the target acceptor.
func (InProcessTransport) SendPrepare(target *Acceptor, id ProposalID) Promise {
	return target.Prepare(id)
}

// SendAccept forwards a phase-2 request to the target acceptor.
func (InProcessTransport) SendAccept(target *Acceptor, id ProposalID, value any) bool {
	return target.Accept(id, value)
}

// SendLearn forwards the chosen value notification to the learner.
func (InProcessTransport) SendLearn(target *Learner, id ProposalID, value any) {
	target.Learn(id, value)
}

// RetryConfig controls proposer timeout and retry behavior.
type RetryConfig struct {
	Timeout           time.Duration
	MaxRetries        int
	InitialBackoff    time.Duration
	BackoffMultiplier float64
}

// Learner stores the chosen result once a quorum has accepted a value.
//
// This implementation keeps only the first chosen value for the instance.
type Learner struct {
	startOnce sync.Once
	inbox     chan any
}

// Learn records the chosen proposal and value.
//
// Once a value is marked chosen, later calls are ignored.
func (l *Learner) Learn(id ProposalID, value any) {
	l.ensureLoop()
	done := make(chan struct{}, 1)
	l.inbox <- learnRequest{id: id, value: value, done: done}
	<-done
}

// Snapshot returns the learner's current chosen state.
func (l *Learner) Snapshot() (ProposalID, any, bool) {
	l.ensureLoop()
	resp := make(chan learnerSnapshot, 1)
	l.inbox <- learnerSnapshotRequest{resp: resp}
	snapshot := <-resp
	return snapshot.ChosenProposal, snapshot.ChosenValue, snapshot.Chosen
}

// ensureLoop lazily starts the learner goroutine on first use.
func (l *Learner) ensureLoop() {
	l.startOnce.Do(func() {
		l.inbox = make(chan any)
		go l.loop()
	})
}

// loop serializes all learner updates and snapshot reads.
func (l *Learner) loop() {
	state := learnerState{}
	for msg := range l.inbox {
		switch req := msg.(type) {
		case learnRequest:
			if !state.chosen {
				state.chosenProposal = req.id
				state.chosenValue = req.value
				state.chosen = true
			}
			req.done <- struct{}{}
		case learnerSnapshotRequest:
			req.resp <- learnerSnapshot{
				ChosenProposal: state.chosenProposal,
				ChosenValue:    state.chosenValue,
				Chosen:         state.chosen,
			}
		}
	}
}

// Proposer drives a single-value Paxos round.
//
// It generates monotonically increasing proposal numbers scoped by NodeID.
type Proposer struct {
	NodeID     string
	NextNumber int
	Retry      RetryConfig
}

// NewProposer creates a proposer with proposal numbering starting at 1.
func NewProposer(nodeID string) *Proposer {
	return &Proposer{
		NodeID:     nodeID,
		NextNumber: 1,
		Retry: RetryConfig{
			Timeout:           200 * time.Millisecond,
			MaxRetries:        2,
			InitialBackoff:    10 * time.Millisecond,
			BackoffMultiplier: 2,
		},
	}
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
	return p.RunWithTransport(acceptors, learner, InProcessTransport{}, proposed)
}

// RunWithTransport executes a full Paxos round using the supplied transport.
func (p *Proposer) RunWithTransport(acceptors []*Acceptor, learner *Learner, transport Transport, proposed any) (ProposalID, any, bool) {
	attempts := p.Retry.MaxRetries + 1
	if attempts < 1 {
		attempts = 1
	}

	var lastID ProposalID
	for attempt := 0; attempt < attempts; attempt++ {
		id, value, ok := p.runOnceWithTransport(acceptors, learner, transport, proposed)
		lastID = id
		if ok {
			return id, value, true
		}
		if attempt < attempts-1 {
			time.Sleep(p.backoffForAttempt(attempt))
		}
	}

	return lastID, nil, false
}

// runOnceWithTransport performs one complete Paxos attempt without retries.
func (p *Proposer) runOnceWithTransport(acceptors []*Acceptor, learner *Learner, transport Transport, proposed any) (ProposalID, any, bool) {
	id := p.nextProposalID()
	quorum := len(acceptors)/2 + 1

	promiseCh := make(chan Promise, len(acceptors))
	for _, acceptor := range acceptors {
		go func(acceptor *Acceptor) {
			promiseCh <- transport.SendPrepare(acceptor, id)
		}(acceptor)
	}

	promises := make([]Promise, 0, len(acceptors))
	for _, promise := range collectPromises(promiseCh, len(acceptors), p.Retry.Timeout) {
		if promise.OK {
			promises = append(promises, promise)
			if len(promises) >= quorum {
				break
			}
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

	acceptCh := make(chan bool, len(acceptors))
	for _, acceptor := range acceptors {
		go func(acceptor *Acceptor) {
			acceptCh <- transport.SendAccept(acceptor, id, value)
		}(acceptor)
	}

	accepted := countAccepted(acceptCh, len(acceptors), quorum, p.Retry.Timeout)
	if accepted < quorum {
		return id, nil, false
	}

	done := make(chan struct{}, 1)
	go func() {
		transport.SendLearn(learner, id, value)
		done <- struct{}{}
	}()
	if !waitForDone(done, p.Retry.Timeout) {
		return id, nil, false
	}
	return id, value, true
}

// backoffForAttempt computes the delay before the next retry attempt.
func (p *Proposer) backoffForAttempt(attempt int) time.Duration {
	backoff := p.Retry.InitialBackoff
	if backoff <= 0 {
		return 0
	}
	multiplier := p.Retry.BackoffMultiplier
	if multiplier <= 1 {
		multiplier = 1
	}
	for i := 0; i < attempt; i++ {
		backoff = time.Duration(float64(backoff) * multiplier)
	}
	return backoff
}

// collectPromises gathers phase-1 replies until all arrive or the timeout fires.
func collectPromises(ch <-chan Promise, total int, timeout time.Duration) []Promise {
	results := make([]Promise, 0, total)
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

// countAccepted counts successful phase-2 replies up to quorum or timeout.
func countAccepted(ch <-chan bool, total int, quorum int, timeout time.Duration) int {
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
