package paxos

import (
	"sync"
	"time"
)

// FaultInjectingTransport is an in-process Paxos transport with injectable
// faults such as message drops, delays, and disconnected acceptors.
type FaultInjectingTransport struct {
	base InProcessTransport

	mu sync.RWMutex

	// These maps model per-acceptor connectivity and per-message drop rules.
	disconnectedAcceptors map[string]bool
	dropPrepare           map[string]bool
	dropAccept            map[string]bool
	dropLearn             bool

	// These delays simulate fixed latency for each message class.
	prepareDelay time.Duration
	acceptDelay  time.Duration
	learnDelay   time.Duration
}

// NewFaultInjectingTransport creates a transport with no active faults.
func NewFaultInjectingTransport() *FaultInjectingTransport {
	return &FaultInjectingTransport{
		disconnectedAcceptors: make(map[string]bool),
		dropPrepare:           make(map[string]bool),
		dropAccept:            make(map[string]bool),
	}
}

// DisconnectAcceptor marks an acceptor as unreachable for all message types.
func (t *FaultInjectingTransport) DisconnectAcceptor(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.disconnectedAcceptors[id] = true
}

// ConnectAcceptor removes the unreachable mark from an acceptor.
func (t *FaultInjectingTransport) ConnectAcceptor(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.disconnectedAcceptors, id)
}

// DropPrepareTo causes future prepare messages to the target acceptor to be dropped.
func (t *FaultInjectingTransport) DropPrepareTo(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropPrepare[id] = true
}

// RestorePrepareTo stops dropping prepare messages to the target acceptor.
func (t *FaultInjectingTransport) RestorePrepareTo(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.dropPrepare, id)
}

// DropAcceptTo causes future accept messages to the target acceptor to be dropped.
func (t *FaultInjectingTransport) DropAcceptTo(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropAccept[id] = true
}

// RestoreAcceptTo stops dropping accept messages to the target acceptor.
func (t *FaultInjectingTransport) RestoreAcceptTo(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.dropAccept, id)
}

// DropLearnerUpdates toggles dropping learn notifications to the learner.
func (t *FaultInjectingTransport) DropLearnerUpdates(drop bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropLearn = drop
}

// SetPrepareDelay sets the artificial delay applied to prepare messages.
func (t *FaultInjectingTransport) SetPrepareDelay(delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.prepareDelay = delay
}

// SetAcceptDelay sets the artificial delay applied to accept messages.
func (t *FaultInjectingTransport) SetAcceptDelay(delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.acceptDelay = delay
}

// SetLearnDelay sets the artificial delay applied to learner notifications.
func (t *FaultInjectingTransport) SetLearnDelay(delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.learnDelay = delay
}

// Reset removes all configured faults and delays.
func (t *FaultInjectingTransport) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.disconnectedAcceptors = make(map[string]bool)
	t.dropPrepare = make(map[string]bool)
	t.dropAccept = make(map[string]bool)
	t.dropLearn = false
	t.prepareDelay = 0
	t.acceptDelay = 0
	t.learnDelay = 0
}

// SendPrepare forwards a phase-1 request unless the configured faults intercept it.
func (t *FaultInjectingTransport) SendPrepare(target *Acceptor, id ProposalID) Promise {
	t.mu.RLock()
	disconnected := t.disconnectedAcceptors[target.ID]
	dropped := t.dropPrepare[target.ID]
	delay := t.prepareDelay
	t.mu.RUnlock()

	if disconnected || dropped {
		return Promise{}
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	return t.base.SendPrepare(target, id)
}

// SendAccept forwards a phase-2 request unless the configured faults intercept it.
func (t *FaultInjectingTransport) SendAccept(target *Acceptor, id ProposalID, value any) bool {
	t.mu.RLock()
	disconnected := t.disconnectedAcceptors[target.ID]
	dropped := t.dropAccept[target.ID]
	delay := t.acceptDelay
	t.mu.RUnlock()

	if disconnected || dropped {
		return false
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	return t.base.SendAccept(target, id, value)
}

// SendLearn forwards the chosen value notification unless learner updates are dropped.
func (t *FaultInjectingTransport) SendLearn(target *Learner, id ProposalID, value any) {
	t.mu.RLock()
	dropped := t.dropLearn
	delay := t.learnDelay
	t.mu.RUnlock()

	if dropped {
		return
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	t.base.SendLearn(target, id, value)
}
