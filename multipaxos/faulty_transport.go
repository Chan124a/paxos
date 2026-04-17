package multipaxos

import (
	"sync"
	"time"

	"consensus/paxos"
)

// FaultInjectingTransport is an in-process Multi-Paxos transport with
// injectable faults such as message drops, delays, and disconnected acceptors.
type FaultInjectingTransport struct {
	base InProcessTransport

	mu sync.RWMutex

	// These maps model per-acceptor connectivity and per-message drop rules.
	disconnectedAcceptors map[string]bool
	dropPrepare           map[string]bool
	dropAccept            map[string]bool
	dropQueryAccepted     map[string]bool
	dropLearn             bool
	dropGetEntry          bool
	dropHeartbeat         map[string]bool

	// These delays simulate fixed latency for each message class.
	prepareDelay       time.Duration
	acceptDelay        time.Duration
	queryAcceptedDelay time.Duration
	learnDelay         time.Duration
	getEntryDelay      time.Duration
	heartbeatDelay     time.Duration
}

// NewFaultInjectingTransport creates a transport with no active faults.
func NewFaultInjectingTransport() *FaultInjectingTransport {
	return &FaultInjectingTransport{
		disconnectedAcceptors: make(map[string]bool),
		dropPrepare:           make(map[string]bool),
		dropAccept:            make(map[string]bool),
		dropQueryAccepted:     make(map[string]bool),
		dropHeartbeat:         make(map[string]bool),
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

// DropAcceptedQueryTo causes future accepted-state queries to the target acceptor to be dropped.
func (t *FaultInjectingTransport) DropAcceptedQueryTo(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropQueryAccepted[id] = true
}

// DropHeartbeatTo causes future heartbeats to the target acceptor to be dropped.
func (t *FaultInjectingTransport) DropHeartbeatTo(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropHeartbeat[id] = true
}

// RestoreHeartbeatTo stops dropping heartbeats to the target acceptor.
func (t *FaultInjectingTransport) RestoreHeartbeatTo(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.dropHeartbeat, id)
}

// RestoreAcceptedQueryTo stops dropping accepted-state queries to the target acceptor.
func (t *FaultInjectingTransport) RestoreAcceptedQueryTo(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.dropQueryAccepted, id)
}

// DropClusterLearns toggles dropping chosen entry notifications to the cluster log.
func (t *FaultInjectingTransport) DropClusterLearns(drop bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropLearn = drop
}

// DropClusterGetEntry toggles dropping get-entry requests to the cluster log.
func (t *FaultInjectingTransport) DropClusterGetEntry(drop bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropGetEntry = drop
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

// SetAcceptedQueryDelay sets the artificial delay applied to accepted-state queries.
func (t *FaultInjectingTransport) SetAcceptedQueryDelay(delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.queryAcceptedDelay = delay
}

// SetLearnDelay sets the artificial delay applied to cluster learn notifications.
func (t *FaultInjectingTransport) SetLearnDelay(delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.learnDelay = delay
}

// SetGetEntryDelay sets the artificial delay applied to cluster get-entry requests.
func (t *FaultInjectingTransport) SetGetEntryDelay(delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.getEntryDelay = delay
}

// SetHeartbeatDelay sets the artificial delay applied to leader heartbeats.
func (t *FaultInjectingTransport) SetHeartbeatDelay(delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.heartbeatDelay = delay
}

// Reset removes all configured faults and delays.
func (t *FaultInjectingTransport) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.disconnectedAcceptors = make(map[string]bool)
	t.dropPrepare = make(map[string]bool)
	t.dropAccept = make(map[string]bool)
	t.dropQueryAccepted = make(map[string]bool)
	t.dropHeartbeat = make(map[string]bool)
	t.dropLearn = false
	t.dropGetEntry = false
	t.prepareDelay = 0
	t.acceptDelay = 0
	t.queryAcceptedDelay = 0
	t.learnDelay = 0
	t.getEntryDelay = 0
	t.heartbeatDelay = 0
}

// SendPrepare forwards a leader prepare request unless the configured faults intercept it.
func (t *FaultInjectingTransport) SendPrepare(target *Acceptor, id paxos.ProposalID) bool {
	t.mu.RLock()
	disconnected := t.disconnectedAcceptors[target.ID]
	dropped := t.dropPrepare[target.ID]
	delay := t.prepareDelay
	t.mu.RUnlock()

	if disconnected || dropped {
		return false
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	return t.base.SendPrepare(target, id)
}

// SendAccept forwards a slot accept request unless the configured faults intercept it.
func (t *FaultInjectingTransport) SendAccept(target *Acceptor, slot int, id paxos.ProposalID, value any) bool {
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
	return t.base.SendAccept(target, slot, id, value)
}

// SendHeartbeat forwards a leader heartbeat unless the configured faults intercept it.
func (t *FaultInjectingTransport) SendHeartbeat(target *Acceptor, id paxos.ProposalID, leaseDuration time.Duration) bool {
	t.mu.RLock()
	disconnected := t.disconnectedAcceptors[target.ID]
	dropped := t.dropHeartbeat[target.ID]
	delay := t.heartbeatDelay
	t.mu.RUnlock()

	if disconnected || dropped {
		return false
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	return t.base.SendHeartbeat(target, id, leaseDuration)
}

// QueryAccepted returns the target acceptor's accepted slot state unless faults intercept it.
func (t *FaultInjectingTransport) QueryAccepted(target *Acceptor, slot int) (paxos.ProposalID, any, bool) {
	t.mu.RLock()
	disconnected := t.disconnectedAcceptors[target.ID]
	dropped := t.dropQueryAccepted[target.ID]
	delay := t.queryAcceptedDelay
	t.mu.RUnlock()

	if disconnected || dropped {
		return paxos.ProposalID{}, nil, false
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	return t.base.QueryAccepted(target, slot)
}

// Learn forwards a chosen entry notification unless cluster learn messages are dropped.
func (t *FaultInjectingTransport) Learn(target *Cluster, slot int, proposal paxos.ProposalID, command any) {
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
	t.base.Learn(target, slot, proposal, command)
}

// GetEntry retrieves one learned entry unless cluster entry lookups are dropped.
func (t *FaultInjectingTransport) GetEntry(target *Cluster, slot int) (Entry, bool) {
	t.mu.RLock()
	dropped := t.dropGetEntry
	delay := t.getEntryDelay
	t.mu.RUnlock()

	if dropped {
		return Entry{}, false
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	return t.base.GetEntry(target, slot)
}
