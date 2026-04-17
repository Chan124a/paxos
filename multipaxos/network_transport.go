package multipaxos

import (
	"fmt"
	"time"

	"consensus/paxos"
	"consensus/simnet"
)

// NetworkTransport sends Multi-Paxos messages through a simulated network router.
type NetworkTransport struct {
	SenderID string
	Network  *simnet.Network
}

// NewNetworkTransport creates a transport bound to one sender identity.
func NewNetworkTransport(senderID string, network *simnet.Network) *NetworkTransport {
	return &NetworkTransport{SenderID: senderID, Network: network}
}

// SendPrepare forwards a leader prepare request through the simulated network.
func (t *NetworkTransport) SendPrepare(target *Acceptor, id paxos.ProposalID) bool {
	resp := make(chan bool, 1)
	ok := t.Network.Dispatch(t.SenderID, target.ID, func() {
		resp <- target.Prepare(id)
	})
	if !ok {
		return false
	}
	return <-resp
}

// SendAccept forwards a slot accept request through the simulated network.
func (t *NetworkTransport) SendAccept(target *Acceptor, slot int, id paxos.ProposalID, value any) bool {
	resp := make(chan bool, 1)
	ok := t.Network.Dispatch(t.SenderID, target.ID, func() {
		resp <- target.Accept(slot, id, value)
	})
	if !ok {
		return false
	}
	return <-resp
}

// SendHeartbeat forwards a leader heartbeat through the simulated network.
func (t *NetworkTransport) SendHeartbeat(target *Acceptor, id paxos.ProposalID, leaseDuration time.Duration) bool {
	resp := make(chan bool, 1)
	ok := t.Network.Dispatch(t.SenderID, target.ID, func() {
		resp <- target.Heartbeat(id, leaseDuration)
	})
	if !ok {
		return false
	}
	return <-resp
}

// QueryAccepted forwards an accepted-state query through the simulated network.
func (t *NetworkTransport) QueryAccepted(target *Acceptor, slot int) (paxos.ProposalID, any, bool) {
	resp := make(chan acceptedResponse, 1)
	ok := t.Network.Dispatch(t.SenderID, target.ID, func() {
		proposal, value, accepted := target.Accepted(slot)
		resp <- acceptedResponse{proposal: proposal, value: value, ok: accepted}
	})
	if !ok {
		return paxos.ProposalID{}, nil, false
	}
	result := <-resp
	return result.proposal, result.value, result.ok
}

// Learn forwards a chosen-entry notification through the simulated network.
func (t *NetworkTransport) Learn(target *Cluster, slot int, proposal paxos.ProposalID, command any) {
	done := make(chan struct{}, 1)
	ok := t.Network.Dispatch(t.SenderID, clusterNodeID(target), func() {
		target.learn(slot, proposal, command)
		done <- struct{}{}
	})
	if !ok {
		return
	}
	<-done
}

// GetEntry forwards a get-entry request through the simulated network.
func (t *NetworkTransport) GetEntry(target *Cluster, slot int) (Entry, bool) {
	resp := make(chan getEntryResponse, 1)
	ok := t.Network.Dispatch(t.SenderID, clusterNodeID(target), func() {
		entry, found := target.getEntry(slot)
		resp <- getEntryResponse{entry: entry, ok: found}
	})
	if !ok {
		return Entry{}, false
	}
	result := <-resp
	return result.entry, result.ok
}

// clusterNodeID derives a stable simulated-network destination ID for one cluster actor.
func clusterNodeID(target *Cluster) string {
	return fmt.Sprintf("cluster:%p", target)
}
