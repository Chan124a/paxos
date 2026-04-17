package paxos

import (
	"fmt"

	"consensus/simnet"
)

// NetworkTransport sends Paxos messages through a simulated network router.
type NetworkTransport struct {
	SenderID string
	Network  *simnet.Network
}

// NewNetworkTransport creates a transport bound to one sender identity.
func NewNetworkTransport(senderID string, network *simnet.Network) *NetworkTransport {
	return &NetworkTransport{SenderID: senderID, Network: network}
}

// SendPrepare forwards a phase-1 request through the simulated network.
func (t *NetworkTransport) SendPrepare(target *Acceptor, id ProposalID) Promise {
	resp := make(chan Promise, 1)
	ok := t.Network.Dispatch(t.SenderID, target.ID, func() {
		resp <- target.Prepare(id)
	})
	if !ok {
		return Promise{}
	}
	return <-resp
}

// SendAccept forwards a phase-2 request through the simulated network.
func (t *NetworkTransport) SendAccept(target *Acceptor, id ProposalID, value any) bool {
	resp := make(chan bool, 1)
	ok := t.Network.Dispatch(t.SenderID, target.ID, func() {
		resp <- target.Accept(id, value)
	})
	if !ok {
		return false
	}
	return <-resp
}

// SendLearn forwards learner notification through the simulated network.
func (t *NetworkTransport) SendLearn(target *Learner, id ProposalID, value any) {
	done := make(chan struct{}, 1)
	ok := t.Network.Dispatch(t.SenderID, learnerNodeID(target), func() {
		target.Learn(id, value)
		done <- struct{}{}
	})
	if !ok {
		return
	}
	<-done
}

// learnerNodeID derives a stable simulated-network destination ID for one learner.
func learnerNodeID(target *Learner) string {
	return fmt.Sprintf("learner:%p", target)
}
