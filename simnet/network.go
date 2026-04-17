package simnet

import (
	"sync"
	"time"
)

type packet struct {
	delay   time.Duration
	deliver func()
}

// Network is a small in-process network simulator.
//
// It supports per-link partitions, link drops, fixed delays, and simple
// out-of-order delivery by skewing alternate packets.
type Network struct {
	mu sync.RWMutex

	defaultDelay time.Duration
	linkDelay    map[string]map[string]time.Duration
	dropLink     map[string]map[string]bool
	partition    map[string]map[string]bool
	disconnected map[string]bool

	reorderEnabled bool
	reorderSkew    time.Duration
	sequence       uint64

	inbox chan packet
}

// NewNetwork creates and starts a simulated network router.
func NewNetwork() *Network {
	n := &Network{
		linkDelay:    make(map[string]map[string]time.Duration),
		dropLink:     make(map[string]map[string]bool),
		partition:    make(map[string]map[string]bool),
		disconnected: make(map[string]bool),
		inbox:        make(chan packet, 1024),
	}
	go n.loop()
	return n
}

// Dispatch sends one message from src to dst through the simulated network.
//
// It returns false if the message is dropped or blocked by a partition.
func (n *Network) Dispatch(src string, dst string, deliver func()) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.disconnected[src] || n.disconnected[dst] || n.linkBlocked(src, dst) || n.linkDropped(src, dst) {
		return false
	}

	delay := n.defaultDelay + n.linkDelayValue(src, dst)
	if n.reorderEnabled {
		n.sequence++
		if n.sequence%2 == 1 {
			delay += n.reorderSkew
		}
	}

	n.inbox <- packet{delay: delay, deliver: deliver}
	return true
}

// SetDefaultDelay sets the default delay applied to all links.
func (n *Network) SetDefaultDelay(delay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.defaultDelay = delay
}

// SetLinkDelay sets a fixed extra delay for one directed link.
func (n *Network) SetLinkDelay(src string, dst string, delay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.ensureDelayMap(src)
	n.linkDelay[src][dst] = delay
}

// DropLink toggles dropping traffic on one directed link.
func (n *Network) DropLink(src string, dst string, drop bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.ensureDropMap(src)
	n.dropLink[src][dst] = drop
}

// PartitionLink toggles blocking traffic on one directed link.
func (n *Network) PartitionLink(src string, dst string, blocked bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.ensurePartitionMap(src)
	n.partition[src][dst] = blocked
}

// PartitionBidirectional blocks traffic both ways between a and b.
func (n *Network) PartitionBidirectional(a string, b string) {
	n.PartitionLink(a, b, true)
	n.PartitionLink(b, a, true)
}

// HealBidirectional restores traffic both ways between a and b.
func (n *Network) HealBidirectional(a string, b string) {
	n.PartitionLink(a, b, false)
	n.PartitionLink(b, a, false)
}

// DisconnectNode isolates a node from all traffic.
func (n *Network) DisconnectNode(node string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.disconnected[node] = true
}

// ConnectNode removes a full-node isolation rule.
func (n *Network) ConnectNode(node string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.disconnected, node)
}

// EnableReordering enables simple out-of-order delivery by delaying every other packet.
func (n *Network) EnableReordering(skew time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reorderEnabled = true
	n.reorderSkew = skew
}

// DisableReordering disables out-of-order delivery skew.
func (n *Network) DisableReordering() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reorderEnabled = false
	n.reorderSkew = 0
}

// loop routes queued packets by scheduling their delayed delivery callbacks.
func (n *Network) loop() {
	for pkt := range n.inbox {
		go func(pkt packet) {
			if pkt.delay > 0 {
				time.Sleep(pkt.delay)
			}
			pkt.deliver()
		}(pkt)
	}
}

// ensureDelayMap allocates the directed-link delay map for one source node.
func (n *Network) ensureDelayMap(src string) {
	if _, ok := n.linkDelay[src]; !ok {
		n.linkDelay[src] = make(map[string]time.Duration)
	}
}

// ensureDropMap allocates the directed-link drop map for one source node.
func (n *Network) ensureDropMap(src string) {
	if _, ok := n.dropLink[src]; !ok {
		n.dropLink[src] = make(map[string]bool)
	}
}

// ensurePartitionMap allocates the directed-link partition map for one source node.
func (n *Network) ensurePartitionMap(src string) {
	if _, ok := n.partition[src]; !ok {
		n.partition[src] = make(map[string]bool)
	}
}

// linkDelayValue returns the extra fixed delay configured for one directed link.
func (n *Network) linkDelayValue(src string, dst string) time.Duration {
	if links, ok := n.linkDelay[src]; ok {
		return links[dst]
	}
	return 0
}

// linkDropped reports whether packets on one directed link should be dropped.
func (n *Network) linkDropped(src string, dst string) bool {
	if links, ok := n.dropLink[src]; ok {
		return links[dst]
	}
	return false
}

// linkBlocked reports whether one directed link is currently partitioned.
func (n *Network) linkBlocked(src string, dst string) bool {
	if links, ok := n.partition[src]; ok {
		return links[dst]
	}
	return false
}
