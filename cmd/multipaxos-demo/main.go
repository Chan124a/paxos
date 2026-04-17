package main

import (
	"fmt"

	"consensus/multipaxos"
	"consensus/paxos"
)

func main() {
	cluster := multipaxos.NewCluster("a1", "a2", "a3")
	leader := multipaxos.NewLeader("leader-1")
	quorum := len(cluster.Acceptors)/2 + 1

	fmt.Println("multi-paxos demo")
	fmt.Printf("quorum: %d/%d\n", quorum, len(cluster.Acceptors))
	fmt.Printf("leader node: %s\n", leader.NodeID)

	proposal := paxos.ProposalID{Number: leader.NextNumber, NodeID: leader.NodeID}
	leader.NextNumber++

	fmt.Println()
	fmt.Println("[leader prepare]")
	fmt.Printf("  proposal: %s\n", proposal)
	prepareOK := 0
	for _, acceptor := range cluster.Acceptors {
		ok := acceptor.Prepare(proposal)
		fmt.Printf("  acceptor=%s promised=%t\n", acceptor.ID, ok)
		if ok {
			prepareOK++
		}
	}
	fmt.Printf("prepare quorum: %d/%d accepted=%t\n", prepareOK, quorum, prepareOK >= quorum)
	if prepareOK < quorum {
		fmt.Println("result: leader prepare failed")
		return
	}

	leader.ActiveProposal = proposal
	leader.Prepared = true
	fmt.Printf("leader state: %s\n", leader)

	fmt.Println()
	proposeSlot(cluster, leader, 1, "set x=1")

	fmt.Println()
	proposeSlot(cluster, leader, 2, "set y=2")

	fmt.Println()
	fmt.Println("[final log]")
	for _, entry := range cluster.Log() {
		fmt.Printf("  slot=%d proposal=%s command=%v\n", entry.Slot, entry.Proposal, entry.Command)
	}
}

func proposeSlot(cluster *multipaxos.Cluster, leader *multipaxos.Leader, slot int, command any) {
	quorum := len(cluster.Acceptors)/2 + 1

	fmt.Printf("[slot %d]\n", slot)
	fmt.Printf("  proposed command: %v\n", command)

	value := command
	var maxAccepted paxos.ProposalID
	var hasAccepted bool
	for _, acceptor := range cluster.Acceptors {
		proposal, acceptedValue, ok := acceptor.Accepted(slot)
		if ok {
			fmt.Printf("  previous accepted at %s: proposal=%s value=%v\n", acceptor.ID, proposal, acceptedValue)
			if !hasAccepted || proposal.Greater(maxAccepted) {
				maxAccepted = proposal
				value = acceptedValue
				hasAccepted = true
			}
		}
	}
	if hasAccepted {
		fmt.Printf("  value selection: reuse accepted value=%v from proposal=%s\n", value, maxAccepted)
	} else {
		fmt.Printf("  value selection: no prior accepted value, use new command=%v\n", value)
	}

	accepted := 0
	for _, acceptor := range cluster.Acceptors {
		ok := acceptor.Accept(slot, leader.ActiveProposal, value)
		fmt.Printf("  acceptor=%s accepted=%t\n", acceptor.ID, ok)
		if ok {
			accepted++
		}
	}
	fmt.Printf("  accept quorum: %d/%d accepted=%t\n", accepted, quorum, accepted >= quorum)
	if accepted < quorum {
		fmt.Println("  result: slot proposal failed")
		return
	}

	entry, ok := leader.Propose(cluster, slot, command)
	fmt.Printf("  chosen=%t entry={slot:%d proposal:%s command:%v}\n", ok, entry.Slot, entry.Proposal, entry.Command)
}
