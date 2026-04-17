package main

import (
	"fmt"

	"consensus/paxos"
)

func main() {
	acceptors := []*paxos.Acceptor{
		{ID: "a1"},
		{ID: "a2"},
		{ID: "a3"},
	}

	learner := &paxos.Learner{}
	proposer := paxos.NewProposer("p1")
	quorum := len(acceptors)/2 + 1
	proposal := paxos.ProposalID{Number: proposer.NextNumber, NodeID: proposer.NodeID}
	proposer.NextNumber++
	initialValue := "set x=1"

	fmt.Println("single-value paxos demo")
	fmt.Printf("proposal: %s\n", proposal)
	fmt.Printf("quorum: %d/%d\n", quorum, len(acceptors))
	fmt.Printf("initial value: %v\n", initialValue)

	fmt.Println()
	fmt.Println("[phase 1] prepare")
	promises := make([]paxos.Promise, 0, len(acceptors))
	for _, acceptor := range acceptors {
		promise := acceptor.Prepare(proposal)
		if promise.OK {
			fmt.Printf("  acceptor=%s promised=%s", acceptor.ID, promise.Promised)
			if promise.HasAccepted {
				fmt.Printf(" accepted=(proposal=%s value=%v)", promise.AcceptedProposal, promise.AcceptedValue)
			}
			fmt.Println()
			promises = append(promises, promise)
			continue
		}
		fmt.Printf("  acceptor=%s rejected, promised higher proposal=%s\n", acceptor.ID, promise.Promised)
	}
	fmt.Printf("prepare quorum: %d/%d accepted=%t\n", len(promises), quorum, len(promises) >= quorum)
	if len(promises) < quorum {
		fmt.Println("result: prepare phase failed")
		return
	}

	chosenValue := any(initialValue)
	var maxAccepted paxos.ProposalID
	var hasAccepted bool
	for _, promise := range promises {
		if promise.HasAccepted && (!hasAccepted || promise.AcceptedProposal.Greater(maxAccepted)) {
			maxAccepted = promise.AcceptedProposal
			chosenValue = promise.AcceptedValue
			hasAccepted = true
		}
	}

	fmt.Println()
	fmt.Println("[phase 1.5] value selection")
	if hasAccepted {
		fmt.Printf("  reused previously accepted value: proposal=%s value=%v\n", maxAccepted, chosenValue)
	} else {
		fmt.Printf("  no accepted value seen, keep proposer value: %v\n", chosenValue)
	}

	fmt.Println()
	fmt.Println("[phase 2] accept")
	accepted := 0
	for _, acceptor := range acceptors {
		ok := acceptor.Accept(proposal, chosenValue)
		fmt.Printf("  acceptor=%s accepted=%t\n", acceptor.ID, ok)
		if ok {
			accepted++
		}
	}
	fmt.Printf("accept quorum: %d/%d accepted=%t\n", accepted, quorum, accepted >= quorum)
	if accepted < quorum {
		fmt.Println("result: accept phase failed")
		return
	}

	learner.Learn(proposal, chosenValue)
	learnedProposal, learnedValue, learned := learner.Snapshot()

	fmt.Println()
	fmt.Println("[learn]")
	fmt.Printf("  learner chosen=%t proposal=%s value=%v\n", learned, learnedProposal, learnedValue)

	fmt.Println()
	fmt.Println("[result]")
	fmt.Printf("  chosen: true\n")
	fmt.Printf("  final value: %v\n", chosenValue)
}
