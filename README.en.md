# Consensus Examples in Go

Chinese version: [README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/README.md:1)

This project contains two educational consensus implementations written in Go:

- single-value `Paxos`
- log-based `Multi-Paxos`

The goal is to keep the code small and readable while still showing the core algorithm flow clearly.

This is not a production-ready distributed system. The current code has been refactored into a `goroutine + channel` message-driven model, where nodes keep state inside actor-style event loops; however, it still does not include real networking, disk persistence, crash recovery, election timeouts, or a full replicated state machine framework.

## Contents

- `paxos/`: single-value Paxos implementation
- `multipaxos/`: Multi-Paxos implementation
- `cmd/`: runnable demo programs
- `go.mod`: Go module definition

## Directory Layout

```text
.
├── cmd
│   ├── multipaxos-demo
│   │   └── main.go
│   └── paxos-demo
│       └── main.go
├── go.mod
├── README.md
├── README.en.md
├── paxos
│   ├── README.md
│   ├── paxos.go
│   └── paxos_test.go
└── multipaxos
    ├── README.md
    ├── multipaxos.go
    └── multipaxos_test.go
```

## Paxos vs. Multi-Paxos

### Paxos

The `paxos` package implements single-decree Paxos.

Characteristics:

- reaches consensus on one value
- each proposal goes through a full `Prepare + Accept` round
- best suited for understanding the core Paxos safety rules

Main entry point:

- `Proposer.Run(...)`: [paxos/paxos.go](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/paxos/paxos.go:236)

### Multi-Paxos

The `multipaxos` package implements a simplified Multi-Paxos model.

Characteristics:

- reaches consensus across multiple ordered log slots
- once a leader wins an initial `Prepare`, later slots can reuse the same active proposal
- extends single-value Paxos into a replicated log setting

Main entry points:

- `Leader.Prepare(...)`: [multipaxos/multipaxos.go](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/multipaxos/multipaxos.go:289)
- `Leader.Propose(...)`: [multipaxos/multipaxos.go](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/multipaxos/multipaxos.go:315)

## Design Scope

To keep the main flow obvious, the current implementation intentionally simplifies several areas:

- node state is processed serially with `goroutine + channel`, but there is no real transport layer
- all message exchange stays inside one process, with no latency, loss, reordering, or partition simulation
- no automatic retries after proposal conflicts
- no crash recovery or persistence
- no membership changes

This makes the project suitable for:

- learning Paxos and Multi-Paxos
- interviews or teaching demos
- serving as a base for future RPC or pluggable transport versions

## Quick Start

### Requirements

- Go 1.22 or newer

### Run Tests

From the project root:

```bash
GOCACHE=$(pwd)/.gocache go test ./...
```

If your environment does not allow writing to the default Go cache directory, this keeps the cache inside the project workspace.

### Run the Demos

Run the single-value Paxos demo:

```bash
go run ./cmd/paxos-demo
```

Example output:

```text
single-value paxos demo
proposal: 1/p1
quorum: 2/3
initial value: set x=1

[phase 1] prepare
  acceptor=a1 promised=1/p1
  acceptor=a2 promised=1/p1
  acceptor=a3 promised=1/p1
prepare quorum: 3/2 accepted=true

[phase 1.5] value selection
  no accepted value seen, keep proposer value: set x=1

[phase 2] accept
  acceptor=a1 accepted=true
  acceptor=a2 accepted=true
  acceptor=a3 accepted=true
accept quorum: 3/2 accepted=true

[learn]
  learner chosen=true proposal=1/p1 value=set x=1

[result]
  chosen: true
  final value: set x=1
```

Run the Multi-Paxos demo:

```bash
go run ./cmd/multipaxos-demo
```

Example output:

```text
multi-paxos demo
quorum: 2/3
leader node: leader-1

[leader prepare]
  proposal: 1/leader-1
  acceptor=a1 promised=true
  acceptor=a2 promised=true
  acceptor=a3 promised=true
prepare quorum: 3/2 accepted=true
leader state: leader(leader-1, proposal=1/leader-1)

[slot 1]
  proposed command: set x=1
  value selection: no prior accepted value, use new command=set x=1
  acceptor=a1 accepted=true
  acceptor=a2 accepted=true
  acceptor=a3 accepted=true
  accept quorum: 3/2 accepted=true
  chosen=true entry={slot:1 proposal:1/leader-1 command:set x=1}

[slot 2]
  proposed command: set y=2
  value selection: no prior accepted value, use new command=set y=2
  acceptor=a1 accepted=true
  acceptor=a2 accepted=true
  acceptor=a3 accepted=true
  accept quorum: 3/2 accepted=true
  chosen=true entry={slot:2 proposal:1/leader-1 command:set y=2}

[final log]
  slot=1 proposal=1/leader-1 command=set x=1
  slot=2 proposal=1/leader-1 command=set y=2
```

## Code Overview

### Single-Value Paxos

The `paxos` package contains three core roles:

- `Proposer`
- `Acceptor`
- `Learner`

Implementation style:

- `Acceptor` and `Learner` each run inside their own goroutine
- callers interact with them by sending `Prepare`, `Accept`, and `Learn` messages over channels
- `Proposer` fans out requests concurrently and counts quorum replies

Execution flow:

1. `Proposer` sends `Prepare`
2. a quorum of `Acceptor`s returns promises
3. `Proposer` decides the actual value to carry based on any previously accepted value
4. `Proposer` sends `Accept`
5. once a quorum accepts, `Learner` records the chosen value

For more detail, see:

- [paxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/paxos/README.md:1)

### Multi-Paxos

The `multipaxos` package adds log slots and a stable leader.

Implementation style:

- `Acceptor` processes per-slot state through a goroutine-backed inbox
- `Cluster` also uses a message loop to maintain the chosen log
- `Leader` concurrently sends prepare, accept, and accepted-state queries to acceptors and then aggregates quorum results

Execution flow:

1. `Leader` performs one initial `Prepare` against a quorum
2. the leader enters the `Prepared` state
3. for later slots, the leader directly sends `Accept`
4. each slot becomes chosen once accepted by a quorum and is recorded in the log

For more detail, see:

- [multipaxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/multipaxos/README.md:1)

## Minimal Examples

### Paxos

```go
acceptors := []*paxos.Acceptor{
	{ID: "a1"},
	{ID: "a2"},
	{ID: "a3"},
}
learner := &paxos.Learner{}
proposer := paxos.NewProposer("p1")

id, value, ok := proposer.Run(acceptors, learner, "set x=1")
fmt.Println(id, value, ok)
```

### Multi-Paxos

```go
cluster := multipaxos.NewCluster("a1", "a2", "a3")
leader := multipaxos.NewLeader("leader-1")

entry1, ok1 := leader.Propose(cluster, 1, "set x=1")
entry2, ok2 := leader.Propose(cluster, 2, "set y=2")

fmt.Println(entry1, ok1)
fmt.Println(entry2, ok2)
fmt.Println(cluster.Log())
```

## Suggested Extensions

If you want to evolve this project toward a more realistic system, a reasonable sequence is:

1. introduce an explicit `Transport` layer instead of the current in-process channel wiring
2. add persistence for acceptor state
3. add timeouts, retries, and backoff for proposers/leaders
4. add replicas and state machine application for Multi-Paxos
5. add tests for partitions, node restarts, and log recovery
