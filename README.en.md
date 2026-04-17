# Consensus Examples in Go

Chinese version: [README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/README.md:1)

This repository contains two educational consensus implementations written in Go:

- single-value `Paxos`
- log-based `Multi-Paxos`

It is no longer just a minimal algorithm walkthrough. In addition to the basic consensus path, the project now includes:

- actor-style node implementations built with `goroutine + channel`
- a pluggable `Transport` abstraction
- in-process, fault-injecting, and simulated-network transports
- persistent state for acceptors, clusters, and replicas
- leader timeout, retry, backoff, heartbeat, and lease handling
- ordered replica apply to a state machine
- tests for partitions, restarts, log recovery, and leader conflicts

This is still not a production-grade distributed system, but it is now a fairly complete teaching and experimentation codebase.

## Contents

- `paxos/`: single-value Paxos
- `multipaxos/`: Multi-Paxos, replicas, and state machine apply
- `simnet/`: simulated network layer with delay, drop, reorder, and partition controls
- `cmd/`: runnable demos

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
├── multipaxos
│   ├── README.md
│   ├── faulty_transport.go
│   ├── multipaxos.go
│   ├── multipaxos_test.go
│   └── network_transport.go
├── paxos
│   ├── README.md
│   ├── faulty_transport.go
│   ├── network_transport.go
│   ├── paxos.go
│   └── paxos_test.go
└── simnet
    └── network.go
```

## Paxos vs. Multi-Paxos

### Paxos

The `paxos` package implements single-decree Paxos.

Characteristics:

- reaches consensus on exactly one value
- every proposal runs a full `Prepare + Accept` round
- best suited for explaining Paxos safety rules

Main entry points:

- `Proposer.Run(...)`
- `Proposer.RunWithTransport(...)`

### Multi-Paxos

The `multipaxos` package implements a simplified Multi-Paxos with a stable leader.

Characteristics:

- reaches consensus across multiple ordered log slots
- once a leader completes one `Prepare`, later slots can reuse the active proposal
- adds `Cluster`, `Replica`, and `StateMachine` to model replicated log apply

Main entry points:

- `Leader.Prepare(...)`
- `Leader.PrepareWithTransport(...)`
- `Leader.Propose(...)`
- `Leader.ProposeWithTransport(...)`
- `Leader.StartHeartbeats(...)`

## Current Capabilities

### Shared capabilities

- actor-style nodes with state serialized inside background goroutines
- an explicit `Transport` interface that decouples protocol logic from direct calls
- fault injection for drops, disconnects, and fixed delays
- a simulated network with latency, drop, reordering, partition, and recovery controls
- persistence for critical protocol state
- tests that cover failures, recovery, and contention, not just happy paths

### Paxos

`paxos` currently includes:

- `Proposer`
- `Acceptor`
- `Learner`
- `RetryConfig` for timeout, retry, and backoff
- `FaultInjectingTransport`
- `NetworkTransport`
- persistent `Acceptor`

Typical flow:

1. `Proposer` sends `Prepare`
2. it gathers a promise quorum
3. it selects the highest previously accepted value, if any
4. it sends `Accept`
5. once an accept quorum is reached, `Learner` records the chosen value

### Multi-Paxos

`multipaxos` currently includes:

- `Leader`
- `Acceptor`
- `Cluster`
- `Replica`
- `StateMachine`
- `RetryConfig`
- `LeaseConfig`
- `FaultInjectingTransport`
- `NetworkTransport`
- persistent `Acceptor`
- persistent `Cluster`
- persistent `Replica`

Additional features:

- leader lease and heartbeat renewal
- automatic re-prepare after lease expiry
- chosen log recording and recovery
- ordered replica apply by slot
- historical log catch-up for late-joining replicas

## Transport Layer

The repository currently provides three transport styles:

- `InProcessTransport`
  - best for direct in-process execution and straightforward unit tests
- `FaultInjectingTransport`
  - best for quorum-failure, timeout, retry, and partial connectivity scenarios
- `NetworkTransport`
  - routes messages through `simnet.Network` and is best for partitions, recovery, delay, and reordering tests

`simnet.Network` currently supports:

- a global default delay
- per-link delay
- per-link drop
- per-link partition
- bidirectional partition and heal helpers
- whole-node disconnect and reconnect
- simple packet reordering

## Persistence Scope

### Paxos

- `Acceptor` persists:
  - `promised`
  - `accepted`

### Multi-Paxos

- `Acceptor` persists:
  - leader-level promise state
  - per-slot promised / accepted state
- `Cluster` persists:
  - the chosen log
- `Replica` persists:
  - learned entries
  - `commitIndex`
  - applied command history

## Quick Start

### Requirements

- Go 1.22+

### Run Tests

From the repository root:

```bash
GOCACHE=$(pwd)/.gocache go test ./...
```

For more verbose test logs:

```bash
GOCACHE=$(pwd)/.gocache go test -v ./paxos ./multipaxos
```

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

## Minimal Usage

### Paxos

```go
acceptors := []*paxos.Acceptor{
	paxos.NewAcceptor("a1"),
	paxos.NewAcceptor("a2"),
	paxos.NewAcceptor("a3"),
}
learner := paxos.NewLearner()
proposer := paxos.NewProposer("p1")

id, value, ok := proposer.Run(acceptors, learner, "set x=1")
fmt.Println(id, value, ok)
```

To inject faults or network behavior, switch to an explicit transport:

```go
transport := paxos.NewFaultInjectingTransport()
id, value, ok := proposer.RunWithTransport(acceptors, learner, "set x=1", transport)
fmt.Println(id, value, ok)
```

### Multi-Paxos

```go
cluster := multipaxos.NewCluster("a1", "a2", "a3")
leader := multipaxos.NewLeader("leader-1")

if !leader.Prepare(cluster) {
	panic("prepare failed")
}

entry1, ok1 := leader.Propose(cluster, 1, "set x=1")
entry2, ok2 := leader.Propose(cluster, 2, "set y=2")
fmt.Println(entry1, ok1)
fmt.Println(entry2, ok2)
```

To add replicas and state machine apply:

```go
cluster := multipaxos.NewCluster("a1", "a2", "a3")
stateMachine := multipaxos.NewSliceStateMachine()
replica := multipaxos.NewReplica("r1", stateMachine)
cluster.AddReplica(replica)
```

## Major Test Scenarios

Current tests cover more than happy paths. They include:

- Paxos safety when a later proposer must inherit an accepted value
- Multi-Paxos stable leader reuse across multiple slots
- preserving accepted values across leader takeover
- timeout, drop, and quorum-failure scenarios through transport faults
- persistent acceptor recovery
- persistent chosen-log recovery
- persistent replica commit/apply recovery
- late-joining replica catch-up
- network partition and recovery
- leader heartbeat keeping the lease alive
- re-prepare after lease expiry
- concurrent leader competition
- repeated preemption and retry

## Current Boundaries

This codebase is useful for teaching and experimentation, but it still does not include:

- dynamic membership changes
- real RPC or cross-process networking
- client request deduplication and idempotency
- log compaction and snapshots
- a stricter leader election protocol
- long-running randomized fault stress tests

## Package Docs

- [paxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/paxos/README.md:1)
- [multipaxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/multipaxos/README.md:1)
