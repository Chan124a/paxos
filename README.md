# Consensus Examples in Go

English version: [README.en.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/README.en.md:1)

这个项目用 Go 实现了两份教学型共识算法代码：

- 单值 `Paxos`
- 多日志槽位的 `Multi-Paxos`

它现在已经不只是“最小流程演示”了。除了基础共识路径，项目还包含：

- `goroutine + channel` 的 actor 风格节点实现
- 可插拔 `Transport` 抽象
- 进程内 transport、故障注入 transport、模拟网络 transport
- acceptor / cluster / replica 的持久化状态
- leader 超时、重试、backoff、heartbeat 和 lease
- replica 顺序 apply 到状态机
- 网络分区、节点重启、日志恢复和 leader 冲突测试

这仍然不是生产级分布式系统实现，但已经是一套比较完整的教学和实验代码基础。

## 项目内容

- `paxos/`：单值 Paxos
- `multipaxos/`：Multi-Paxos、replica 和状态机 apply
- `simnet/`：模拟网络层，支持延迟、丢包、乱序和分区
- `cmd/`：可直接运行的 demo

## 目录结构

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

## Paxos 和 Multi-Paxos 的区别

### Paxos

`paxos` 包实现的是 Single-Decree Paxos。

特点：

- 只在一个值上达成共识
- 每次提案都要执行完整的 `Prepare + Accept`
- 更适合讲清楚 Paxos 的安全性约束

核心入口：

- `Proposer.Run(...)`
- `Proposer.RunWithTransport(...)`

### Multi-Paxos

`multipaxos` 包实现的是带稳定 leader 的简化 Multi-Paxos。

特点：

- 在多个有序 slot 上持续达成共识
- leader 一旦完成一次 `Prepare`，后续多个 slot 可以复用 active proposal
- 增加了 `Cluster`、`Replica` 和 `StateMachine`，更接近日志复制模型

核心入口：

- `Leader.Prepare(...)`
- `Leader.PrepareWithTransport(...)`
- `Leader.Propose(...)`
- `Leader.ProposeWithTransport(...)`
- `Leader.StartHeartbeats(...)`

## 当前实现能力

### 公共能力

- actor 风格节点：状态由后台 goroutine 串行维护
- 显式 `Transport` 接口：算法逻辑不直接依赖节点直连调用
- 故障注入：可按消息类型和节点注入丢包、断连、固定延迟
- 模拟网络：支持链路延迟、丢包、乱序、单向或双向分区以及恢复
- 持久化：关键状态可落盘并在重启后恢复
- 测试覆盖：不仅验证正常路径，也验证故障、恢复和竞争场景

### Paxos

`paxos` 当前包含：

- `Proposer`
- `Acceptor`
- `Learner`
- `RetryConfig`：超时、重试、backoff
- `FaultInjectingTransport`
- `NetworkTransport`
- 持久化 `Acceptor`

典型流程：

1. `Proposer` 向 acceptor 发送 `Prepare`
2. 统计 promise quorum
3. 选择历史上最高编号的 accepted value，或继续使用提议值
4. 发送 `Accept`
5. 达到 accept quorum 后通知 `Learner`

### Multi-Paxos

`multipaxos` 当前包含：

- `Leader`
- `Acceptor`
- `Cluster`
- `Replica`
- `StateMachine`
- `RetryConfig`
- `LeaseConfig`
- `FaultInjectingTransport`
- `NetworkTransport`
- 持久化 `Acceptor`
- 持久化 `Cluster`
- 持久化 `Replica`

扩展能力：

- leader lease 和 heartbeat 续租
- lease 过期后自动重新 `Prepare`
- chosen log 记录与恢复
- replica 按 slot 顺序 apply 到状态机
- late join replica 的历史日志恢复
- `FillGap` / no-op 空洞修复

## Transport 层

项目现在有三类 transport：

- `InProcessTransport`
  - 适合最直接的进程内调用和单元测试
- `FaultInjectingTransport`
  - 适合验证 quorum 失败、超时、重试和局部断连
- `NetworkTransport`
  - 通过 `simnet.Network` 走显式消息路由，适合测试网络分区、恢复、延迟和乱序

`simnet.Network` 当前支持：

- 全局默认延迟
- 指定链路延迟
- 指定链路丢包
- 指定链路分区
- 双向分区和恢复
- 节点整体断连与恢复
- 简单乱序投递

## 持久化范围

### Paxos

- `Acceptor` 持久化：
  - `promised`
  - `accepted`

### Multi-Paxos

- `Acceptor` 持久化：
  - leader 级 promise
  - 每个 slot 的 promised / accepted 状态
- `Cluster` 持久化：
  - chosen log
- `Replica` 持久化：
  - learned entries
  - `commitIndex`
  - 已 apply 的命令历史

## 快速开始

### 环境要求

- Go 1.22 及以上

### 运行测试

在项目根目录执行：

```bash
GOCACHE=$(pwd)/.gocache go test ./...
```

如需查看更多测试日志：

```bash
GOCACHE=$(pwd)/.gocache go test -v ./paxos ./multipaxos
```

### 运行 demo

运行单值 Paxos demo：

```bash
go run ./cmd/paxos-demo
```

示例输出：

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

运行 Multi-Paxos demo：

```bash
go run ./cmd/multipaxos-demo
```

示例输出：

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

## 最小使用示例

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

如需注入故障或网络行为，可以切到显式 transport：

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

如需 replica 和状态机 apply：

```go
cluster := multipaxos.NewCluster("a1", "a2", "a3")
stateMachine := multipaxos.NewSliceStateMachine()
replica := multipaxos.NewReplica("r1", stateMachine)
cluster.AddReplica(replica)
```

如需显式修复缺失 slot：

```go
entry, ok := leader.FillGap(cluster, 3)
fmt.Println(entry, ok)
```

## 测试覆盖的主要场景

当前测试除了正常路径，还覆盖了这些场景：

- Paxos 安全性：后续 proposer 继承之前已接受的值
- Multi-Paxos 稳定 leader 连续提交多个 slot
- 新 leader 接管后不能覆盖已接受的旧值
- transport 层故障下注入超时、丢包和 quorum 失败
- acceptor 持久化恢复
- cluster chosen log 恢复
- replica commit/apply 状态恢复
- late join replica 日志追赶
- `FillGap` 使用 no-op 修复缺失 slot
- 网络分区与恢复
- leader heartbeat 保持 lease
- lease 过期后重新 prepare
- 双 leader 并发竞争
- 多轮抢占和反复 retry

## 当前边界

这套代码已经能支持很多教学和实验场景，但仍然不是生产实现。当前仍未覆盖：

- 动态成员变更
- 真正的 RPC / 跨进程网络
- client request 去重和幂等
- 日志压缩与快照
- 更严格的 leader 选举协议
- 长时间随机故障压力测试

## 子文档

- [paxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/paxos/README.md:1)
- [multipaxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/multipaxos/README.md:1)
