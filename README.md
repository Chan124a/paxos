# Consensus Examples in Go

English version: [README.en.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/README.en.md:1)

这个项目用 Go 实现了两份教学型共识算法代码：

- 单值 `Paxos`
- 多日志槽位的 `Multi-Paxos`

目标是用尽量少的代码，把算法核心流程讲清楚，并保持可以直接运行和测试。

这不是生产级分布式系统实现。当前代码已经改成基于 `goroutine + channel` 的消息驱动模型，用 actor 风格的事件循环维护节点状态；但它仍然没有真实网络通信、磁盘持久化、故障恢复、选举超时或完整的状态机复制框架。

## 项目内容

- `paxos/`：单值 Paxos 实现
- `multipaxos/`：Multi-Paxos 实现
- `cmd/`：可直接运行的示例程序
- `go.mod`：Go module 定义

## 目录结构

```text
.
├── go.mod
├── README.md
├── cmd
│   ├── multipaxos-demo
│   │   └── main.go
│   └── paxos-demo
│       └── main.go
├── paxos
│   ├── README.md
│   ├── paxos.go
│   └── paxos_test.go
└── multipaxos
    ├── README.md
    ├── multipaxos.go
    └── multipaxos_test.go
```

## Paxos 和 Multi-Paxos 的区别

### Paxos

这里的 `paxos` 包实现的是单值 Paxos，也可以理解为 Single-Decree Paxos。

特点：

- 目标是在一个值上达成共识
- 每次提案都要经历完整的 `Prepare + Accept`
- 更适合用来理解 Paxos 的基本安全性规则

代码入口：

- `Proposer.Run(...)`：[paxos/paxos.go](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/paxos/paxos.go:236)

### Multi-Paxos

这里的 `multipaxos` 包实现的是简化版 Multi-Paxos。

特点：

- 目标是在多个有序 slot 上持续达成共识
- leader 一旦通过一次 `Prepare` 取得多数派承诺，后续多个 slot 可以复用这个 proposal
- 本质上是把单值 Paxos 扩展到日志复制场景

代码入口：

- `Leader.Prepare(...)`：[multipaxos/multipaxos.go](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/multipaxos/multipaxos.go:289)
- `Leader.Propose(...)`：[multipaxos/multipaxos.go](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/multipaxos/multipaxos.go:315)

## 设计取舍

为了突出主流程，当前实现刻意做了简化：

- 节点内部通过 `goroutine + channel` 串行处理消息，但不实现真实网络传输
- 消息交互仍发生在单进程内，不模拟延迟、丢包、乱序或网络分区
- 不做 proposal 冲突后的自动重试
- 不做崩溃恢复和持久化
- 不做成员变更

因此，这个项目更适合：

- 学习 Paxos / Multi-Paxos 的核心机制
- 做面试或教学演示
- 作为后续扩展成 RPC 或可插拔网络层版本的基础

## 快速开始

### 环境要求

- Go 1.22 及以上

### 运行测试

在项目根目录执行：

```bash
GOCACHE=$(pwd)/.gocache go test ./...
```

如果你的环境没有缓存目录权限，这种写法可以避免 Go 把缓存写到系统默认目录。

### 运行示例

运行单值 Paxos 示例：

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

运行 Multi-Paxos 示例：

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

## 代码说明

### 单值 Paxos

`paxos` 包包含三个核心角色：

- `Proposer`
- `Acceptor`
- `Learner`

当前实现方式：

- `Acceptor` 和 `Learner` 都运行在各自 goroutine 中
- 外部通过 channel 发送 `Prepare`、`Accept`、`Learn` 等消息
- `Proposer` 并发向多个 acceptor 发请求，再统计 quorum

执行流程：

1. `Proposer` 发起 `Prepare`
2. 多数派 `Acceptor` 返回 promise
3. `Proposer` 根据历史 accepted value 决定本次真正提交的值
4. `Proposer` 发起 `Accept`
5. 多数派接受后，`Learner` 学到 chosen value

更详细说明见：

- [paxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/paxos/README.md:1)

### Multi-Paxos

`multipaxos` 包增加了日志 slot 和稳定 leader 的概念。

当前实现方式：

- `Acceptor` 通过 goroutine + inbox channel 串行处理每个 slot 的状态
- `Cluster` 也通过消息循环维护 chosen log
- `Leader` 并发向 acceptor 发送 prepare / accept / accepted 查询，再汇总多数派结果

执行流程：

1. `Leader` 先对多数派执行一次 `Prepare`
2. leader 进入 `Prepared` 状态
3. 对后续多个 slot，leader 直接提交 `Accept`
4. 每个 slot 在多数派接受后进入 chosen 状态并记录到日志

更详细说明见：

- [multipaxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/multipaxos/README.md:1)

## 最小示例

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

## 后续扩展建议

如果你想把这个项目继续往“更接近真实系统”的方向推进，可以按这个顺序扩展：

1. 抽象出显式 `Transport` 层，替代当前进程内 channel 直连
2. 给 acceptor 增加持久化状态
3. 给 proposer/leader 增加超时、重试和 backoff
4. 为 Multi-Paxos 增加 replica 和状态机 apply
5. 增加网络分区、节点重启和日志恢复测试
