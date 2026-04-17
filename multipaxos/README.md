# Multi-Paxos

这是一个最小可运行的 Multi-Paxos 示例实现。

它基于单值 Paxos 做了一个关键优化：当某个 leader 通过一次 `Prepare` 成为活跃 leader 后，后续多个日志槽位（slot）的提案可以直接复用该 leader 的 proposal，从而避免每个 slot 都重复执行完整的 phase 1。

这个实现仍然是教学型实现，不包含真实网络、持久化、故障恢复和 leader 选举超时机制。

## 文件

- `multipaxos.go`：Multi-Paxos 核心实现
- `multipaxos_test.go`：基础测试

## 核心概念

### Leader

`Leader` 负责：

- 先执行一次 `Prepare`
- 获得多数派认可后进入 `Prepared` 状态
- 对多个 slot 连续发起 `Accept`

### Slot

每个 slot 对应一条日志项。Multi-Paxos 的目标不是只为一个值达成共识，而是为一串有序日志达成共识。

### Cluster

`Cluster` 是一个内存内的测试支撑结构，负责：

- 持有所有 `Acceptor`
- 判断 quorum
- 记录已经 chosen 的日志项

## 与单值 Paxos 的区别

单值 Paxos：

- 只为一个 value 共识
- 每次提案都需要完整 `Prepare + Accept`

Multi-Paxos：

- 为多个 slot 的 value 共识
- leader 一旦稳定，后续 slot 通常只走 `Accept`

## 核心流程

### 1. Leader Prepare

`Leader.Prepare(cluster)` 对多数派 `Acceptor` 建立 promise。

成功后：

- `Leader.Prepared = true`
- 当前 `ActiveProposal` 成为后续多个 slot 的复用 proposal

### 2. 对某个 slot 发起提案

`Leader.Propose(cluster, slot, command)` 的处理逻辑：

- 如果 leader 尚未准备好，则先执行 `Prepare`
- 读取各个 acceptor 在该 slot 已接受过的值
- 如果该 slot 上已有更早接受的值，则沿用它
- 否则使用新的 `command`
- 向多数派发起 `Accept`
- 成功后将该 slot 写入集群日志

## 关键类型

### `Entry`

表示一条日志项：

```go
type Entry struct {
    Slot     int
    Command  any
    Proposal paxos.ProposalID
}
```

### `Acceptor`

这里的 `Acceptor` 维护的是按 slot 切分的状态：

- 每个 slot 各自记录 promised / accepted
- `slot(0)` 被作为简化后的 leader promise 元数据

### `Leader`

核心入口：

```go
leader := NewLeader("leader-1")
entry, ok := leader.Propose(cluster, 1, "set x=1")
```

如果同一个 leader 持续工作，可以连续提交多个 slot：

```go
leader.Propose(cluster, 1, "set x=1")
leader.Propose(cluster, 2, "set y=2")
leader.Propose(cluster, 3, "set z=3")
```

## 使用示例

```go
package main

import (
	"fmt"

	"consensus/multipaxos"
)

func main() {
	cluster := multipaxos.NewCluster("a1", "a2", "a3")
	leader := multipaxos.NewLeader("leader-1")

	entry1, ok1 := leader.Propose(cluster, 1, "set x=1")
	entry2, ok2 := leader.Propose(cluster, 2, "set y=2")

	fmt.Println(entry1, ok1)
	fmt.Println(entry2, ok2)
	fmt.Println(cluster.Log())
}
```

运行 demo：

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

## 测试

在项目根目录执行：

```bash
GOCACHE=$(pwd)/.gocache go test ./...
```

第一个测试验证稳定 leader 可以复用一次 Prepare 来连续提交多个 slot

第二个测试验证新 leader 接管后，不能覆盖某个 slot 已经被接受的旧值

## 当前实现边界

这个实现主要用于说明 Multi-Paxos 的“稳定 leader 复用 phase 1”这一点，因此省略了很多真实系统必需能力：

- 真实 leader 选举与租约
- 心跳和超时
- 日志空洞修复
- 持久化和重放
- 节点重启恢复
- 网络分区处理
- 提交索引、应用状态机
- 客户端重试与幂等

如果要继续增强，比较自然的方向是：

- 加入消息层，改成 goroutine + channel 或 RPC
- 增加 replica / state machine apply
- 为每个 slot 增加更明确的 chosen/committed 状态
- 加入新的 leader 接管旧日志时的恢复流程
