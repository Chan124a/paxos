# Multi-Paxos

这是一个教学型的 `Multi-Paxos` 实现，重点展示：

- 稳定 leader 如何复用一次 `Prepare`
- 多个 slot 如何形成有序日志
- chosen log 如何分发到 replica 并顺序 apply 到状态机
- 在故障、重启、分区和 leader 竞争下如何保持安全性

当前版本已经包含比“最小示例”更多的工程化能力：

- `goroutine + channel` actor 风格节点
- 显式 `Transport` 抽象
- 故障注入 transport 和模拟网络 transport
- `Leader` 的 timeout、retry、backoff
- leader heartbeat 和 lease
- `Acceptor`、`Cluster`、`Replica` 持久化恢复
- late join replica 历史日志恢复
- `FillGap`/no-op 空洞修复

它仍然不是生产级实现，但已经足够支持教学、实验和代码扩展。

## 文件

- `multipaxos.go`：核心协议、cluster、replica 和持久化实现
- `faulty_transport.go`：故障注入 transport
- `network_transport.go`：基于 `simnet.Network` 的模拟网络 transport
- `multipaxos_test.go`：正常路径、恢复、冲突和网络测试

## 核心概念

### Leader

`Leader` 负责：

- 对多数派执行 `Prepare`
- 获得 active proposal
- 为不同 slot 发起 `Propose`
- 在 lease 有效期内复用同一个 proposal
- 通过 heartbeat 续租

### Slot

每个 slot 对应一条日志项。`Multi-Paxos` 的目标不是只为一个值达成共识，而是为一串有序日志达成共识。

### Cluster

`Cluster` 负责：

- 持有所有 `Acceptor`
- 计算 quorum
- 记录 chosen log
- 把已 chosen entry 分发给已注册 replica
- 在 replica 晚加入时回放历史日志

### Replica

`Replica` 负责：

- 接收 learned log entry
- 缓存乱序到达的 slot
- 只按 `slot=1,2,3...` 顺序 apply 到状态机
- 持久化 `commitIndex` 和 apply 历史

## 核心流程

### 1. Leader Prepare

`Leader.Prepare(cluster)` 或 `Leader.PrepareWithTransport(...)`：

- 向 acceptor 发送 leader 级 `Prepare`
- 若拿到多数派 promise，则进入 `Prepared` 状态
- 记录当前 `ActiveProposal`

成功后，同一个 leader 后续多个 slot 通常不需要重复 phase 1。

### 2. Slot Proposal

`Leader.Propose(cluster, slot, command)` 的处理逻辑：

- 如果 lease 已过期，先清掉本地 prepared 状态
- 如果 leader 尚未 prepared，则先重新 `Prepare`
- 查询各 acceptor 在该 slot 已接受的值
- 若该 slot 已有 accepted value，则继承最高 proposal 的那个值
- 否则使用新的 `command`
- 向多数派发送 `Accept`
- 成功后写入 cluster chosen log
- cluster 再把日志分发给 replica

### 3. Replica Apply

replica 收到 learned entry 后不会盲目立即 apply。

它会：

- 先缓存 entry
- 只在 `commitIndex+1` 已存在时推进
- 保证状态机看到的应用顺序始终按 slot 递增

### 4. Gap Repair

当前实现已经支持显式空洞修复：

- `Leader.FillGap(cluster, slot)`
- `Leader.FillGapWithTransport(cluster, transport, slot)`

它会为缺失 slot 提交保留 no-op：

```go
const NoOpCommand = "__multi_paxos_noop__"
```

如果该 slot 已经有 accepted/chosen 值，`FillGap` 不会覆盖旧值，仍然遵守 Paxos 安全性。

## 关键类型

### `Entry`

表示一条 chosen 日志项：

```go
type Entry struct {
    Slot     int
    Command  any
    Proposal paxos.ProposalID
}
```

### `RetryConfig`

控制 leader 在拿不到 quorum 或超时时的重试策略：

- `Timeout`
- `MaxRetries`
- `InitialBackoff`
- `BackoffMultiplier`

### `LeaseConfig`

控制 leader lease：

- `LeaseDuration`
- `HeartbeatInterval`

### `Transport`

`Leader` 不直接依赖 acceptor 或 cluster 的直连调用，而是通过 transport 发送：

- `SendPrepare(...)`
- `SendAccept(...)`
- `SendHeartbeat(...)`
- `QueryAccepted(...)`
- `Learn(...)`
- `GetEntry(...)`

当前实现提供：

- `InProcessTransport`
- `FaultInjectingTransport`
- `NetworkTransport`

## 持久化范围

`Multi-Paxos` 当前支持持久化：

- `Acceptor`
  - leader 级 promise
  - 每个 slot 的 promised / accepted 状态
- `Cluster`
  - chosen log
- `Replica`
  - learned entries
  - `commitIndex`
  - 已 apply 的命令历史

可用构造方式：

```go
a1 := multipaxos.NewPersistentAcceptor("a1", "/tmp/a1.json")
cluster := multipaxos.NewPersistentCluster("/tmp/cluster.json", a1)
replica := multipaxos.NewPersistentReplica("r1", "/tmp/replica.json", multipaxos.NewSliceStateMachine())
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

	if !leader.Prepare(cluster) {
		panic("prepare failed")
	}

	entry1, ok1 := leader.Propose(cluster, 1, "set x=1")
	entry2, ok2 := leader.Propose(cluster, 2, "set y=2")

	fmt.Println(entry1, ok1)
	fmt.Println(entry2, ok2)
	fmt.Println(cluster.Log())
}
```

如果需要 replica 和状态机 apply：

```go
cluster := multipaxos.NewCluster("a1", "a2", "a3")
stateMachine := multipaxos.NewSliceStateMachine()
replica := multipaxos.NewReplica("r1", stateMachine)
cluster.AddReplica(replica)
```

如果需要补洞：

```go
entry, ok := leader.FillGap(cluster, 3)
fmt.Println(entry, ok)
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

## 测试覆盖

在项目根目录执行：

```bash
GOCACHE=$(pwd)/.gocache go test ./multipaxos
```

当前测试覆盖的主要场景：

- 稳定 leader 复用一次 prepare 提交多个 slot
- 新 leader 接管后保留已 accepted 的旧值
- transport 接口驱动的提案流程
- 故障注入导致 quorum 失败
- acceptor 持久化恢复
- replica 按 slot 顺序 apply
- 乱序 learn 后等待低位 slot 补齐
- `FillGap` 使用 no-op 修复空洞
- `FillGap` 不覆盖已有 slot 值
- 多数派存活下跨分区继续提交
- acceptor 重启后恢复旧日志
- late join replica 日志追赶
- cluster / replica 持久化恢复
- leader heartbeat 保持 lease
- lease 过期后重新 prepare
- 双 leader 并发竞争
- 多轮抢占和反复 retry
- 模拟网络下的分区、恢复、延迟和乱序

## 当前边界

这个实现仍然省略了若干真实系统能力：

- 动态成员变更
- 客户端请求去重和幂等
- 日志压缩与快照
- 更严格的 leader 选举协议
- 跨进程 RPC 和真实节点部署
- 长时间随机故障压力测试

如果只想看单值 Paxos，请看：

- [paxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/paxos/README.md:1)
