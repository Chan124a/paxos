# Paxos

这是一个教学型的单值 Paxos（Single-Decree Paxos）实现。

它不只是最小流程演示。当前版本已经包含：

- `goroutine + channel` 的 actor 风格 `Acceptor` 和 `Learner`
- 显式 `Transport` 抽象
- 进程内 transport、故障注入 transport、模拟网络 transport
- `Proposer` 的超时、重试和 backoff
- `Acceptor` 持久化恢复
- 网络分区、延迟、乱序和安全性测试

它仍然不是生产级实现，但已经适合作为 Paxos 教学、实验和后续扩展的基础。

## 文件

- `paxos.go`：核心协议实现
- `faulty_transport.go`：故障注入 transport
- `network_transport.go`：基于 `simnet.Network` 的模拟网络 transport
- `paxos_test.go`：正常路径、恢复和故障测试

## 核心角色

- `Proposer`
  - 发起 `Prepare` / `Accept`
  - 统计 quorum
  - 在失败时按配置重试
- `Acceptor`
  - 维护 `promised` 和 `accepted`
  - 串行处理消息
  - 可选持久化到本地文件
- `Learner`
  - 接收最终 chosen value
  - 对外提供快照读取

## 核心流程

### 1. Prepare

`Proposer` 生成新的 `ProposalID`，并向 acceptor 广播 `Prepare`。

如果 acceptor 没有承诺过更高 proposal，它会：

- 返回 promise
- 附带自己之前接受过的 proposal/value

否则会拒绝这次请求。

### 2. Value Selection

如果 proposer 收到多数派 promise：

- 若没有历史 accepted value，就继续使用自己的值
- 若存在历史 accepted value，就必须选择 proposal 最大的那个值

这一步是 Paxos 安全性的关键。

### 3. Accept

`Proposer` 带着最终选出的值发起 `Accept`。

若多数派 acceptor 接受：

- 该值可以被视为 chosen
- `Learner` 学到最终值

## 关键类型

### `ProposalID`

用于全局有序地比较 proposal：

- `Number`
- `NodeID`

### `RetryConfig`

控制 proposer 的失败处理策略：

- `Timeout`
- `MaxRetries`
- `InitialBackoff`
- `BackoffMultiplier`

### `Transport`

`Proposer` 不直接依赖节点直连调用，而是通过 transport 发送：

- `SendPrepare(...)`
- `SendAccept(...)`
- `SendLearn(...)`

当前实现提供：

- `InProcessTransport`
- `FaultInjectingTransport`
- `NetworkTransport`

## 持久化范围

`Paxos` 当前支持持久化 `Acceptor` 状态：

- `promised`
- `accepted`

可用构造方式：

```go
acceptor := paxos.NewPersistentAcceptor("a1", "/tmp/a1.json")
```

重启后，acceptor 会恢复之前的 promise 和 accepted value。

## 使用示例

```go
package main

import (
	"fmt"

	"consensus/paxos"
)

func main() {
	acceptors := []*paxos.Acceptor{
		paxos.NewAcceptor("a1"),
		paxos.NewAcceptor("a2"),
		paxos.NewAcceptor("a3"),
	}

	learner := paxos.NewLearner()
	proposer := paxos.NewProposer("p1")

	id, value, ok := proposer.Run(acceptors, learner, "set x=1")
	fmt.Println(id, value, ok)
}
```

如果需要显式 transport：

```go
transport := paxos.NewFaultInjectingTransport()
id, value, ok := proposer.RunWithTransport(acceptors, learner, "set x=1", transport)
fmt.Println(id, value, ok)
```

运行 demo：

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

## 测试覆盖

在项目根目录执行：

```bash
GOCACHE=$(pwd)/.gocache go test ./paxos
```

当前测试覆盖的主要场景：

- 正常路径下 chosen value 达成
- 更高 proposal 继承之前已 accepted 的值
- 通过 transport 接口发起协议流程
- 故障注入导致 quorum 失败
- 持久化 acceptor 重启恢复
- proposer 超时、重试、backoff
- 模拟网络下的分区恢复
- 模拟网络下的延迟和乱序

## 当前边界

这个包仍然只实现了单值 Paxos，未覆盖：

- 多 slot 日志复制
- replica / state machine apply
- 动态成员变更
- 跨进程 RPC 通信
- 长时间随机故障压力测试

如果需要日志复制、leader 复用 phase 1、heartbeat、lease 和空洞修复，请看：

- [multipaxos/README.md](/Users/cpd/my_code/AI_code/PaxosAndMultiPaxos/multipaxos/README.md:1)
