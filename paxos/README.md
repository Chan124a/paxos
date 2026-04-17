# Paxos

这是一个最小可运行的单值 Paxos（Single-Decree Paxos）示例实现。

它演示的是一次共识如何在一个值上达成一致，而不是完整的生产级分布式系统。代码采用内存内对象调用，没有网络通信、超时重试、持久化日志或故障恢复。

## 文件

- `paxos.go`：单值 Paxos 的核心实现
- `paxos_test.go`：基础测试

## 核心角色

- `Proposer`：发起提案，执行 `Prepare` 和 `Accept`
- `Acceptor`：维护 promised proposal 和 accepted value
- `Learner`：在多数派接受后学习到最终 chosen value

## 核心流程

### 1. Prepare 阶段

`Proposer` 生成新的 `ProposalID`，并向所有 `Acceptor` 发起 `Prepare`。

如果某个 `Acceptor` 还没有承诺过更大的 proposal，则会：

- 返回 promise
- 拒绝更小 proposal
- 附带自己已经接受过的值（如果有）

### 2. 选择提案值

如果 `Proposer` 收到多数派 promise：

- 若 promise 中没有已接受值，则使用自己原始提议的值
- 若存在已接受值，则必须选择 proposal 最大的那个已接受值

### 3. Accept 阶段

`Proposer` 使用确定后的值向所有 `Acceptor` 发起 `Accept`。

如果多数派接受，则该值被认为已经 chosen，并由 `Learner` 学习到。

## 关键类型

### `ProposalID`

用于定义全局有序的提案编号：

- `Number`
- `NodeID`

通过这两个字段保证 proposal 可比较。

### `Acceptor`

保存两类状态：

- `promised`：承诺不再接受更小 proposal
- `accepted`：当前已经接受的 proposal/value

### `Proposer`

核心入口：

```go
id, value, ok := proposer.Run(acceptors, learner, "set x=1")
```

返回值含义：

- `id`：本次使用的 proposal id
- `value`：最终被提交的值
- `ok`：是否成功获得多数派

## 使用示例

```go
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

	id, value, ok := proposer.Run(acceptors, learner, "set x=1")
	fmt.Println(id, value, ok)
}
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

## 测试

在项目根目录执行：

```bash
GOCACHE=$(pwd)/.gocache go test ./...
```

第一个测试验证“正常路径下，提议值被多数派接受并成为 chosen value”

第二个测试验证“后续更高 proposal 必须继承之前已被接受的值，不能破坏 Paxos 安全性”

## 当前实现边界

这个实现刻意保持最小化，适合学习算法主流程，但不包含以下能力：

- 网络消息收发
- 节点宕机恢复
- 状态持久化
- 提案冲突后的自动重试
- 延迟、乱序、丢包模拟
- 成员变更

如果要继续扩展，通常下一步会加入：

- RPC 或 channel 模拟消息传递
- stable storage
- proposer 重试和 backoff
- 更完整的 learner/replica 状态机
