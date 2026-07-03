# Aeron Cluster 架构与 Raft 高效实现

## 目录

1. [整体架构](#整体架构)
2. [核心组件](#核心组件)
3. [Raft 协议实现](#raft-协议实现)
4. [选举流程（Election）](#选举流程election)
5. [日志复制（Log Replication）](#日志复制log-replication)
6. [提交位置计算（Commit Position）](#提交位置计算commit-position)
7. [快照机制（Snapshot）](#快照机制snapshot)
8. [Ingress / Egress 通道](#ingress--egress-通道)
9. [ClusteredService 集成](#clusteredservice-集成)
10. [RecordingLog 元数据](#recordinglog-元数据)
11. [完整数据流图](#完整数据流图)
12. [配置参数](#配置参数)

---

## 整体架构

Aeron Cluster 是建立在 Aeron 消息传递层之上的分布式共识系统，实现了 Raft 协议的高性能变体。

```
+---------------------------------------------------------------------+
|                        Aeron Cluster                                |
|                                                                     |
|  +--------------+    +-------------------------------------------+  |
|  |   Client     |    |              Cluster Node                 |  |
|  | AeronCluster |    |  +-------------------------------------+  |  |
|  |              |<---|--|         ConsensusModule             |  |  |
|  |  Ingress ----|--->|  |      (ConsensusModuleAgent)         |  |  |
|  |  Egress  <---|----|  |                                     |  |  |
|  +--------------+    |  |  +----------+  +----------------+   |  |  |
|                      |  |  | Election |  |  LogPublisher  |   |  |  |
|                      |  |  |          |  | (Leader Writes)|   |  |  |
|                      |  |  +----------+  +--------+-------+   |  |  |
|                      |  |                         |           |  |  |
|                      |  |  +----------------------+-------+   |  |  |
|                      |  |  |  LogAdapter (Follower)       |   |  |  |
|                      |  |  |  Consumes Leader Log Stream  <---|  |  |
|                      |  |  +------------------------------+   |  |  |
|                      |  +-------------------------------------+  |  |
|                      |                                           |  |
|                      |  +-------------------------------------+  |  |
|                      |  |       ClusteredServiceContainer     |  |  |
|                      |  |      (ClusteredServiceAgent)        |  |  |
|                      |  |         User Business Logic         |  |  |
|                      |  +-------------------------------------+  |  |
|                      |                                           |  |
|                      |  +-------------------------------------+  |  |
|                      |  |         Aeron Archive               |  |  |
|                      |  |   Records Raft Log + Snapshots      |  |  |
|                      |  +-------------------------------------+  |  |
|                      +-------------------------------------------+  |
+---------------------------------------------------------------------+
```

### 进程组成

一个完整的 Aeron Cluster 节点通常包含以下进程或线程：

| 组件 | 线程/进程 | 职责 |
|------|-----------|------|
| `ClusteredMediaDriver` | MediaDriver 线程组 | Aeron 传输层（Sender/Receiver/Conductor） |
| `ConsensusModule` | ConsensusModule 线程 | Raft 共识（选举、日志追加、提交推进） |
| `ClusteredServiceContainer` | Service 线程 | 用户业务逻辑处理 |
| `Archive` | Archive 线程 | 日志和快照的持久化存储 |

---

## 核心组件

### ConsensusModuleAgent

**职责**：Aeron Cluster 的大脑，在单一线程中协调所有 Raft 操作。

```
ConsensusModuleAgent.doWork() 每轮执行：
+-----------------------------------------------------+
| 1. slowTickWork()        [Every 10ms]               |
|    - Leader sends heartbeat (CommitPos broadcast)   |
|    - Session timeout checks                         |
|    - Archive signal polling (Snapshot/Replicate)    |
|    - MarkFile update                                |
|                                                     |
| 2. consensusAdapter.poll()                          |
|    - Process consensus messages from other nodes    |
|    - CanvassPosition / RequestVote / Vote           |
|    - NewLeadershipTerm / AppendPosition             |
|    - CommitPosition                                 |
|                                                     |
| 3. election.doWork()     [If Election in progress]  |
|    - Drive Election state machine                   |
|                                                     |
| 4. consensusWork()       [Normal Operation]         |
|    - ingressAdapter.poll() (Client Msgs)            |
|    - logPublisher.appendMessage() (Append Log)      |
|    - logAdapter.poll() (Follower consumes Log)      |
|    - egressPublisher (Respond to Clients)           |
+-----------------------------------------------------+
```

### LogPublisher

**职责**：Leader 写入 Raft 日志的唯一入口。

```
ExclusivePublication (MDC Manual 模式)
         │
         │ offer() / tryClaim()
         │
         ▼
  Aeron LogBuffer（本地共享内存）
         │
         │ Sender 线程异步发送
         ├──────────────────────────────►  本地 Archive（录制日志）
         ├──────────────────────────────►  Follower-1（UDP）
         ├──────────────────────────────►  Follower-2（UDP）
         └──────────────────────────────►  Follower-N（UDP）
```

**写入的事件类型（SBE 编码）**：

| 事件类型 | SBE Template | 触发时机 |
|----------|--------------|----------|
| `SessionMessage` | `SessionMessageHeader` | 客户端业务消息 |
| `SessionOpen` | `SessionOpenEvent` | 客户端连接建立 |
| `SessionClose` | `SessionCloseEvent` | 客户端连接关闭 |
| `TimerEvent` | `TimerEvent` | 定时器触发 |
| `ClusterAction` | `ClusterActionRequest` | 快照/终止 |
| `NewLeadershipTerm` | `NewLeadershipTermEvent` | 新 Leader 上任 |

### LogAdapter

**职责**：Follower 消费 Leader 日志流，驱动状态机前进。

```
Leader LogPublication（MDC）
        │ Aeron 日志流（UDP）
        ▼
Follower Image (LogSubscription)
        │ boundedControlledPoll(commitPosition, fragmentLimit)
        ▼
LogAdapter.onFragment()
        ├─ 分片重组（BEGIN/MID/END）→ BufferBuilder
        └─ onMessage() → SBE 解码 → ConsensusModuleAgent 回调
              ├─ onReplaySessionMessage()   → 更新 Session 时间戳
              ├─ onReplaySessionOpen()      → 创建 Session
              ├─ onReplaySessionClose()     → 关闭 Session
              ├─ onReplayTimerEvent()       → 触发定时器
              ├─ onReplayClusterAction()    → 执行集群动作（如快照）
              └─ onReplayNewLeadershipTerm()→ 记录新任期
```

**关键设计**：`boundedControlledPoll(commitPosition)` 确保 Follower 只消费已提交的日志，
不会将未提交的日志应用到状态机，保证 Raft 安全性。

---

## Raft 协议实现

### Aeron Cluster 对标准 Raft 的优化

| 标准 Raft | Aeron Cluster 实现 | 优势 |
|-----------|-------------------|------|
| Leader 逐个发 AppendEntries RPC | MDC 广播：一次 offer 同时到达所有 Follower + Archive | O(1) vs O(N) 网络写入 |
| Follower 收到 AppendEntries 后回复 | Follower 通过 AppendPosition 消息反馈进度 | 解耦写入和确认 |
| 日志存储需要专用实现 | 直接复用 Aeron Archive 录制 | 零额外存储代码 |
| 节点落后需要 Leader 重传 | Archive Replication（Follower 主动从 Archive 拉取） | Leader 无需维护重传队列 |
| 快照需要专用传输 | Archive Replay（通过 Aeron 流式传输） | 统一的数据传输机制 |

### 关键位置概念

```
         termBaseLogPosition        commitPosition    appendPosition
              │                          │                 │
              ▼                          ▼                 ▼
  ────────────┬──────────────────────────┬────────────────────────────►
              │    已经提交日志            │    已追加但未提交          │
              │  (服务已应用到状态机)       │    (等待多数派确认)        │
              └──────────────────────────┴────────────────────────────
               ◄────── Leader 广播 CommitPosition 推进左侧 ──────────►
               ◄─────── Follower 发送 AppendPosition 确认右侧 ────────►
```

- **`termBaseLogPosition`**：当前 Leadership Term 开始时的日志位置
- **`commitPosition`**：已被多数派确认的日志位置（状态机应用到此位置）
- **`appendPosition`**：本节点已写入磁盘（Archive）的日志位置（可能超前于 commitPosition）

---

## 选举流程（Election）

### 完整状态机

```
                              |INIT | <- 节点启动或选举重启
                              +--+--+
                                 | 单节点集群直接 LEADER_LOG_REPLICATION
                                 | 多节点集群 ------------------------>
                                 v
                           +---------+
                           | CANVASS | 广播自身日志位置，评估选举可行性
                           +----+----+
                                | 超时 / 满足条件
                                v
                          +----------+
                          | NOMINATE | 随机延迟后发送 RequestVote
                          +----+-----+
                               |
             +-----------------+----------------+
             |                                  |
             v Become Candidate                 v Vote for someone else
   +------------------+               +-----------------+
   | CANDIDATE_BALLOT |               | FOLLOWER_BALLOT |
   | (等待投票结果)     |               | (等 Leader 通知) |
   +---------+--------+               +---------+-------+
             | 赢得多数投票                       | 收到 NewLeadershipTerm
             v                                  v
 +---------------------+            +-----------------------+
 | LEADER_LOG_         |            | FOLLOWER_LOG_         |
 | REPLICATION         |            | REPLICATION           |
 | 等待Follower追上日志  |            | 从Leader Archive复制log|
 +-----------+---------+            +-----------+-----------+
             |                                  |
             v                                  v
   +------------------+             +-----------------------+
   |  LEADER_REPLAY   |             |  FOLLOWER_REPLAY      |
   |  (回放本地日志)    |             |  (回放本地日志)         |
   +---------+--------+             +-----------+-----------+
             |                                  |
             v                                  v
    +-----------------+             +-----------------------+
    |   LEADER_INIT   |             | FOLLOWER_CATCHUP_INIT |
    |   (初始化新任期)  |             | (Prep CatchingUp)     |
    +--------+--------+             +-----------+-----------+
             |                                  |
             v                                  v
    +-----------------+             +-----------------------+
    |  LEADER_READY   |             | FOLLOWER_CATCHUP      |
    | (Bcast NewLdr,  |             | (Arch Replay Catchup) |
    |  Wait for READY)|             | -> ReplayMerge        |
    +--------+--------+             +-----------+-----------+
             |                                  |
             |                                  v
             |                      +-----------------------+
             |                      | FOLLOWER_LOG_INIT     |
             |                      | (Join Live Stream)    |
             |                      +-----------+-----------+
             |                                  |
             |                                  v
             |                      +-----------------------+
             |                      | FOLLOWER_LOG_AWAIT    |
             |                      | (Await Ldr Log Stream)|
             |                      +-----------+-----------+
             |                                  |
             |                                  v
             |                      +-----------------------+
             |<---------------------|  FOLLOWER_READY       |
             | Follower Sends       | (Send AppendPosition) |
             | AppendPosition       +-----------------------+
             v
           +--------+
           | CLOSED | <- Election Complete, Normal Operation
           +--------+
```

### 投票规则（Raft §5.2 + §5.4）

```java
// 候选人资格：日志必须不比投票者旧
// compareLog(logTermId_A, logPos_A, logTermId_B, logPos_B):
//   1. logTermId_A > logTermId_B  → A 更新（直接胜出）
//   2. logTermId_A == logTermId_B → 比较 logPosition
//   3. logTermId_A < logTermId_B  → B 更新

if (candidateTermId <= this.candidateTermId) {
    // 任期过旧，拒绝
    placeVote(false);
} else if (compareLog(myLogTermId, myAppendPos, candidateLogTermId, candidateLogPos) > 0) {
    // 我的日志更新，拒绝
    placeVote(false);
} else {
    // 投赞成票
    placeVote(true);
    state(FOLLOWER_BALLOT);
}
```

### Canvass 阶段的作用

Aeron Cluster 在 Raft 的选举前增加了 **Canvass（征询）** 阶段：

1. 广播自身的 `(logLeadershipTermId, appendPosition)`
2. 收集其他节点的状态，判断自己的日志是否够"新"
3. 只有确认自己有资格赢得选举时才进入 NOMINATE
4. 避免了"日志落后的节点发起无效选举"的问题

---

## 日志复制（Log Replication）

### Leader 写入路径

```
Client 消息
     │
     ▼
IngressAdapter.onFragment()
     │ (认证 + 授权)
     ▼
ConsensusModuleAgent.onSessionMessage()
     │
     ▼
LogPublisher.appendMessage()
     │ ExclusivePublication.offer(sessionHeader + payload)
     │
     ▼
Aeron LogBuffer（Leader 本地共享内存）
     │
     │  Sender 线程（异步）
     ├─────────────────────────────► Follower-1（UDP）
     ├─────────────────────────────► Follower-2（UDP）
     └─────────────────────────────► 本地 Archive 录制（IPC）
```

**关键**：Leader 使用 **MDC（Multi-Destination-Cast）Manual** 模式的 ExclusivePublication。
每个 Follower 通过 `addDestination()` 动态加入广播目标，无需 Leader 逐一发送。

### Follower 接收路径

```
Leader Publication（MDC）
     │ UDP
     ▼
Follower Receiver 线程
     │ 写入 LogBuffer（共享内存）
     ▼
ConsensusModuleAgent.consensusWork()
     │
     ▼
LogAdapter.poll(commitPosition)  ← boundedPoll：不超过已提交位置
     │
     ▼
LogAdapter.onFragment()
     │ SBE 解码
     ▼
ConsensusModuleAgent.onReplay*()
     │
     ▼
ServiceProxy → ClusteredServiceAgent → 用户服务 onSessionMessage()
```

### Follower 落后时的追赶（FOLLOWER_LOG_REPLICATION）

当 Follower 的 `appendPosition < termBaseLogPosition` 时，需要从 Archive 复制缺失的日志：

```
Follower                                       Leader Archive
   |                                                 |
   | RecordingReplication.start()                    |
   | (AeronArchive.replicate)                        |
   |-------- Request Replicate recordingId --------->|
   |                                                 |
   |<------- Archive Replay Stream ------------------|
   |         (Aeron Stream, NOT file copy)           |
   |                                                 |
   | [Copy to Local Archive]                         |
   | [Advance appendPosition]                        |
   |                                                 |
   | [Reach replicationStopPosition]                 |
   | [Enter FOLLOWER_REPLAY state]                   |
   v                                                 v
```

### ReplayMerge 追赶合并

当 Follower 接近 Leader 位置时，使用 `ReplayMerge` 实现从历史录制到实时流的无缝切换：

```
阶段1（FOLLOWER_CATCHUP）：从 Archive 回放缺失日志
     Archive Replay ──────────────────► Follower LogSubscription

阶段2（合并点）：当 Replay 位置接近 Leader 实时位置
     Archive Replay ─────────────┐
                                 │ ReplayMerge
     Leader 实时流 ───────────────┘ 合并到单一 Image

阶段3（FOLLOWER_LOG_INIT）：完全切换到实时流
     Leader 实时流 ──────────────► Follower LogSubscription
```

---

## 提交位置计算（Commit Position）

### Quorum 多数派计算

```java
// N 个节点的集群，quorum = ceil((N+1)/2)
// rankedPositions[] 存储所有成员的 appendPosition，排序后取第 quorumThreshold 个

// 每次收到 AppendPosition 时更新：
void onAppendPosition(followerMemberId, leadershipTermId, logPosition) {
    follower.logPosition(logPosition);
    // 重新计算 quorum 位置
    long quorumPosition = ClusterMember.quorumPosition(activeMembers, rankedPositions);
    // commitPosition = min(quorumPosition, leaderAppendPosition)
    commitPosition.setOrdered(quorumPosition);
}
```

```
示例：3 节点集群，quorum = 2

  Member-0 (Leader):  appendPos = 1000  [本节点写入位置]
  Member-1 (Follower): appendPos = 900  [已复制到 900]
  Member-2 (Follower): appendPos = 800  [已复制到 800]

  排序后：[800, 900, 1000]
  quorumThreshold = 2
  rankedPositions[1] = 900

  commitPosition = min(1000, 900) = 900
```

### CommitPosition 广播

Leader 通过 `ConsensusPublisher` 定期广播 commitPosition：

```
Leader slowTickWork() → 每 leaderHeartbeatIntervalNs 广播一次
   │
   ▼
ConsensusPublisher.commitPosition(leadershipTermId, commitPosition, leaderMemberId)
   │
   ▼
所有 Follower 的 consensusAdapter.onCommitPosition()
   │
   ▼
Follower 更新 notifiedCommitPosition
   │
   ▼
LogAdapter.poll(notifiedCommitPosition) 推进消费边界
   │
   ▼
onReplaySessionMessage() → ServiceProxy → 用户服务处理
```

---

## 快照机制（Snapshot）

### 快照触发条件

1. 集群日志超过配置的大小阈值（`snapshotIntervalLength`）
2. 客户端或运维工具发送快照请求（`ClusterControl`）

### 快照流程

```
Leader 决定快照时机
     │
     ▼
LogPublisher.appendClusterAction(SNAPSHOT)
     │ 写入日志（Follower 也会收到这个事件）
     ▼
所有节点 onReplayClusterAction(SNAPSHOT)
     │
     ▼
ServiceProxy.requestSnapshot(position)
     │
     ▼
ClusteredServiceAgent 收到请求
     │ 调用 ClusteredService.onTakeSnapshot()
     ▼
用户服务将状态写入 snapshotPublication（Archive 录制）
     │
     ▼
服务发送 ServiceAck 到 ConsensusModuleAgent
     │ 所有服务都 ACK 后
     ▼
ConsensusModuleAgent 将快照 RecordingId 写入 RecordingLog
     │ Entry(type=SNAPSHOT, recordingId, leadershipTermId, logPosition)
     ▼
快照完成，旧的日志 Recording 可以被清理（通过 Archive truncate）
```

### 恢复流程

```
节点重启
   │
   ▼
ConsensusModuleAgent.onStart()
   │
   ▼
recordingLog.findLastTermRecordingId() → 停止未完成的录制
   │
   ▼
recoverFromSnapshotAndLog()
   ├── 找最新快照 Entry → Archive.replay(snapshotRecordingId) → 恢复服务状态
   └── 找快照后的日志 Entry → Archive.replay(termRecordingId) → 重放后续消息
   │
   ▼
进入选举（Election），使用恢复后的位置参与投票
```

---

## Ingress / Egress 通道

### Ingress：客户端 → 集群

```
AeronCluster.offer(message)
     │ Publication → 所有节点的 IngressEndpoint
     │ (或 unicast 直接到 Leader)
     ▼
IngressAdapter.onFragment()（所有节点收到）
     │
     ├─ Leader：直接处理 → LogPublisher.appendMessage()
     └─ Follower：重定向到 Leader（发送 redirect 响应）
```

**多播 vs 单播**：
- `AeronCluster` 默认使用多播/MDC 发送到所有节点的 ingress 端口
- 非 Leader 节点会回复重定向，客户端收到后切换为直接连接 Leader
- 这样 Leader 变更时客户端能自动重连

### Egress：集群 → 客户端

```
ConsensusModuleAgent 处理日志事件
     │
     ▼
ServiceProxy.scheduleTimer() / onSessionMessage() 等
     │
     ▼
ClusteredServiceAgent → ClusteredService.onSessionMessage()
     │ 用户调用 ClientSession.offer(response)
     ▼
EgressPublisher.sendEvent()
     │ Publication → 对应 Client 的 responseChannel
     ▼
AeronCluster.pollEgress() 收到响应
```

---

## ClusteredService 集成

### 消息处理链

```
                    ┌──────────────────────────────────┐
                    │         ConsensusModule          │
                    │  LogAdapter.poll(commitPosition) │
                    └──────────────────┬───────────────┘
                                       │ IPC（同一 JVM）
                                       ▼
                    ┌─────────────────────────────────┐
                    │     ClusteredServiceAgent       │
                    │(Consuming ServiceProxy Messages)│
                    └──────────────────┬──────────────┘
                                       │
                                       ▼
                    ┌─────────────────────────────────┐
                    │       ClusteredService          │
                    │  onSessionMessage(session, msg) │ ← 用户实现
                    │  onTimerEvent(correlationId)    │
                    │  onSessionOpen/Close()          │
                    └─────────────────────────────────┘
```

### 关键保证

1. **确定性重放**：`onSessionMessage` 的调用顺序在所有节点完全相同（由 Raft 日志保证）
2. **只读副本**：通过 `commitPosition` 限制，服务只处理已提交的消息
3. **快照一致性**：`onTakeSnapshot` 在所有节点的相同日志位置触发，确保快照一致性

---

## RecordingLog 元数据

### 文件结构（recording.log）

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
│                     Recording ID (8 bytes)                    │
+---------------------------------------------------------------+
│                   Leadership Term ID (8 bytes)                │
+---------------------------------------------------------------+
│              Term Base Log Position (8 bytes)                 │
+---------------------------------------------------------------+
│           Log Position (entry created/committed) (8 bytes)    │
+---------------------------------------------------------------+
│                Timestamp (8 bytes)                            │
+---------------------------------------------------------------+
│              Service ID (when Snapshot) (4 bytes)             │
+---------------------------------------------------------------+
│ R │           Entry Type (Log=0 or Snapshot=1) (4 bytes)      │
+---------------------------------------------------------------+
│              Archive Endpoint (variable)                      │
+---------------------------------------------------------------+
```

### 典型恢复计划（RecoveryPlan）

```
RecordingLog 示例内容：

Entry[0]: TERM      recordingId=1, termId=0, termBase=0,   logPos=5000
Entry[1]: SNAPSHOT  recordingId=2, termId=1, termBase=5000, logPos=7000 (service=0)
Entry[2]: SNAPSHOT  recordingId=3, termId=1, termBase=5000, logPos=7000 (service=1)
Entry[3]: TERM      recordingId=4, termId=1, termBase=5000, logPos=12000

恢复计划：
  最新快照 → Entry[1] + Entry[2]（所有服务的快照）
  快照后日志 → Entry[3]，从 logPos=7000 开始回放到 12000
```

---

## 完整数据流图

### 正常运行（3节点集群）

```
Client
  │ offer(message)
  ▼
Leader Ingress (IngressAdapter)
  │ 认证通过
  ▼
LogPublisher.appendMessage()
  │ ExclusivePublication.offer()
  │
  ├──[IPC]──────────────────────────────► 本地 Archive 录制
  │                                           │ recordingId=X
  │                                           │ appendPosition 推进
  │
  ├──[UDP]──────────────────────────────► Follower-1 Receiver
  │                                           │ 写入 LogBuffer
  │                                           ▼
  │                                       LogAdapter.poll()
  │                                           │
  │                                       AppendPosition 消息
  │◄──────────────────────────────────────────┤
  │                                           │
  ├──[UDP]──────────────────────────────► Follower-2 Receiver
  │                                           │ ...（同 Follower-1）
  │◄──── AppendPosition ──────────────────────┤
  │
  ▼
ConsensusModuleAgent（Leader）
  │ 收集 AppendPosition，计算 quorumPosition
  │ quorumPosition = sorted([F1.pos, F2.pos, Leader.pos])[1]
  │
  ├── commitPosition.setOrdered(quorumPosition)
  │
  └── 每隔 leaderHeartbeatIntervalNs 广播 CommitPosition 消息
              │
              ▼
         Follower-1/2 的 consensusAdapter
              │ notifiedCommitPosition = quorumPosition
              ▼
         LogAdapter.poll(notifiedCommitPosition)
              │
              ▼
         onReplaySessionMessage()
              │
              ▼
         ServiceProxy → ClusteredServiceAgent
              │
              ▼
         ClusteredService.onSessionMessage()
              │
              ▼
         ClientSession.offer(response)
              │
              ▼
         EgressPublisher → Client
```

---

## 配置参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `clusterMembers` | - | 集群成员列表（格式：`id,ingress,consensus,log,catchup,archive`） |
| `clusterMemberId` | - | 本节点 ID |
| `appointedLeaderId` | -1（不指定） | 指定 Leader（用于测试） |
| `leaderHeartbeatTimeoutNs` | 10s | Follower 超过此时间未收到 Leader 消息则触发选举 |
| `leaderHeartbeatIntervalNs` | 200ms | Leader 广播 CommitPosition 的间隔 |
| `sessionTimeoutNs` | 5s | 客户端 Session 超时时间 |
| `startupCanvassTimeoutNs` | 5s | 节点启动时 Canvass 阶段的等待超时 |
| `electionStatusIntervalNs` | 20ms | 选举消息广播间隔 |
| `snapshotIntervalLength` | 不自动 | 触发快照的日志长度阈值 |
| `logFragmentLimit` | 50 | LogAdapter 每次 poll 处理的最大帧数 |
| `ingressFragmentLimit` | 10 | IngressAdapter 每次 poll 处理的最大帧数 |
| `clusterDir` | `cluster` | 集群数据目录（含 recording.log、markFile 等） |
| `consensusChannel` | `aeron:udp?term-length=512k` | 共识通道（节点间选举/心跳） |
| `ingressChannel` | `aeron:udp` | 客户端 Ingress 通道 |
| `egressChannel` | `aeron:udp` | 客户端 Egress 通道 |
| `replicationChannel` | `aeron:udp?endpoint=localhost:0` | Archive 复制通道 |
| `serviceCount` | 1 | 服务数量（每个 ClusteredServiceContainer 对应一个） |

### 关键目录结构

```
<clusterDir>/
├── recording.log          ← RecordingLog（Leadership Terms 和快照元数据）
├── cluster-mark.dat       ← ClusterMarkFile（节点状态标记文件）
├── node.dat               ← NodeStateFile（candidateTermId 持久化）
└── <archiveDir>/
    ├── catalog.dat         ← Archive 录制目录
    ├── 1-0.rec             ← Term recordingId=1, segmentBase=0
    ├── 2-0.rec             ← 快照 recordingId=2
    └── ...
```

---

## 设计亮点总结

### 1. 日志即 Aeron Publication

传统 Raft 需要专用的日志存储 + 单独的网络传输层。Aeron Cluster 将 Raft 日志直接映射为 Aeron Publication：

- **写入**：Leader 调用 `publication.offer()` 一次写入 LogBuffer
- **持久化**：Archive 录制 Publication 流 → 自动持久化到磁盘（segment files）
- **复制**：MDC 自动将日志广播给所有 Follower（一次写入 = N 次复制）
- **追赶**：`Archive.replicate()` 将缺失日志从 Leader Archive 复制到 Follower Archive

### 2. commitPosition 计数器（共享内存）

```
Leader 计算 quorumPosition → 写入 commitPosition Counter（CnC 共享内存）
                                      │
         ConsensusModule ─────────────┘ (同一进程)
         ClusteredServiceAgent 读取 commitPosition
         LogAdapter.poll(commitPosition) 限制消费边界
```

通过共享内存 Counter，ConsensusModule 和 ClusteredService 之间的 commitPosition
同步是**零成本**的（无网络、无锁、只是内存读写）。

### 3. 无状态的 Leader 故障转移

Leader 失效后：
1. Follower 超时 → 触发新选举
2. 新 Leader 从 Archive 录制中恢复自己的日志位置
3. 通过 `RecordingLog` 确定 termBaseLogPosition
4. 通知所有 Follower 新的 `leadershipTermId` 和 `logSessionId`
5. Follower 订阅新 Leader 的 LogPublication，无缝继续

Leader 不需要维护任何关于 Follower 状态的持久存储——Archive 和 RecordingLog 就是全部。