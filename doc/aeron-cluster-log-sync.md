# Aeron Cluster 日志同步与回放流程

本文串联散落在多个类里的日志同步/回放链路。单个类的注释解释"这段代码在做什么"，
本文解释"它属于哪条流程、上下游是谁"。

基准版本：1.52.2。

---

## 0. 先分清三个位置与两个任期

读这条链路最大的障碍是位置概念混淆。全篇统一用这三个名字：

| 名称 | 含义 | 谁推进 |
|---|---|---|
| `appendPosition` | 本地日志**已持久化**（Archive 已录制）到哪 | 本节点的 Archive |
| `logPosition` | 本地状态机**已消费**到哪（即 commitPosition 计数器） | 本节点的服务 |
| `notifiedCommitPosition` | leader 告知的**多数派已提交**到哪 | leader 广播 |

正常有 `logPosition ≤ appendPosition`。两者之差是"已落盘未执行"的尾巴，需要**重放**补上；
而 `appendPosition` 超出 commit 的部分属于未确认日志，与新 leader 冲突时会被**截断**。

任期也有两个：`leadershipTermId` 是当前已确立的任期，`logLeadershipTermId` 是本地日志
最后所属的任期。落后节点后者小于前者。

---

## 1. 四条流程一览

| 流程 | 触发场景 | 方向 | 载体 |
|---|---|---|---|
| A. Archive 复制 | follower 缺**整段历史日志** | 拉 | `RecordingReplication` |
| B. 定向 replay | follower 落后**当前任期的 live 日志** | 推 | leader 的 `archive.startReplay` |
| C. 本地重放 | 落盘了但状态机没执行 | 本地 | `LogReplay` |
| D. 启动恢复 | 进程重启 | 本地 | `RecoveryState` + 快照 |

A 与 B 常连着发生：先用 A 把历史补齐，再用 B 追上实时流。C 夹在中间——每次补完日志
都要重放给状态机。D 是冷启动时的入口。

---

## 2. 流程 A：Archive 复制（follower 主动拉）

**这是 Aeron 与 Raft 论文差异最大的地方。** 论文里 leader 用 AppendEntries 逐条推日志，
冲突时反复回退探测；Aeron 则让 follower 主动拉——日志本来就是 Archive 里的一段录制，
复制它是 Archive 现成的能力，共识层几乎不写代码。

```
Election.onNewLeadershipTerm
    发现 appendPosition < leader 的 termBaseLogPosition
        ↓
状态转 FOLLOWER_LOG_REPLICATION
        ↓
Election.followerLogReplication  ──► ConsensusModuleAgent.newLogReplication
        ↓                                      ↓
   每轮 poll 进度                        RecordingReplication
   上报 appendPosition 给 leader        （archive.replicate 从 leader 的 Archive 拉）
        ↓
   拉完 && notifiedCommitPosition ≥ appendPosition
        ↓
   updateRecordingLogForReplication → 回 CANVASS 重新摸底
```

**关键点**

- 拉取区间由 `NewLeadershipTerm` 携带的 `next*` 三元组精确划定，不是"拉到最新"。
- 完成条件是两个：复制结束 **且** 已确认这段被多数派提交。只拉到本地不够——
  可能拉到了 leader 自己都还没提交的分叉。见 `Election.followerLogReplication`。
- `RecordingReplication` 自身只是看门狗，不搬数据；搬运由 Archive 异步完成。
  它靠 Archive 信号（EXTEND/SYNC/REPLICATE_END/STOP）与录制位置计数器判断进展，
  卡住不动就超时放弃本轮选举。

---

## 3. 流程 B：定向 replay（leader 推给单个 follower）

follower 的历史日志补齐了，但当前任期的 live 日志还在源源不断产生，它得追上去。

```
follower                                    leader
────────                                    ──────
FOLLOWER_CATCHUP_INIT
  建 logSubscription
  挂 catchup destination
  sendCatchupPosition(catchupEndpoint) ──►  ConsensusModuleAgent.onCatchupPosition
                                              archive.startReplay(logRecordingId,
                                                  logPosition, MAX_VALUE, catchupChannel)
                                              记 catchupReplaySessionId
        ◄─────────────────── 定向 replay 流 ───────────────────
FOLLOWER_CATCHUP_AWAIT
  按 logSessionId 认领 Image
        ↓
FOLLOWER_CATCHUP
  ConsensusModuleAgent.catchupPoll        ◄── 每轮上报位置（带 CATCHUP 标志）
  快追平时 addLiveLogDestination              ↓
  （两条流重叠一段）                       trackCatchupCompletion
        ↓                                    follower 追上 logPublisher.position
  追平 → FOLLOWER_LOG_INIT                    → stopReplay + stopCatchup
```

**关键点**

- `catchupEndpoint` 配 `:0` 端口时（推荐，避免冲突）真实端口由驱动分配，
  follower 必须等订阅解析出 `resolvedEndpoint` 后把真实端口拼回去再上报，
  否则 leader 无处投递。见 `Election.followerCatchupInit`。
- catchup 通道设 `linger=0` 与 `eos=false`：这是临时流，结束时**不能**发 EOS，
  否则会把 follower 的 Image 关掉——它随后还要无缝切到 live 日志。
- "无缝"靠 `isCatchupNearLive` 时提前挂上 live destination 实现：让两条流有一段重叠，
  切换时不丢帧也不断流（即 Archive 的 ReplayMerge 思路）。
- 拆除是两步：leader 关 replay 会话 + 通知 follower 摘 destination，任一失败下轮重试。

---

## 4. 流程 C：本地重放

补完日志只是落了盘，状态机还没执行。`LogReplay` 负责把 `[logPosition, appendPosition)`
这段重新喂给共识模块与各服务。

```
LEADER_REPLAY / FOLLOWER_REPLAY
        ↓
ConsensusModuleAgent.newLogReplay(logPosition, 终点)
        ↓
LogReplay：archive.startReplay 成一条普通 Aeron 流
        ↓
LogAdapter 消费  ←── 与实时日志走**完全相同**的代码路径
```

**关键点**

- 重放与实时共用 `LogAdapter`，这是"重放结果与当初实时执行结果一致"的保证。
- **leader 与 follower 的终点不同**：
  - leader 重放到 `appendPosition`（它的日志就是真理）；
  - follower 重放到 `min(appendPosition, notifiedCommitPosition)`——
    **绝不重放未提交日志**，那部分可能属于会被截断的分叉，执行了就回不去了。
    见 `Election.followerReplay`。
- 由此派生两个前置分支：还没收到任何 commit 通知时只上报位置继续等；
  本地已消费位置反而不小于 commit 位置时说明状态不一致，回 CANVASS 重新摸底。

---

## 5. 流程 D：启动恢复

```
ConsensusModuleAgent 启动
        ↓
RecordingLog.createRecoveryPlan(archive, serviceCount, ...)
   倒扫条目找：最近一份完整快照 + 最近一条有效任期的录制
        ↓
   RecoveryPlan{ snapshots, log, appendedLogPosition, committedLogPosition }
        ↓
ConsensusModuleAgent.recoverFromSnapshotAndLog
   加载共识模块自己的快照（ConsensusModuleSnapshotAdapter）
   发布 RecoveryState 计数器（共享内存）
        ↓                    ↓
        │          ClusteredServiceAgent.recoverState
        │             awaitRecoveryCounter → 读 logPosition / 任期 / 各服务的 snapshotRecordingId
        │             loadSnapshot(该服务自己那份)
        ↓                    ↓
   随后进入选举，按流程 C 重放快照之后的日志尾巴
```

**关键点**

- 共识模块与服务容器是**两个进程/线程**，靠 `RecoveryState` 这个共享内存计数器传递恢复参数，
  不走消息。服务侧轮询等它出现（`awaitRecoveryCounter`）。
- 一次快照是**一组**录制：共识模块一份（serviceId = -1）+ 每个服务各一份，
  共享同一 leadershipTermId 与 logPosition。缺一份则整组不可用——
  `RecordingLog.addSnapshots` 会校验完整性。
- 快照条目在 recording log 里按"共识模块条目排在整组最后"排序，于是倒扫先遇到它，
  再用 `i - (serviceId + 1)` 直接定位任一服务的条目。这个排序约定见 `RecordingLog.ENTRY_COMPARATOR`。
- 恢复的完整性有两层保护：快照流内的 BEGIN/END 标记，以及上述"共识模块条目最后写"的约定。

---

## 6. 附：快照的跨机复制

上面四条是节点自身的日志链路。另有两条把**快照**从别处搬过来的路径，
二者都建立在 `MultipleRecordingReplication`（串行复制多份录制）之上：

| 类 | 场景 | 容错策略 |
|---|---|---|
| `SnapshotReplication` | 备份节点从源集群拉快照 | 单一来源，失败即失败 |
| `StandbySnapshotReplicator` | standby 节点拉存在别的机器上的快照 | 多 endpoint 候选，失败换下一个 |

**共同的关键点**：复制只搬录制内容，而 `Snapshot` 条目里除 recordingId 外还有
leadershipTermId / logPosition / serviceId 等元数据。这些必须**原样保留**，
只把 recordingId 换成本地新分配的那个。否则本地 recording log 的条目会指向源集群的 id，
恢复时必然错位。

`MultipleRecordingReplication` 串行而非并行拉取：并发只会互相抢带宽，总时长不变却让
每份都变慢，且重试粒度难控。完成判据是 `hasSynced` 而非 `hasReplicationEnded`——
后者只表示会话结束，可能是超时或出错。

---

## 7. 一张图收尾

```
                    ┌─────────────────────────────────────────┐
   冷启动 ────────► │ D. createRecoveryPlan → 加载快照        │
                    └──────────────┬──────────────────────────┘
                                   ↓
                            ┌──────────────┐
                            │   选举开始   │
                            └──────┬───────┘
                                   ↓
              日志缺整段？ ──是──► A. Archive 复制（拉）
                   │                      ↓
                   否                 回 CANVASS
                   ↓
              C. 本地重放（补状态机）
                   ↓
              落后 live 日志？ ──是──► B. 定向 replay（推）+ 接 live 流
                   │
                   否
                   ↓
              FOLLOWER_READY / LEADER_READY → 正常服务
```
