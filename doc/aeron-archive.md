# Aeron Archive 实现详解

## 一、整体架构

Aeron Archive 是 Aeron 的持久化扩展，提供**录制（Recording）**和**回放（Replay）**能力。
它建立在 Aeron 的订阅/发布机制之上，通过独立的 Archive 进程（或嵌入模式）管理消息流的磁盘存储。

```
+---------------------------------------------------------------------------------+
|                         Aeron Archive Architecture                              |
|                                                                                 |
|  +------------------+    Control Channel (UDP/IPC)    +-----------------------+ |
|  |  Client App      | <-----------------------------> |   Archive Process     | |
|  |                  |                                 |                       | |
|  |  AeronArchive    | -- startRecording() ----------> |  +-----------------+  | |
|  |  (Client API)    | -- startReplay() -------------> |  | ArchiveConductor|  | |
|  |                  | <- ControlResponse ------------ |  | (Core Thread)   |  | |
|  +------------------+                                 |  +--------+--------+  | |
|                                                       |           |           | |
|  +------------------+    Data Channel (Subscription)  |  +--------v--------+  | |
|  |  Publisher       | -- Data Stream (LogBuf) ------> |  |     Catalog     |  | |
|  +------------------+                                 |  |   (Metadata)    |  | |
|                                                       |  +-----------------+  | |
|  +------------------+    Replay Channel (Publication) |                       | |
|  |  Subscriber      | <- Data Stream (LogBuf) ------- |  Archive Directory:   | |
|  |  (Replay Cons.)  |                                 |  |- catalog.dat       | |
|  +------------------+                                 |  |- archive.mark      | |
|                                                       |  |- 1-0.rec           | |
|                                                       |  |- 1-16777216.rec    | |
+---------------------------------------------------------------------------------+
```

---

## 二、核心组件

### 2.1 AeronArchive（客户端 API）

客户端通过 `AeronArchive` 与 Archive 进程交互，使用两条 Aeron 通道：

```
AeronArchive 内部通道：

  控制请求通道（Publication）：  客户端 ──► Archive
    channel: aeron:udp?endpoint=localhost:8010
    streamId: 10（CONTROL_STREAM_ID）
    用途：发送 startRecording / startReplay / stopRecording 等命令

  控制响应通道（Subscription）： Archive ──► 客户端
    channel: aeron:udp?endpoint=localhost:8020（响应端口）
    streamId: 20（CONTROL_RESPONSE_STREAM_ID）
    用途：接收 ControlResponse（OK/ERROR）和 RecordingSignal

主要 API：
  startRecording(channel, streamId, sourceLocation)   → 录制指定流
  stopRecording(channel, streamId)                    → 停止录制
  startReplay(recordingId, position, length,           → 开始回放
              replayChannel, replayStreamId)
  listRecordings(fromId, count, consumer)             → 查询录制列表
  truncateRecording(recordingId, position)            → 截断录制
  extendRecording(recordingId, channel, streamId)     → 扩展已有录制
```

### 2.2 ArchiveConductor（核心协调器）

`ArchiveConductor` 是 Archive 的大脑，单线程驱动所有 Session 的生命周期。

```
ArchiveConductor.doWork() 每次迭代：

  1. SessionWorker.doWork()
     └── 遍历所有活跃 Session（Recording / Replay / Control / Listing）
             └── session.doWork()（驱动各 Session 状态机）

  2. 处理 ControlSession 的待处理命令
     └── controlSession.doWork()
             └── ControlRequestDecoder → 分发到对应处理方法

  3. 定期更新 ArchiveMarkFile（心跳，用于故障检测）

  4. 清理 DONE 状态的 Session

命令处理（ControlRequestDecoder 路由）：
  START_RECORDING    → startRecordingSession()   → 创建 RecordingSession
  STOP_RECORDING     → stopRecording()            → abort RecordingSession
  START_REPLAY       → startReplaySession()       → 创建 ReplaySession
  STOP_REPLAY        → stopReplay()               → abort ReplaySession
  LIST_RECORDINGS    → listRecordings()           → 创建 ListRecordingsSession
  EXTEND_RECORDING   → extendRecording()          → 复用已有 recordingId 继续录制
  TRUNCATE_RECORDING → truncateRecording()        → 删除超出位置的 segment 文件
  REPLICATE          → startReplication()         → 创建 ReplicationSession（跨 Archive 复制）
```

### 2.3 Catalog（录制元数据目录）

`Catalog` 是所有录制记录的持久化索引，存储在 `catalog.dat` 文件中（mmap 内存映射）。

```
catalog.dat 文件布局：

  ┌───────────────────────────────────┐
  │         Catalog Header (1KB)      │  版本、计数器、校验和
  ├───────────────────────────────────┤
  │     Recording Descriptor 0 (1KB)  │  每条记录固定 1KB 对齐
  │  ┌─────────────────────────────┐  │
  │  │  Descriptor Header (32B)    │  │  length / state(VALID/DELETED) / checkSum
  │  ├─────────────────────────────┤  │
  │  │  Recording Descriptor       │  │  recordingId、startTimestamp、stopTimestamp
  │  │  (SBE 编码，可变长)           │  │  startPosition、stopPosition、initialTermId
  │  │                             │  │  segmentFileLength、termBufferLength、mtuLength
  │  │                             │  │  sessionId、streamId、strippedChannel、originalChannel
  │  │                             │  │  sourceIdentity
  │  └─────────────────────────────┘  │
  ├───────────────────────────────────┤
  │     Recording Descriptor 1 (1KB)  │
  ├───────────────────────────────────┤
  │             ...                   │
  └───────────────────────────────────┘

CatalogIndex（内存索引）：
  recordingId → catalog.dat 文件偏移
  用于 O(1) 快速查找，进程重启后从 catalog.dat 重建

segment 文件命名规则：
  {recordingId}-{segmentBasePosition}.rec
  例：1-0.rec（recordingId=1，从流位置 0 开始）
      1-16777216.rec（recordingId=1，从位置 16MB 开始）
```

---

## 三、录制（Recording）流程

### 3.1 录制启动流程

```
客户端                     Archive（ArchiveConductor）              Media Driver
   │                               │                                    │
   │── startRecording(channel, ──► │                                    │
   │     streamId, LOCAL) ─────────┤                                    │
   │                               │─── addSubscription(channel) ──────►│
   │                               │◄── subscriptionReady ──────────────│
   │                               │                                    │
   │                               │  image 到达时（availableImageHandler）：
   │                               │─── catalog.addNewRecording() ─────► catalog.dat
   │                               │─── 创建 RecordingSession ──────────►  state=INIT
   │                               │─── 创建 RecordingPos counter ──────► CnC counters
   │                               │                                    │
   │◄── RecordingStarted Signal ───│                                    │
   │    (recordingId, channel,     │                                    │
   │     streamId, sourceIdentity) │                                    │
```

### 3.2 录制核心路径（RECORDING 状态）

```
RecordingSession.doWork()
    │
    └── record()
           │
           ├── Image.blockPoll(recordingWriter, blockLengthLimit)
           │       │
           │       └── RecordingWriter.onBlock(termBuffer, termOffset, length, ...)
           │               │
           │               ├── [无 checksum] byteBuffer = termBuffer.byteBuffer()（零拷贝）
           │               │   [有 checksum] 拷贝到 checksumBuffer → 计算 CRC → byteBuffer
           │               │
           │               ├── FileChannel.write(byteBuffer, segmentOffset)（写磁盘）
           │               │
           │               ├── [forceWrites] FileChannel.force(forceMetadata)（fsync）
           │               │
           │               └── segmentOffset += length
           │                   segmentOffset >= segmentLength? → onFileRollOver()（创建新段文件）
           │
           └── position.setRelease(recordingWriter.position())（更新 RecordingPos 计数器）
```

### 3.3 Segment 文件管理

```
流绝对位置与 Segment 文件的映射关系：

  流位置：  0        16MB      32MB      48MB      64MB
            │         │         │         │         │
  Segment:  [1-0.rec ][1-16MB.rec][1-32MB.rec][1-48MB.rec]...

  segmentLength = termLength × N（默认 N=8，termLength=16MB → segmentLength=128MB）

  segmentBasePosition = (position / segmentLength) * segmentLength
  segmentOffset       = position - segmentBasePosition

  文件内布局（与 LogBuffer Term 格式一致）：
  ┌─────────────┬─────────────┬──── ... ────┐
  │   Term 0    │   Term 1    │   Term N    │
  │  (termLen)  │  (termLen)  │  (termLen)  │
  └─────────────┴─────────────┴──── ... ────┘

  帧格式与 Aeron LogBuffer 完全一致（DATA 帧 + PAD 帧）
  回放时可直接 offerBlock，无需重新构造帧
```

---

## 四、回放（Replay）流程

### 4.1 回放启动流程

```
客户端                      Archive（ArchiveConductor）            Subscriber
   │                                │                                 │
   │── startReplay(recordingId, ──► │                                 │
   │     position, length,          │                                 │
   │     replayChannel,             │                                 │
   │     replayStreamId) ───────────┤                                 │
   │                                │── catalog.wrapDescriptor() ────► 查找录制元数据
   │                                │── 创建 ExclusivePublication ────► replayChannel
   │                                │── 创建 ReplaySession ──────────►   state=INIT
   │                                │                                 │
   │                                │  INIT 阶段：                     │
   │                                │── 打开 segment 文件 ────────────► 磁盘
   │                                │── 等待 Publication 连接 ──────────────────────────►│
   │                                │◄──────────────────────────────────────────────────│
   │◄── OK Response (sessionId) ───│                                  │
```

### 4.2 回放核心路径（REPLAY 状态）

```
ReplaySession.doWork()
    │
    └── replay()
           │
           ├── publication.availableWindow() > 0?（有发送窗口才读磁盘，防止无效 IO）
           │
           ├── readRecording(stopPosition - replayPosition)
           │       └── FileChannel.read(replayBuffer.byteBuffer(), termBaseSegmentOffset + termOffset)
           │           （从 segment 文件读取数据到 replayBuffer 堆外内存）
           │
           ├── 逐帧扫描 replayBuffer：
           │       ├── DATA 帧：校验 checksum → 覆写 sessionId/streamId → batchOffset += alignedLength
           │       └── PAD  帧：记录 paddingFrameLength，break
           │
           ├── offerBlock(replayBuffer, 0, batchOffset)
           │       └── 批量注入 Publication LogBuffer → Sender 发往 Subscriber
           │
           ├── appendPadding(paddingFrameLength - HEADER_LENGTH)
           │       └── 保持 Term 边界对齐
           │
           └── termOffset >= termLength? → nextTerm()（切换 Term 或 segment 文件）
```

### 4.3 Live Replay（追尾回放）

Live Replay 允许客户端在消费历史数据的同时，自动追上正在进行的录制。

```
普通 Replay：
  replayPosition ─────────────────────────► stopPosition（固定）
                                                │
                                               END

Live Replay（startReplay with replayLength = Long.MAX_VALUE / 0）：
  replayPosition ──────────────────────────────────────────────►
                                         ▲
                                         │ limitPosition（RecordingPos counter）
                                         │ 随录制推进动态更新 stopPosition
                                         │
  历史数据回放 ───────────────┬──── 追上录制 ─────────────────────
                            │
                        stopPosition 到达时：
                          notExtended() 检查 limitPosition
                          是否有新数据 → 推进 stopPosition
                          无新数据 → 等待（空转）
```

---

## 五、控制协议（Control Protocol）

客户端与 Archive 之间使用 SBE（Simple Binary Encoding）编码的控制消息。

```
控制消息流（基于 Aeron 通道，非直接 TCP）：

客户端                                          Archive
  │                                                │
  │── Publication(控制请求通道)────────────────►     │
  │                                                │
  │   StartRecordingRequest:                       │
  │   { correlationId, streamId, sourceLocation,   │
  │     channel(string) }                          │
  │                                                │
  │                                                │─ ControlSession.doWork()
  │                                                │   ControlRequestDecoder.onFragment()
  │                                                │   → ArchiveConductor.startRecording()
  │                                                │
  │◄── Subscription(控制响应通道)───────────────     │
  │                                                │
  │   ControlResponse:                             │
  │   { controlSessionId, correlationId,           │
  │     code=OK/ERROR, relevantId=recordingId }    │
  │                                                │
  │   RecordingSignal:                             │
  │   { controlSessionId, correlationId,           │
  │     recordingId, subscriptionId, position,     │
  │     signal=START/STOP/EXTEND/... }             │

控制通道 URI 示例：
  请求：aeron:udp?endpoint=localhost:8010
  响应：aeron:ipc（本地）或 aeron:udp?endpoint=localhost:8020（远程）
```

---

## 六、ReplicationSession（跨 Archive 复制）

`ReplicationSession` 将远程 Archive 的录制数据复制到本地 Archive，支持灾备和数据迁移。

```
源 Archive                          目标 Archive（本地）
    │                                       │
    │◄── startReplay(recordingId) ───────── │（目标 Archive 作为客户端向源发起 replay）
    │                                       │
    │─── 回放流(ExclusivePublication) ────►  │
    │                                       │ ReplicationSession：
    │                                       │   订阅源 Archive 的回放流
    │                                       │   将收到的数据录制到本地 Catalog
    │                                       │
    │                           本地录制数据：
    │                           {replicatedRecordingId}-0.rec
    │                           {replicatedRecordingId}-16MB.rec
    │                           ...

支持 live replication：
  replayLength = Long.MAX_VALUE → 追尾复制（保持与源同步）
```

---

## 七、完整数据流

```
录制路径（Recording Path）：

Publisher                  Media Driver              Archive
  offer()                    LogBuffer                ArchiveConductor
    │                            │                         │
    │── ordered write frame ───► │                         │
    │                            │◄── blockPoll ───────────│
    │                            │                         │
    │                            │── onBlock() ───────────►│
    │                            │                    RecordingWriter
    │                            │                         │
    │                            │              FileChannel.write()
    │                            │                         │
    │                            │                   磁盘 segment 文件
    │                            │                         │
    │                            │◄── position.setRelease()│
    │                            │   (RecordingPos counter)│

回放路径（Replay Path）：

Archive                    Media Driver              Subscriber
ArchiveConductor            LogBuffer                  Image.poll()
    │                            │                         │
    │── FileChannel.read() ──►   │                         │
    │   (segment file)           │                         │
    │                            │                         │
    │── offerBlock() ───────────►│                         │
    │   (replayBuffer)           │◄── poll/blockPoll ──────│
    │                            │                         │
    │                            │── onFragment() ────────►│
    │                            │   (回调到应用层)          │
```

---

## 八、文件目录结构

```
Archive 目录（默认 /dev/shm/aeron-archive/）：

aeron-archive/
├── archive.mark                   # ArchiveMarkFile：心跳 + 版本 + 控制通道 URI
├── catalog.dat                    # Catalog：所有录制的元数据索引（mmap）
│
├── {recordingId}-{basePos}.rec    # Segment 数据文件
│   ├── 1-0.rec                    # recordingId=1，流位置 0 开始
│   ├── 1-134217728.rec            # recordingId=1，流位置 128MB 开始（segmentLength=128MB）
│   ├── 2-0.rec                    # recordingId=2
│   └── ...
│
└── {recordingId}-{basePos}.rec.del  # 待删除的 segment 文件（truncation 时）
```

**Segment 文件命名解析：**

| 组成部分 | 含义 |
|----------|------|
| `recordingId` | Catalog 中分配的唯一录制 ID（递增） |
| `basePos` | 该文件存储的流起始绝对位置（字节） |
| `.rec` | 固定后缀 |

---

## 九、关键配置参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `aeron.archive.dir` | `aeron-archive` | Archive 工作目录 |
| `aeron.archive.control.channel` | `aeron:udp?endpoint=localhost:8010` | 控制请求通道 |
| `aeron.archive.control.stream.id` | `10` | 控制请求流 ID |
| `aeron.archive.local.control.channel` | `aeron:ipc` | 本地控制通道（与 Archive 同进程） |
| `aeron.archive.recording.events.channel` | `aeron:udp?control-mode=dynamic&control=localhost:8012` | 录制事件广播通道 |
| `aeron.archive.segment.file.length` | `128 MB` | 每个 segment 文件大小（必须是 termLength 的倍数） |
| `aeron.archive.file.sync.level` | `0` | fsync 级别：0=不刷、1=数据刷、2=数据+元数据刷 |
| `aeron.archive.file.io.max.length` | `1 MB` | 每次 blockPoll 最大 IO 字节数 |
| `aeron.archive.connect.timeout` | `10s` | Replay Publication 等待 Subscriber 连接的超时 |
| `aeron.archive.max.concurrent.recordings` | `20` | 最大并发录制数 |
| `aeron.archive.max.concurrent.replays` | `20` | 最大并发回放数 |
| `aeron.archive.record.checksum` | `null` | 录制时的帧校验算法（如 `io.aeron.archive.checksum.Crc32c`） |
| `aeron.archive.replay.checksum` | `null` | 回放时的帧校验算法（与录制一致） |

---

## 十、RecordingPos 计数器

`RecordingPos` 是录制进度的实时监控窗口，存储在 Media Driver 的共享内存（Counters 区域）。

```
RecordingPos 计数器用途：
  1. 外部查询：客户端可通过 AeronArchive.getRecordingPosition(recordingId) 查询当前录制位置
  2. Live Replay：ReplaySession 的 limitPosition 直接引用此计数器，实现追尾回放
  3. Cluster 协调：Aeron Cluster 用此值判断日志提交进度

计数器元数据（CounterMetaData）：
  typeId:  RECORDING_POSITION_TYPE_ID
  keyData: recordingId(8B) | sessionId(4B) | streamId(4B) | channel(变长字符串)

查询方式：
  CountersReader counters = aeron.countersReader();
  int counterId = RecordingPos.findCounterIdByRecording(counters, recordingId);
  long position = counters.getCounterValue(counterId);
```
