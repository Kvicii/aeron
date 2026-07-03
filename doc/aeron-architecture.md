# Aeron 架构详解

## 一、整体架构概览

Aeron 是一个**高性能、低延迟**的消息传输库，核心设计理念是：

- **零拷贝**：通过内存映射文件（mmap）在进程间共享 LogBuffer，避免数据拷贝
- **无锁**：关键路径（ExclusivePublication）无 CAS，通过 ordered/volatile 读写保证可见性
- **非阻塞**：所有 API 立即返回，应用层主动轮询（busy-spin + IdleStrategy）
- **背压**：通过 Status Message 闭环，发布方天然感知订阅方的消费能力

```
+-----------------------------------------------------------------------------+
|                              Aeron Architecture                             |
|                                                                             |
|  +------------------+   shared memory     +------------------------------+  |
|  |    Publisher     | <----LogBuffer----> |         Media Driver         |  |
|  |     Process      |                     |  +----------+  +----------+  |  │
|  |                  |                     |  | Conductor|  |  Sender  |  |  |
|  |  Publication     |                     |  | (Admin)  |  | (Thread) |  |  |
|  |  (Write LogBuf)  |                     |  +----------+  +----|-----+  |  |
|  |                  |                     |                     | UDP    |  |
|  |  ClientConductor |<--Ring Buffer---->  |  +----------+  +----v-----+  |  |
|  |  (Cmd/Events)    |                     |  | Receiver |  |CnC File  |  |  |
|  +------------------+                     |  | (Thread) |  |(Counters)|  |  |
|                                           |  +----|-----+  +----------+  |  |
|  +------------------+   shared memory     |       | UDP                  |  |
|  |    Subscriber    | <----LogBuffer----> +------------------------------+  |
|  |     Process      |                              ^                        |
|  |                  |                              |                        |
|  |  Subscription    |         Network (UDP/IPC)    |                        |
|  |  Image           | <--- Status Message (SM) ----+                        |
|  |  (Read LogBuf)   |                                                       |
|  +------------------+                                                       |
+-----------------------------------------------------------------------------+
```

---

## 二、核心组件详解

### 2.1 LogBuffer（日志缓冲区）—— 一切的基础

LogBuffer 是 Aeron 零拷贝传输的核心，本质是一段通过 mmap 在多个进程间共享的内存。

**内存布局**（由 `LogBufferDescriptor` 定义）：

```
┌─────────────────────────────────────┐  ← 0
│            Term Buffer 0            │  termBufferLength（默认 16MB，必须是 2 的幂）
├─────────────────────────────────────┤
│            Term Buffer 1            │  三个 Term 循环使用（ring 结构）
├─────────────────────────────────────┤
│            Term Buffer 2            │
├─────────────────────────────────────┤
│            Log Meta Data            │  元数据：tail counters、activeTermCount、
└─────────────────────────────────────┘  isConnected、MTU、initialTermId 等
```

**Term Buffer 内的帧格式**（由 `DataHeaderFlyweight` 定义）：

```
┌────────────────────────────────────┐
│  Frame Length (4B, ordered W/R)    │  ← 0：非零表示帧就绪，是发布/消费的同步点
├────────────────────────────────────┤
│  Version(1B) │ Flags(1B) │Type(2B) │  ← 4：BEGIN_FRAG=0x80, END_FRAG=0x40
├────────────────────────────────────┤
│          Term Offset (4B)          │  ← 8：帧在 Term 内的起始偏移
├────────────────────────────────────┤
│          Session ID (4B)           │  ← 12：唯一标识一个 Publication 流
├────────────────────────────────────┤
│          Stream ID (4B)            │  ← 16：用户定义的流 ID
├────────────────────────────────────┤
│           Term ID (4B)             │  ← 20：当前所在 Term 的编号
├────────────────────────────────────┤
│        Reserved Value (8B)         │  ← 24：用户自定义保留字段
├────────────────────────────────────┤
│                                    │
│         Payload（用户数据）          │  ← 32：HEADER_LENGTH = 32 字节
│                                    │
└────────────────────────────────────┘
```

**流位置（Position）计算**：

```
position = termBeginPosition + termOffset

其中：
  termBeginPosition = termId * termBufferLength（某 Term 在流中的起始绝对位置）
  termOffset        = 帧在 Term 内的字节偏移

Term 分区下标（activePartitionIndex）：
  index = termCount % PARTITION_COUNT    // PARTITION_COUNT = 3

快速计算（位运算）：
  positionBitsToShift = log2(termBufferLength)
  termIndex = (int)(position >>> positionBitsToShift) % 3
  termOffset = (int)(position & termLengthMask)       // termLengthMask = termLength - 1
```

---

### 2.2 Publication（发布者）

Publication 是应用层写消息的入口，**只操作本地共享内存，不直接接触网络**。

**类继承体系**：

```
Publication（抽象基类）
├── 公共字段：positionLimit、termBuffers、logMetaDataBuffer
├── 公共方法：offer() 模板、backPressureStatus()
│
├── ConcurrentPublication（多线程安全）
│     └── 使用 CAS 原子操作争抢 tail counter
│         适合多个线程共用同一 Publication
│
└── ExclusivePublication（单线程独占）
      └── 本地维护 termOffset / termId / activePartitionIndex
          无 CAS，性能最优
          适合每线程独立 Publication 的模式
```

**ExclusivePublication.offer() 完整写入流程**：

```
offer(buffer, offset, length)
    │
    ├─ 1. isClosed? → 返回 CLOSED
    │
    ├─ 2. position = termBeginPosition + termOffset
    │       position >= positionLimit? → 返回 BACK_PRESSURED 或 NOT_CONNECTED
    │
    ├─ 3. length <= maxPayloadLength?
    │       ├─ YES → appendUnfragmentedMessage()（单帧写入）
    │       └─ NO  → appendFragmentedMessage()（多帧分片写入）
    │
    └─ 4. newPosition(result)
            ├─ result > 0 → termOffset = result，返回新流位置（成功）
            └─ result <= 0 → rotateTerm()，返回 ADMIN_ACTION（立刻重试）

appendUnfragmentedMessage() 内部步骤：
  ① 计算 alignedLength = align(length + HEADER_LENGTH, FRAME_ALIGNMENT)
  ② 预推进 tail：logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, newOffset))
  ③ newOffset > termLength? → handleEndOfLog()（写 Padding，返回 -1）
  ④ headerWriter.write()（写帧头：version/flags/type/sessionId/streamId/termId）
  ⑤ termBuffer.putBytes()（拷贝 payload 到共享内存）
  ⑥ frameLengthOrdered()（ordered 写帧长 ← 关键发布信号！）
```

**offer() 返回值语义**：

| 返回值                          | 含义              | 应对策略                       |
|------------------------------|-----------------|----------------------------|
| `> 0`                        | 成功，值为新的流绝对位置    | 继续发送                       |
| `NOT_CONNECTED (-1)`         | 无活跃 Subscriber  | 等待或检查订阅方                   |
| `BACK_PRESSURED (-2)`        | Subscriber 消费过慢 | 让出 CPU，等待 positionLimit 推进 |
| `ADMIN_ACTION (-3)`          | Term 轮转中        | 立刻重试（通常下次即成功）              |
| `CLOSED (-4)`                | Publication 已关闭 | 不可再使用                      |
| `MAX_POSITION_EXCEEDED (-5)` | 流位置溢出           | 关闭并重建 Publication          |

**分片写入规则**（消息 > maxPayloadLength 时）：

```
原始消息（2.5 × maxPayloadLength）拆分为 3 个 fragment：

Fragment 1: flags = BEGIN_FRAG (0x80)
Fragment 2: flags = 0x00
Fragment 3: flags = END_FRAG  (0x40)

接收端通过 FragmentAssembler 按 BEGIN/END 标志重组完整消息。
```

**Term 轮转（rotateTerm）**：

```
3 个 Term 分区循环使用，当前 Term 写满后触发轮转：

  Term 0 [写满] → Term 1 [写满] → Term 2 [写满] → Term 0 [复用] → ...

rotateTerm() 执行：
  1. activePartitionIndex = (index + 1) % 3
  2. termOffset = 0，termId++，termBeginPosition += termBufferLength
  3. initialiseTailWithTermId()  ← 初始化新 Term 的 tail counter
  4. activeTermCountOrdered()    ← ordered 写，Sender 据此感知轮转
  5. 旧 Term 末尾写 Padding 帧   ← Sender 扫描到 Padding 即跳到新 Term
```

---

### 2.3 Subscription & Image（订阅者）

**Subscription 与 Image 的关系**：

```
Subscription（1 个，对应 channel + streamId）
    │
    ├── Image（对应 Publisher A，sessionId=1001）
    │       ├── subscriberPosition（共享内存计数器，Driver 据此计算接收窗口）
    │       └── LogBuffer A（mmap 映射，零拷贝读取）
    │
    ├── Image（对应 Publisher B，sessionId=1002）
    │       ├── subscriberPosition
    │       └── LogBuffer B
    │
    └── Image（对应 Publisher C，sessionId=1003）
            ├── subscriberPosition
            └── LogBuffer C

同一 channel + streamId 下，每个不同 sessionId 的 Publisher 对应一个独立 Image。
images 数组用 volatile 修饰，Driver 线程可安全地增/删（copy-on-write 语义）。
```

**Subscription.poll() 轮询逻辑**：

```
poll(fragmentHandler, fragmentLimit)
    │
    ├─ 快照 images 数组（避免轮询中 Driver 线程替换引用）
    │
    ├─ round-robin 起始下标（每次从上次结束位置继续，保证公平消费）
    │
    ├─ 从 startingIndex → length：image[i].poll(handler, remaining)
    └─ 从 0 → startingIndex：image[i].poll(handler, remaining)  // 完成环形轮询
```

**Image.poll() 读取流程**：

```
Image.poll(fragmentHandler, fragmentLimit)
    │
    ├─ 1. initialPosition = subscriberPosition.get()（当前消费位置）
    ├─ 2. offset = (int)(position & termLengthMask)（Term 内字节偏移）
    ├─ 3. termBuffer = termBuffers[indexByPosition(position)]（选 Term 分区）
    │
    └─ 循环读帧（至多 fragmentLimit 帧）：
         ├─ frameLength = frameLengthVolatile(termBuffer, offset)
         │       └─ 0 → break（帧未就绪，Publisher 还未 ordered 写入）
         ├─ isPaddingFrame? → 跳过（Term 末尾填充，无有效数据）
         ├─ fragmentHandler.onFragment(termBuffer, payloadOffset, payloadLen, header)
         └─ [finally] subscriberPosition.setRelease(newPosition)
                           └─ 通知 Driver 消费进度，驱动流量控制窗口推进
```

**controlledPoll() 的 Action 语义**：

| Action     | 含义                           |
|------------|------------------------------|
| `CONTINUE` | 继续处理下一帧（默认）                  |
| `ABORT`    | 回退当前帧，下次 poll 重新处理           |
| `BREAK`    | 接受当前帧，停止本轮 poll              |
| `COMMIT`   | 立即刷新 subscriberPosition，然后继续 |

---

### 2.4 Media Driver（媒体驱动）

Media Driver 是独立进程（或嵌入模式），内部包含三个 Agent（线程）。

**线程模型**：

```
+------------------------------------------------------------+
|                        Media Driver                        |
|                                                            |
|  +-----------------+  +---------------+  +--------------+  |
|  | DriverConductor |  |    Sender     |  |   Receiver   |  |
|  |  (Admin Thread) |  | (Send Thread) |  | (Recv Thread)|  |
|  |                 |  |               |  |              |  |
|  | * Client Cmds   |  | * Scan LogBuf |  | * Recv UDP   |  |
|  | * Manage Pub/Sub|  | * UDP Send    |  | * Write LogB |  |
|  | * Image Liveness|  | * Read SM     |  | * Send SM    |  |
|  | * Update Limits |  | * NAK Retrans |  | * Handle NAK |  |
|  | * Timeouts      |  | * DNS Resolve |  | * RTT Measure|  |
|  +--------|--------+  +-------|-------+  +------|-------+  |
|           |                   |                 |          |
|           |   Command Queues (Ring Buffers)     |          |
|           +-------------------|-----------------+          |
+-------------------------------|----------------------------+
```

**线程模式（ThreadingMode）**：

| 模式               | 描述                                  | 适用场景         |
|------------------|-------------------------------------|--------------|
| `DEDICATED`      | Conductor / Sender / Receiver 各独立线程 | 生产环境，最低延迟    |
| `SHARED`         | 三者共用一个线程                            | 资源受限或测试环境    |
| `SHARED_NETWORK` | Sender + Receiver 共用，Conductor 独立   | 中等负载         |
| `INVOKER`        | 嵌入应用线程，手动调用 doWork()                | 单线程应用，完全控制调度 |

---

### 2.5 DriverConductor（管理协调者）

```
客户端命令（通过 CnC Ring Buffer）
    │
    ▼
ClientCommandAdapter.doWork()
    ├── addPublication()
    │     → 创建 NetworkPublication / IpcPublication
    │     → 分配 LogBuffer（mmap 文件）
    │     → 通过命令队列通知 Sender 注册
    │
    ├── addSubscription()
    │     → 创建 SubscriptionLink
    │     → 通知 Receiver 注册到 DataPacketDispatcher
    │
    ├── removePublication()
    │     → 引用计数 -1，归零时关闭并释放 LogBuffer
    │
    └── removeSubscription()
          → 通知 Receiver 注销，触发 unavailableImageHandler

Driver → 客户端事件（通过 Broadcast Buffer）
    ├── onPublicationReady()    → 通知客户端 LogBuffer mmap 路径
    ├── onSubscriptionReady()   → 通知客户端订阅已注册
    ├── onImageReady()          → 新 Image 可用（触发 availableImageHandler）
    └── onImageUnavailable()    → Image 下线（触发 unavailableImageHandler）

positionLimit 管理（背压核心）：
    Receiver 构造 SM（携带 receiverWindowLength）
        → Sender 收到后计算 newLimit = consumedPos + windowLength
        → DriverConductor 写入共享内存的 positionLimit counter
        → Publication.positionLimit.getVolatile() 读到新值
        → offer() 解除背压
```

---

### 2.6 Sender（发送线程）

```
Sender.doWork() 每次迭代：

    ├─ 1. 更新 cachedNanoClock（避免频繁 System.nanoTime() 调用）
    │      + dutyCycleTracker 监控工作循环延迟
    │
    ├─ 2. 命令队列排空
    │      ├── onNewNetworkPublication()    → 加入 networkPublications[]
    │      ├── onRemoveNetworkPublication() → 从数组移除，注销发送注册
    │      └── onAddDestination()           → MDC 多播目标管理
    │
    ├─ 3. doSend()（核心发送循环）
    │      └── round-robin 遍历 networkPublications[]
    │              └── publication.send(nowNs)
    │                      └── TermScanner.scanForAvailability()
    │                              └── 找到 frameLength > 0 的连续帧序列
    │                                      └── sendChannelEndpoint.sendTo(buffer, address)
    │
    ├─ 4. 满足以下任一条件时轮询控制通道：
    │      ├── bytesSent == 0（空闲，主动检查）
    │      ├── dutyCycleCounter >= dutyCycleRatio（sendToStatusMessagePollRatio）
    │      ├── 距上次控制轮询超过 statusMessageTimeout / 2
    │      └── 出现 shortSend（发送缓冲区满）
    │
    ├─ 5. controlTransportPoller.pollTransports()
    │      └── 读取 Subscriber 的 Status Message 和 NAK
    │              ├── SM → 更新 senderLimit（positionLimit 发送侧视图）
    │              └── NAK → RetransmitHandler.onNak() → 重传丢失帧
    │
    └─ 6. DNS 重解析检查（reResolution）
```

---

### 2.7 Receiver（接收线程）

```
Receiver.doWork() 每次迭代：

    ├─ 1. 更新 cachedNanoClock + dutyCycleTracker
    │
    ├─ 2. 命令队列排空
    │      ├── onNewPublicationImage()              → 加入 publicationImages[]，注册到 dispatcher
    │      ├── onAddSubscription()                  → dispatcher.addSubscription()
    │      └── onRegisterReceiveChannelEndpoint()   → 注册到 dataTransportPoller
    │
    ├─ 3. dataTransportPoller.pollTransports()（核心接收循环）
    │      └── NIO Selector 轮询 UDP socket
    │              └── 收到数据帧
    │                      └── DataPacketDispatcher.onDataPacket()
    │                              └── 按 sessionId + streamId 路由
    │                                      └── PublicationImage.insertPacket()
    │                                              └── TermRebuilder 写入 LogBuffer
    │
    ├─ 4. 遍历 publicationImages[]
    │      ├── isConnected(nowNs)?（imageLivenessTimeout 内收到过数据）
    │      │       否 → 从数组移除，通知 Conductor（触发 unavailableImageHandler）
    │      │
    │      ├── sendPendingStatusMessage()
    │      │       └── 向发送方回送 SM：
    │      │             consumedPosition    = min(所有 subscriberPosition)
    │      │             receiverWindowLength = congestionControl 计算值
    │      │           Sender 收到后：positionLimit = consumedPos + windowLength
    │      │
    │      ├── processPendingLoss()
    │      │       └── LossDetector 检测 gap → 发送 NAK → Sender 重传
    │      │
    │      └── initiateAnyRttMeasurements()
    │              └── 发送 RTT Measurement 帧，测量往返延迟，用于动态调窗
    │
    ├─ 5. checkPendingSetupMessages()
    │      └── 连接建立阶段：等待 Sender 的 Setup 帧，超时后重发 SM 触发
    │
    └─ 6. DNS 重解析检查
```

---

### 2.8 流量控制（背压）完整闭环

```
背压反馈链路：

① Subscriber 消费慢，subscriberPosition 不推进
        ↓
② Receiver 构造 Status Message：
     consumedPosition    = min(所有 Image 的 subscriberPosition)
     receiverWindowLength = congestionControl.onTrackRebuild(...)
        ↓
③ Status Message 通过 UDP 发往发送方
        ↓
④ Sender 收到 SM，计算新限制：
     newLimit = consumedPosition + receiverWindowLength
     更新 senderLimit（共享内存 positionLimit counter）
        ↓
⑤ Publication.positionLimit.getVolatile() 读到 newLimit
        ↓
⑥ position(当前写位置) < newLimit?
     NO  → offer() 返回 BACK_PRESSURED，应用层 IdleStrategy.idle()
     YES → 正常写入，继续发送
        ↓
⑦ Subscriber 消费消息，subscriberPosition 推进
        ↓
⑧ 回到步骤 ①，窗口打开，循环推进
```

---

### 2.9 CnC（Command and Control）文件

Driver 与客户端之间的进程间通信通道，基于共享内存的 Ring Buffer。

**文件布局**（`cnc.dat`）：

```
┌────────────────────────────────────┐
│          CnC 版本，元数据            │
├────────────────────────────────────┤
│   To Driver Ring Buffer            │  客户端 → Driver 命令通道
│   (ManyToOneRingBuffer)            │  addPublication / addSubscription 等
├────────────────────────────────────┤
│   To Clients Broadcast Buffer      │  Driver → 客户端事件通道
│   (BroadcastTransmitter)           │  publicationReady / imageReady 等
├────────────────────────────────────┤
│   Counters Meta Data               │  计数器元数据（名称、类型）
├────────────────────────────────────┤
│   Counters Values Buffer           │  计数器值（positionLimit 等）
├────────────────────────────────────┤
│   Error Log Buffer                 │  Driver 错误日志
└────────────────────────────────────┘
```

**重要计数器**：

| 计数器                              | 方向                   | 作用                        |
|----------------------------------|----------------------|---------------------------|
| `PublisherLimit` (positionLimit) | Driver → Publication | 控制 Publication 写入上限（背压边界） |
| `SenderPosition`                 | Driver 内部            | Sender 已发送到的流位置           |
| `ReceiverHighWaterMark`          | Driver 内部            | Receiver 收到的最高流位置         |
| `SubscriberPosition`             | Image → Driver       | Image 消费到的位置，最慢者决定窗口      |

---

## 三、关键设计模式

### 3.1 缓存行填充（False Sharing 防护）

Aeron 中大量使用 padding 字节，将热字段隔离在独立的 64 字节缓存行：

```java
// 模式：LhsPadding（64B）+ HotFields + RhsPadding（64B）
// 应用于：Sender、Subscription、ExclusivePublication 等

class LhsPadding {
    byte p000, p001, ...,p063;   // 前 64 字节：确保热字段不与前面的字段共享缓存行
}

class HotFields extends LhsPadding {
    long hotField1;               // 高频读写字段，独占缓存行
    int hotField2;
}

class RhsPadding extends HotFields {
    byte p064, p065, ...,p127;   // 后 64 字节：确保热字段不与后面的字段共享缓存行
}
```

### 3.2 ordered 写 / volatile 读同步协议

帧长字段是 Publisher 与 Sender/Subscriber 之间的**唯一同步点**：

```
Publisher 线程（写）：              Sender / Subscriber 线程（读）：

putBytes(header)    普通写          volatile 读 frameLength
putBytes(payload)   普通写              │
putLong(reserved)   普通写          if frameLength > 0:
                                        // store-store barrier 保证上方写操作
frameLengthOrdered() ←── 同步点 ───►    // 在此 load-load barrier 之前对读方可见
（store-store barrier）                  处理帧内容（header、payload 均已可见）
```

### 3.3 Term 3 分区环形轮转

```
写满顺序：Term 0 → Term 1 → Term 2 → Term 0（复用）→ ...

为何是 3 个分区而非 2 个？
  - Term N   正在被 Publisher 写入
  - Term N-1 正在被 Sender 扫描发送（可能滞后于 Publisher）
  - Term N-2 Buffer，防止 Sender 还未发完时 Publisher 已绕回覆盖

activeTermCount 的作用：
  - Publisher 在 rotateTerm() 时 ordered 写入 activeTermCount++
  - Sender/Conductor 通过 volatile 读 activeTermCount 感知轮转
  - 确保 Sender 在新 Term 就绪后才切换扫描位置
```

### 3.4 IPC vs 网络传输

| 特性           | IPC（同机进程间）`aeron:ipc`                    | 网络 UDP `aeron:udp?endpoint=host:port`                                 |
|--------------|------------------------------------------|-----------------------------------------------------------------------|
| LogBuffer 位置 | 共享内存（无需 Sender/Receiver）                 | 发布方本地写，接收方另有副本                                                        |
| 数据路径         | Publication → LogBuffer → Image（直接 mmap） | Publication → LogBuffer → Sender → UDP → Receiver → LogBuffer → Image |
| 延迟量级         | 百纳秒级                                     | 微秒级（局域网）                                                              |
| 流量控制         | subscriberPosition 直接反馈                  | 通过 Status Message UDP 闭环                                              |
| 零拷贝          | 完全零拷贝                                    | 发送端零拷贝，接收端需网络栈拷贝                                                      |

---

## 四、完整数据流全景

```
应用层写                    Driver（Sender）        网络        Driver（Receiver）        应用层读
────────────────────────────────────────────────────────────────────────────────────────────

Publication                 Sender                                  Receiver             Subscription
  offer()                   doWork()                                doWork()               poll()
    │                          │                                       │                     │
    │  1. ordered 写帧长        │  2. volatile 读帧长                    │                     │  6.  volatile 读帧长
    ▼                          ▼                                       ▼                     ▼
 LogBuffer A ──(mmap)──► LogBuffer A                          LogBuffer B ──(mmap)──► LogBuffer B
 (发布方本地)              (Driver读)                           (Driver写)               (订阅方本地)
                               │                                       ▲
                               │    3. UDP send数据帧                   │
                               └───────────────────────────────────────┘

                               ◄──────── 4. Status Message（SM）────────
                               （Receiver → Sender，携带 consumedPos + windowLength）

                               5. Sender 根据 SM 更新 positionLimit
                                  DriverConductor 写入共享内存 counter
                                  Publication.positionLimit.getVolatile() 感知
                                  → 背压解除或施加
```

---

## 五、关键配置参数

| 参数                                        | 默认值                     | 说明                                      |
|-------------------------------------------|-------------------------|-----------------------------------------|
| `aeron.term.buffer.length`                | 16 MB                   | Term 分区大小，必须是 2 的幂。影响最大流位置和内存占用         |
| `aeron.mtu.length`                        | 1408 B                  | 最大传输单元。超过此长度的消息自动分片                     |
| `aeron.rcv.initial.window.length`         | 128 KB                  | 初始接收窗口，影响吞吐量上限                          |
| `aeron.status.message.timeout`            | 200 ms                  | SM 发送最大间隔（Receiver → Sender）            |
| `aeron.image.liveness.timeout`            | 10 s                    | Image 活跃超时，超时后移除 Image                  |
| `aeron.publication.unblock.timeout`       | 15 s                    | tryClaim 持有超时后 Driver 自动解锁              |
| `aeron.send.to.status.message.poll.ratio` | 4                       | 每发送 N 帧后轮询一次控制通道                        |
| `aeron.threading.mode`                    | `DEDICATED`             | Driver 线程模式（DEDICATED/SHARED/INVOKER 等） |
| `aeron.dir`                               | `/dev/shm/aeron-<user>` | Driver 工作目录（CnC 文件、LogBuffer 文件存放位置）    |
