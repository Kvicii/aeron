/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aeron.driver;

import io.aeron.Aeron;
import io.aeron.CommonContext;
import io.aeron.driver.buffer.RawLog;
import io.aeron.driver.media.SendChannelEndpoint;
import io.aeron.driver.status.SystemCounters;
import io.aeron.logbuffer.FrameDescriptor;
import io.aeron.logbuffer.LogBufferDescriptor;
import io.aeron.logbuffer.LogBufferUnblocker;
import io.aeron.protocol.DataHeaderFlyweight;
import io.aeron.protocol.ErrorFlyweight;
import io.aeron.protocol.RttMeasurementFlyweight;
import io.aeron.protocol.SetupFlyweight;
import io.aeron.protocol.StatusMessageFlyweight;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;
import org.agrona.collections.ArrayListUtil;
import org.agrona.collections.ArrayUtil;
import org.agrona.concurrent.CachedNanoClock;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.Position;
import org.agrona.concurrent.status.ReadablePosition;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;

import static io.aeron.driver.Configuration.PUBLICATION_HEARTBEAT_TIMEOUT_NS;
import static io.aeron.driver.Configuration.PUBLICATION_SETUP_TIMEOUT_NS;
import static io.aeron.driver.status.SystemCounterDescriptor.HEARTBEATS_SENT;
import static io.aeron.driver.status.SystemCounterDescriptor.RETRANSMITS_SENT;
import static io.aeron.driver.status.SystemCounterDescriptor.RETRANSMITTED_BYTES;
import static io.aeron.driver.status.SystemCounterDescriptor.SENDER_FLOW_CONTROL_LIMITS;
import static io.aeron.driver.status.SystemCounterDescriptor.SHORT_SENDS;
import static io.aeron.driver.status.SystemCounterDescriptor.UNBLOCKED_PUBLICATIONS;
import static io.aeron.driver.status.SystemCounterDescriptor.PUBLICATIONS_REVOKED;
import static io.aeron.logbuffer.LogBufferDescriptor.activeTermCount;
import static io.aeron.logbuffer.LogBufferDescriptor.computePosition;
import static io.aeron.logbuffer.LogBufferDescriptor.computeTermIdFromPosition;
import static io.aeron.logbuffer.LogBufferDescriptor.endOfStreamPosition;
import static io.aeron.logbuffer.LogBufferDescriptor.indexByPosition;
import static io.aeron.logbuffer.LogBufferDescriptor.rawTailVolatile;
import static io.aeron.logbuffer.LogBufferDescriptor.termId;
import static io.aeron.logbuffer.LogBufferDescriptor.termOffset;
import static io.aeron.logbuffer.TermScanner.available;
import static io.aeron.logbuffer.TermScanner.padding;
import static io.aeron.logbuffer.TermScanner.scanForAvailability;
import static io.aeron.protocol.DataHeaderFlyweight.BEGIN_AND_END_FLAGS;
import static io.aeron.protocol.DataHeaderFlyweight.BEGIN_END_AND_EOS_FLAGS;
import static io.aeron.protocol.DataHeaderFlyweight.BEGIN_END_EOS_AND_REVOKED_FLAGS;
import static io.aeron.protocol.StatusMessageFlyweight.END_OF_STREAM_FLAG;
import static org.agrona.BitUtil.SIZE_OF_LONG;

// ─────────────────────────────────────────────────────────────────────────────
// NetworkPublication 采用"缓存行填充"技术防止 false sharing（伪共享）。
// Conductor 线程读写 ConductorFields，Sender 线程读写 SenderFields，
// 二者被 64 字节的 Padding 类隔开，确保分别落在不同 CPU 缓存行上。
// 类层次：Padding1 → ConductorFields → Padding2 → SenderFields → Padding3 → NetworkPublication
// ─────────────────────────────────────────────────────────────────────────────

// 前置填充：占满一个缓存行（64 字节），避免 ConductorFields 与前面的对象头共享缓存行
class NetworkPublicationPadding1
{
    byte p000, p001, p002, p003, p004, p005, p006, p007, p008, p009, p010, p011, p012, p013, p014, p015;
    byte p016, p017, p018, p019, p020, p021, p022, p023, p024, p025, p026, p027, p028, p029, p030, p031;
    byte p032, p033, p034, p035, p036, p037, p038, p039, p040, p041, p042, p043, p044, p045, p046, p047;
    byte p048, p049, p050, p051, p052, p053, p054, p055, p056, p057, p058, p059, p060, p061, p062, p063;
}

// Conductor 线程专属字段：由 DriverConductor 在 duty cycle 中更新，Sender 只读
class NetworkPublicationConductorFields extends NetworkPublicationPadding1
{
    static final ReadablePosition[] EMPTY_POSITIONS = new ReadablePosition[0];

    long cleanPosition;          // 已清零的 LogBuffer 位置（避免重用脏数据）
    long timeOfLastActivityNs;   // 上次活跃时间（用于 LINGER 超时检测）
    long lastSenderPosition;     // 上次记录的 senderPosition（用于检测 Sender 是否停止推进）
    int refCount = 0;            // 客户端引用计数（为 0 时进入 DRAINING 状态）
    ReadablePosition[] spyPositions = EMPTY_POSITIONS;  // Spy 订阅的消费位置数组（Conductor 更新）
    final ArrayList<UntetheredSubscription> untetheredSubscriptions = new ArrayList<>();  // 非 tether 订阅列表
}

// 中间填充：将 ConductorFields 与 SenderFields 隔离在不同缓存行
class NetworkPublicationPadding2 extends NetworkPublicationConductorFields
{
    byte p064, p065, p066, p067, p068, p069, p070, p071, p072, p073, p074, p075, p076, p077, p078, p079;
    byte p080, p081, p082, p083, p084, p085, p086, p087, p088, p089, p090, p091, p092, p093, p094, p095;
    byte p096, p097, p098, p099, p100, p101, p102, p103, p104, p105, p106, p107, p108, p109, p110, p111;
    byte p112, p113, p114, p115, p116, p117, p118, p119, p120, p121, p122, p123, p124, p125, p126, p127;
}

// Sender 线程专属字段：由 Sender 在 send() 中读写，Conductor 基本不访问
class NetworkPublicationSenderFields extends NetworkPublicationPadding2
{
    long timeOfLastDataOrHeartbeatNs;  // 上次发送数据或心跳帧的时间（控制心跳频率）
    long timeOfLastSetupNs;            // 上次发送 SETUP 帧的时间（控制 SETUP 重发频率）
    long timeOfLastStatusMessageNs;    // 上次收到 SM 帧的时间（流量控制 / 连接状态）
    long timeOfLastUpdateReceivers;    // 上次检查接收者存活的时间
    boolean trackSenderLimits = false; // 是否正在追踪流量控制限制（用于 BPE 计数去重）
    boolean isSetupElicited = false;   // 是否被 SM 触发需要发送 SETUP 帧
    boolean hasInitialConnection = false;  // 是否已完成第一次连接（收到第一个 SM）
    byte extraPaddingByteForAlignment;
    InetSocketAddress endpointAddress;    // response channel 的目标地址（仅 response 模式使用）
}

// 后置填充：避免 SenderFields 与 NetworkPublication 的 final 字段共享缓存行
class NetworkPublicationPadding3 extends NetworkPublicationSenderFields
{
    byte p128, p129, p130, p131, p132, p133, p134, p135, p136, p137, p138, p139, p140, p142, p143, p144;
    byte p145, p146, p147, p148, p149, p150, p151, p152, p153, p154, p155, p156, p157, p158, p159, p160;
    byte p161, p162, p163, p164, p165, p166, p167, p168, p169, p170, p171, p172, p173, p174, p175, p176;
    byte p177, p178, p179, p180, p181, p182, p183, p184, p185, p186, p187, p189, p190, p191, p192, p193;
}

/**
 * Publication to be sent to connected subscribers.
 *
 * <p>NetworkPublication 代表一个通过 UDP 网络发布的流，由 Sender 线程驱动数据发送。
 * 它持有对 LogBuffer（共享内存）的只读视图，从 senderPosition 扫描可用数据帧并通过
 * SendChannelEndpoint 发送出去。
 *
 * <p>生命周期状态机：
 * <pre>
 *   ACTIVE → DRAINING（refCount 降为 0）→ LINGER（等待 lingerTimeoutNs）→ DONE（释放资源）
 * </pre>
 *
 * <p>关键交互：
 * <ul>
 *   <li>Sender 调用 send() 发送数据帧、SETUP 帧、心跳帧</li>
 *   <li>Receiver 收到 SM 帧后调用 onStatusMessage() 更新流量控制窗口</li>
 *   <li>Receiver 收到 NAK 帧后调用 onNak() 触发重传</li>
 *   <li>Conductor 调用 updatePublisherPositionAndLimit() 推进 publisherLimit</li>
 * </ul>
 */
public final class NetworkPublication
    extends NetworkPublicationPadding3
    implements RetransmitSender, DriverManagedResource, Subscribable
{
    @SuppressWarnings("JavadocVariable")
    enum State
    {
        ACTIVE,   // 正常运行，接受写入
        DRAINING, // 客户端关闭，等待 Sender 发完剩余数据
        LINGER,   // 数据发完，等待 lingerTimeoutNs 后清理（让慢接收者能重传）
        DONE      // 可以释放 LogBuffer 资源
    }

    private final long registrationId;
    private final long unblockTimeoutNs;          // 发布者阻塞超时（默认 10s），超时则强制解锁 term
    private final long connectionTimeoutNs;       // 连接超时（默认 5s），无 SM 则标记为 disconnected
    private final long lingerTimeoutNs;           // Linger 阶段等待时间（默认 0 或配置值）
    private final long untetheredWindowLimitTimeoutNs;   // 非 tether 订阅窗口限制超时
    private final long untetheredLingerTimeoutNs;        // 非 tether 订阅 Linger 超时
    private final long untetheredRestingTimeoutNs;       // 非 tether 订阅 Resting 超时
    private final long tag;                       // 实体标签（用于 tagged channel 查找复用）
    private final long responseCorrelationId;     // response channel 关联的 Image correlationId
    private final int positionBitsToShift;        // log2(termBufferLength)，用于 position 计算
    private final int initialTermId;              // 流的初始 termId（随机值，防止重放）
    private final int startingTermId;             // 本次 Publication 起始 termId
    private final int startingTermOffset;         // 本次 Publication 起始 termOffset
    private final int termBufferLength;           // Term 缓冲区大小（2 的幂次，默认 16MB）
    private final int termLengthMask;             // termBufferLength - 1，用于取模
    private final int mtuLength;                  // 最大传输单元（默认 1408 字节）
    private final int termWindowLength;           // 流量控制窗口（通常 = termBufferLength * 2/3）
    private final int sessionId;
    private final int streamId;
    private final boolean isExclusive;            // 是否独占（ExclusivePublication）
    private final boolean signalEos;              // 是否在流结束时发送 EOS 帧
    private final boolean isResponse;             // 是否是 response channel（控制模式 = response）
    private final boolean spiesSimulateConnection;    // Spy 是否模拟连接（影响 isConnected 状态）
    private volatile boolean hasSpies;            // 是否有 Spy 订阅（Conductor 写，Sender 读）
    private volatile boolean hasReceivers;        // 是否有存活的接收者（livenessTracker 驱动）
    private volatile boolean isConnected;         // 发布者可见的连接状态（客户端用于判断是否建立连接）
    private volatile boolean isEndOfStream;       // 流是否已结束（发送 EOS 后置 true）
    private volatile boolean hasSenderReleased;   // Sender 是否已释放（进入 DONE 状态）
    private volatile boolean hasReceivedUnicastEos;   // 单播模式下是否收到接收者的 EOS SM
    private State state = State.ACTIVE;

    private final FlowControl flowControl;
    private final UnsafeBuffer[] termBuffers;
    private final ByteBuffer[] sendBuffers;
    private final ErrorHandler errorHandler;
    private final Position publisherPos;
    private final Position publisherLimit;
    private final Position senderPosition;
    private final Position senderLimit;
    private final SendChannelEndpoint channelEndpoint;
    private final ByteBuffer heartbeatBuffer;
    private final DataHeaderFlyweight heartbeatDataHeader;
    private final ByteBuffer setupBuffer;
    private final SetupFlyweight setupHeader;
    private final ByteBuffer rttMeasurementBuffer;
    private final RttMeasurementFlyweight rttMeasurementHeader;
    private final CachedNanoClock cachedNanoClock;
    private final RetransmitHandler retransmitHandler;
    private final UnsafeBuffer metaDataBuffer;
    private final RawLog rawLog;
    private final AtomicCounter heartbeatsSent;
    private final AtomicCounter retransmitsSent;
    private final AtomicCounter retransmittedBytes;
    private final AtomicCounter senderFlowControlLimits;
    private final AtomicCounter senderBpe;
    private final AtomicCounter senderNaksReceived;
    private final AtomicCounter shortSends;
    private final AtomicCounter unblockedPublications;
    private final AtomicCounter publicationsRevoked;
    private final ReceiverLivenessTracker livenessTracker = new ReceiverLivenessTracker();

    NetworkPublication(
        final long registrationId,
        final MediaDriver.Context ctx,
        final PublicationParams params,
        final SendChannelEndpoint channelEndpoint,
        final RawLog rawLog,
        final int termWindowLength,
        final Position publisherPos,
        final Position publisherLimit,
        final Position senderPosition,
        final Position senderLimit,
        final AtomicCounter senderBpe,
        final AtomicCounter senderNaksReceived,
        final int sessionId,
        final int streamId,
        final int initialTermId,
        final FlowControl flowControl,
        final RetransmitHandler retransmitHandler,
        final NetworkPublicationThreadLocals threadLocals,
        final boolean isExclusive)
    {
        this.registrationId = registrationId;
        this.unblockTimeoutNs = ctx.publicationUnblockTimeoutNs();
        this.connectionTimeoutNs = ctx.publicationConnectionTimeoutNs();
        this.lingerTimeoutNs = params.lingerTimeoutNs;
        this.untetheredWindowLimitTimeoutNs = params.untetheredWindowLimitTimeoutNs;
        this.untetheredLingerTimeoutNs = params.untetheredLingerTimeoutNs;
        this.untetheredRestingTimeoutNs = params.untetheredRestingTimeoutNs;
        this.tag = params.entityTag;
        this.channelEndpoint = channelEndpoint;
        this.rawLog = rawLog;
        this.cachedNanoClock = ctx.senderCachedNanoClock();
        this.senderPosition = senderPosition;
        this.senderLimit = senderLimit;
        this.senderNaksReceived = senderNaksReceived;
        this.flowControl = flowControl;
        this.retransmitHandler = retransmitHandler;
        this.publisherPos = publisherPos;
        this.publisherLimit = publisherLimit;
        this.mtuLength = params.mtuLength;
        this.initialTermId = initialTermId;
        this.sessionId = sessionId;
        this.streamId = streamId;
        this.spiesSimulateConnection = params.spiesSimulateConnection;
        this.signalEos = params.signalEos;
        this.isExclusive = isExclusive;
        this.startingTermId = params.termId;
        this.startingTermOffset = params.termOffset;
        this.isResponse = params.isResponse;
        this.responseCorrelationId = params.responseCorrelationId;

        metaDataBuffer = rawLog.metaData();
        setupBuffer = threadLocals.setupBuffer();
        setupHeader = threadLocals.setupHeader();
        heartbeatBuffer = threadLocals.heartbeatBuffer();
        heartbeatDataHeader = threadLocals.heartbeatDataHeader();
        rttMeasurementBuffer = threadLocals.rttMeasurementBuffer();
        rttMeasurementHeader = threadLocals.rttMeasurementHeader();

        final SystemCounters systemCounters = ctx.systemCounters();
        heartbeatsSent = systemCounters.get(HEARTBEATS_SENT);
        shortSends = systemCounters.get(SHORT_SENDS);
        retransmitsSent = systemCounters.get(RETRANSMITS_SENT);
        retransmittedBytes = systemCounters.get(RETRANSMITTED_BYTES);
        senderFlowControlLimits = systemCounters.get(SENDER_FLOW_CONTROL_LIMITS);
        unblockedPublications = systemCounters.get(UNBLOCKED_PUBLICATIONS);
        publicationsRevoked = systemCounters.get(PUBLICATIONS_REVOKED);
        this.senderBpe = senderBpe;

        termBuffers = rawLog.termBuffers();
        for (final UnsafeBuffer termBuffer : termBuffers)
        {
            termBuffer.verifyAlignment();
        }

        sendBuffers = rawLog.sliceTerms();
        errorHandler = ctx.errorHandler();

        final int termLength = rawLog.termLength();
        termBufferLength = termLength;
        termLengthMask = termLength - 1;

        final long nowNs = cachedNanoClock.nanoTime();
        timeOfLastDataOrHeartbeatNs = nowNs - PUBLICATION_HEARTBEAT_TIMEOUT_NS - 1;
        timeOfLastSetupNs = nowNs - PUBLICATION_SETUP_TIMEOUT_NS - 1;

        positionBitsToShift = LogBufferDescriptor.positionBitsToShift(termLength);
        this.termWindowLength = termWindowLength;

        lastSenderPosition = senderPosition.get();
        cleanPosition = lastSenderPosition;
        timeOfLastActivityNs = nowNs;
    }

    /**
     * {@inheritDoc}
     */
    public boolean free()
    {
        return rawLog.free();
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        CloseHelper.close(errorHandler, publisherPos);
        CloseHelper.close(errorHandler, publisherLimit);
        CloseHelper.close(errorHandler, senderPosition);
        CloseHelper.close(errorHandler, senderLimit);
        CloseHelper.close(errorHandler, senderBpe);
        CloseHelper.close(errorHandler, senderNaksReceived);
        CloseHelper.closeAll(errorHandler, spyPositions);

        for (int i = 0, size = untetheredSubscriptions.size(); i < size; i++)
        {
            final UntetheredSubscription untetheredSubscription = untetheredSubscriptions.get(i);
            if (UntetheredSubscription.State.RESTING == untetheredSubscription.state)
            {
                CloseHelper.close(errorHandler, untetheredSubscription.position);
            }
        }

        CloseHelper.close(flowControl);
    }

    /**
     * Time of the last status message a from a receiver.
     *
     * @return this of the last status message a from a receiver.
     */
    public long timeOfLastStatusMessageNs()
    {
        return timeOfLastStatusMessageNs;
    }

    /**
     * Channel URI string for this publication.
     *
     * @return channel URI string for this publication.
     */
    public String channel()
    {
        return channelEndpoint.originalUriString();
    }

    /**
     * Session id allocated to this stream.
     *
     * @return session id allocated to this stream.
     */
    public int sessionId()
    {
        return sessionId;
    }

    /**
     * Stream id within the channel.
     *
     * @return stream id within the channel.
     */
    public int streamId()
    {
        return streamId;
    }

    /**
     * Trigger the sending of a SETUP frame so a connection can be established.
     *
     * @param msg        that triggers the SETUP.
     * @param srcAddress of the source that triggers the SETUP.
     */
    public void triggerSendSetupFrame(final StatusMessageFlyweight msg, final InetSocketAddress srcAddress)
    {
        if (!isEndOfStream)
        {
            timeOfLastStatusMessageNs = cachedNanoClock.nanoTime();
            isSetupElicited = true;
            flowControl.onTriggerSendSetup(msg, srcAddress, timeOfLastStatusMessageNs);

            if (isResponse)
            {
                this.endpointAddress = srcAddress;
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    public long subscribableRegistrationId()
    {
        return registrationId;
    }

    /**
     * {@inheritDoc}
     */
    public void addSubscriber(
        final SubscriptionLink subscriptionLink, final ReadablePosition position, final long nowNs)
    {
        addSpyPosition(position);

        if (!subscriptionLink.isTether())
        {
            untetheredSubscriptions.add(new UntetheredSubscription(subscriptionLink, position, nowNs));
        }

        if (spiesSimulateConnection)
        {
            updateConnectedState(true);
        }
    }

    /**
     * {@inheritDoc}
     */
    public void removeSubscriber(final SubscriptionLink subscriptionLink, final ReadablePosition position)
    {
        removeSpyPosition(position);
        position.close();

        if (!subscriptionLink.isTether())
        {
            for (int lastIndex = untetheredSubscriptions.size() - 1, i = lastIndex; i >= 0; i--)
            {
                if (untetheredSubscriptions.get(i).subscriptionLink == subscriptionLink)
                {
                    ArrayListUtil.fastUnorderedRemove(untetheredSubscriptions, i, lastIndex);
                    break;
                }
            }
        }

        if (spiesSimulateConnection)
        {
            updateConnectedState(hasSubscribers());
        }
    }

    /**
     * Process a NAK message so a retransmit can occur.
     *
     * <p>接收者检测到数据包丢失后发送 NAK 帧，Receiver 线程收到后转发给 Sender 线程，
     * Sender 调用此方法触发重传。RetransmitHandler 会根据配置的延迟生成器决定何时真正重传，
     * 以合并多个 NAK 并减少不必要的重传风暴。
     *
     * @param termId     in which the loss occurred.
     * @param termOffset at which the loss begins.
     * @param length     of the loss.
     */
    public void onNak(final int termId, final int termOffset, final int length)
    {
        senderNaksReceived.incrementRelease();
        // RetransmitHandler 会根据 FeedbackDelayGenerator 决定延迟多久后调用 resend()
        retransmitHandler.onNak(termId, termOffset, length, termBufferLength, mtuLength, flowControl, this);
    }

    /**
     * Process a status message to track connectivity and apply flow control.
     *
     * <p>接收者定期发送 SM 帧（Status Message），Sender 线程收到后调用此方法：
     * <ul>
     *   <li>若带 EOS 标志，表示接收者已关闭，更新 livenessTracker</li>
     *   <li>否则刷新接收者活跃时间，防止超时断开</li>
     *   <li>通过 FlowControl.onStatusMessage() 更新 senderLimit（接收窗口推进）</li>
     *   <li>第一次收到 SM 时设置 hasInitialConnection，此后停止定期发 SETUP 帧</li>
     * </ul>
     *
     * @param msg            flyweight over the network packet.
     * @param srcAddress     that the setup message has come from.
     * @param conductorProxy to send messages back to the conductor.
     */
    public void onStatusMessage(
        final StatusMessageFlyweight msg,
        final InetSocketAddress srcAddress,
        final DriverConductorProxy conductorProxy)
    {
        final boolean isEos = END_OF_STREAM_FLAG == (msg.flags() & END_OF_STREAM_FLAG);
        final long timeNs = cachedNanoClock.nanoTime();

        if (isEos)
        {
            // 接收者主动关闭：从活跃接收者集合中移除
            livenessTracker.onRemoteClose(msg.receiverId());

            if (!channelEndpoint.udpChannel().isMulticast() &&
                !channelEndpoint.udpChannel().isMultiDestination())
            {
                // 单播场景：收到 EOS SM 后标记，后续可触发 Publication 进入 DRAINING
                hasReceivedUnicastEos = true;
            }
        }
        else
        {
            // 正常 SM：刷新接收者心跳时间
            livenessTracker.onStatusMessage(msg.receiverId(), timeNs);
        }

        final boolean isLive = livenessTracker.hasReceivers();
        final boolean existingHasReceivers = hasReceivers;

        if (!existingHasReceivers && isLive)
        {
            // 首次有接收者连接：通知 Conductor 处理 response channel 连接事件
            conductorProxy.responseConnected(responseCorrelationId);
        }

        if (existingHasReceivers != isLive)
        {
            hasReceivers = isLive;
        }

        if (!hasInitialConnection)
        {
            // 第一次收到 SM：建立初始连接，停止定期发送 SETUP 帧（除非被 isSetupElicited 触发）
            hasInitialConnection = true;
        }

        timeOfLastStatusMessageNs = timeNs;

        // 关键：将 SM 中的接收窗口信息传给 FlowControl，更新 senderLimit
        // UnicastFlowControl：senderLimit = SM 中的 receiverWindowLength（单接收者）
        // MinMulticastFlowControl：senderLimit = 所有接收者中最小的窗口（最保守）
        senderLimit.setRelease(flowControl.onStatusMessage(
            msg,
            srcAddress,
            senderLimit.get(),
            initialTermId,
            positionBitsToShift,
            timeNs));

        updateConnectedState(hasSubscribers());
    }

    /**
     * Check if the SM should be accepted or not.
     *
     * @param msg SM to check.
     * @return {@code true} if the SM is accepted.
     */
    public boolean isValidStatusMessage(final StatusMessageFlyweight msg)
    {
        final long smPosition = computePosition(
            msg.consumptionTermId(),
            msg.consumptionTermOffset(),
            positionBitsToShift,
            initialTermId);

        final long sndPos = senderPosition.get();
        final int maxTransmissionWindow = termBufferLength >> 1;
        return smPosition >= sndPos - maxTransmissionWindow && smPosition <= sndPos + maxTransmissionWindow;
    }

    /**
     * Process an error message from a receiver.
     *
     * @param msg                       flyweight over the network packet.
     * @param srcAddress                that the setup message has come from.
     * @param destinationRegistrationId registrationId of the relevant MDC destination or {@link Aeron#NULL_VALUE}
     * @param conductorProxy            to send messages back to the conductor.
     */
    public void onError(
        final ErrorFlyweight msg,
        final InetSocketAddress srcAddress,
        final long destinationRegistrationId,
        final DriverConductorProxy conductorProxy)
    {
        flowControl.onError(msg, srcAddress, cachedNanoClock.nanoTime());
        if (livenessTracker.onRemoteClose(msg.receiverId()))
        {
            conductorProxy.onPublicationError(
                registrationId,
                destinationRegistrationId,
                msg.sessionId(),
                msg.streamId(),
                msg.receiverId(),
                msg.groupTag(),
                srcAddress,
                msg.errorCode(),
                msg.errorMessage());
        }
    }

    /**
     * Process RTT (Round Trip Timing) message from a receiver.
     *
     * @param msg        flyweight over the network packet.
     * @param srcAddress that the RTT message has come from.
     */
    public void onRttMeasurement(final RttMeasurementFlyweight msg, final InetSocketAddress srcAddress)
    {
        if (RttMeasurementFlyweight.REPLY_FLAG == (msg.flags() & RttMeasurementFlyweight.REPLY_FLAG))
        {
            rttMeasurementBuffer.clear();
            rttMeasurementHeader
                .receiverId(msg.receiverId())
                .echoTimestampNs(msg.echoTimestampNs())
                .receptionDelta(0)
                .sessionId(sessionId)
                .streamId(streamId)
                .flags((short)0x0);

            final int bytesSent = doSend(rttMeasurementBuffer);
            if (RttMeasurementFlyweight.HEADER_LENGTH != bytesSent)
            {
                shortSends.increment();
            }
        }

        // handling of RTT measurements would be done in an else clause here.
    }

    private int doSend(final ByteBuffer message)
    {
        if (isResponse)
        {
            if (null != endpointAddress)
            {
                return channelEndpoint.send(message, endpointAddress);
            }
            else
            {
                return 0;
            }
        }
        else
        {
            return channelEndpoint.send(message);
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>RetransmitHandler 定时器到期后调用此方法，从 LogBuffer 重新读取数据并发送。
     * 只重传位于 [senderPosition - termLength/2 - maxMsgLen, senderPosition) 窗口内的数据，
     * 超出此范围的请求被忽略（数据已被覆盖或过于陈旧）。
     */
    public void resend(final int termId, final int termOffset, final int length)
    {
        channelEndpoint.resendHook(sessionId, streamId, termId, termOffset, length);

        final long senderPosition = this.senderPosition.get();
        final long resendPosition = computePosition(termId, termOffset, positionBitsToShift, initialTermId);
        // 重传窗口下界：senderPosition 后退半个 term + 最大消息长度（确保数据仍在 term 中）
        final long bottomResendWindow =
            senderPosition - (termBufferLength >> 1) - FrameDescriptor.computeMaxMessageLength(termBufferLength);

        if (bottomResendWindow <= resendPosition && resendPosition < senderPosition)
        {
            final int activeIndex = indexByPosition(resendPosition, positionBitsToShift);
            final UnsafeBuffer termBuffer = termBuffers[activeIndex];
            final ByteBuffer sendBuffer = sendBuffers[activeIndex];

            int remainingBytes = length;
            int totalBytesSent = 0;
            int bytesSent = 0;
            int offset = termOffset;
            do
            {
                offset += bytesSent;

                final long scanOutcome = scanForAvailability(termBuffer, offset, Math.min(mtuLength, remainingBytes));
                final int available = available(scanOutcome);
                if (available <= 0)
                {
                    break;
                }

                sendBuffer.limit(offset + available).position(offset);

                if (available != doSend(sendBuffer))
                {
                    shortSends.increment();
                    break;
                }

                bytesSent = available + padding(scanOutcome);
                remainingBytes -= bytesSent;
                totalBytesSent += bytesSent;
            }
            while (remainingBytes > 0);

            if (totalBytesSent > 0)
            {
                retransmitsSent.incrementRelease();
                retransmittedBytes.getAndAddRelease(totalBytesSent);
            }
        }
    }

    /**
     * Sender 线程每次 duty cycle 调用，驱动数据发送。
     *
     * <p>执行流程：
     * <ol>
     *   <li>若尚未建立连接或被 SM 触发，先发送 SETUP 帧（让接收者回 SM 建立连接）</li>
     *   <li>尝试发送数据帧（sendData）：在流量控制窗口内扫描可用数据并发送</li>
     *   <li>若无数据可发，检查是否需要发送心跳帧（防止接收者超时断开）</li>
     *   <li>若仅有 Spy 无真实接收者（spiesSimulateConnection），手动推进 senderPosition</li>
     *   <li>通知 flowControl.onIdle 更新 senderLimit（流量控制 idle 回调）</li>
     *   <li>处理重传定时器（RetransmitHandler）</li>
     * </ol>
     *
     * @return 本次发送的字节数
     */
    int send(final long nowNs)
    {
        final long senderPosition = this.senderPosition.get();
        final int activeTermId = computeTermIdFromPosition(senderPosition, positionBitsToShift, initialTermId);
        final int termOffset = (int)senderPosition & termLengthMask;

        // 未建立初始连接 或 被 SM 触发（需要重新发 SETUP）时，发送 SETUP 帧
        if (!hasInitialConnection || isSetupElicited)
        {
            setupMessageCheck(nowNs, activeTermId, termOffset);
        }

        // 尝试发送数据帧
        int bytesSent = sendData(nowNs, senderPosition, termOffset);

        if (0 == bytesSent)
        {
            // 无数据可发时，检查是否需要发送心跳帧（默认每 500ms 一次）
            bytesSent = heartbeatMessageCheck(nowNs, activeTermId, termOffset);

            if (spiesSimulateConnection && hasSpies && !hasReceivers)
            {
                // Spy 模拟连接模式：senderPosition 跟着 Spy 最大消费位置推进（不依赖真实接收者 SM）
                final long newSenderPosition = maxSpyPosition(senderPosition);
                this.senderPosition.setRelease(newSenderPosition);
                senderLimit.setRelease(flowControl.onIdle(nowNs, newSenderPosition, newSenderPosition, isEndOfStream));
            }
            else
            {
                // 通知 FlowControl 当前空闲，可能调整 senderLimit
                senderLimit.setRelease(flowControl.onIdle(nowNs, senderLimit.get(), senderPosition, isEndOfStream));
            }

            updateHasReceivers(nowNs);
        }

        // 处理待重传帧的定时器（NAK 收到后延迟一段时间再真正重传，减少不必要重传）
        retransmitHandler.processTimeouts(nowNs, this);

        return bytesSent;
    }

    SendChannelEndpoint channelEndpoint()
    {
        return channelEndpoint;
    }

    RawLog rawLog()
    {
        return rawLog;
    }

    int publisherLimitId()
    {
        return publisherLimit.id();
    }

    long tag()
    {
        return tag;
    }

    int termBufferLength()
    {
        return termBufferLength;
    }

    int mtuLength()
    {
        return mtuLength;
    }

    long registrationId()
    {
        return registrationId;
    }

    boolean isExclusive()
    {
        return isExclusive;
    }

    boolean spiesSimulateConnection()
    {
        return spiesSimulateConnection;
    }

    int initialTermId()
    {
        return initialTermId;
    }

    int startingTermId()
    {
        return startingTermId;
    }

    int startingTermOffset()
    {
        return startingTermOffset;
    }

    boolean isAcceptingSubscriptions()
    {
        return State.ACTIVE == state ||
            (State.DRAINING == state && hasSpies && producerPosition() > senderPosition.getVolatile());
    }

    /**
     * Update the publisher position and limit for flow control as part of the conductor duty cycle.
     *
     * <p>Conductor 在每个 duty cycle 调用此方法，推进发布者的流量控制限制：
     * <ul>
     *   <li>更新 publisherPos counter（客户端通过它感知生产者实际写入位置）</li>
     *   <li>计算新的 publisherLimit = min(senderPosition, spyPositions) + termWindowLength</li>
     *   <li>发布新 limit 前先清零已消费的 term，防止读到旧数据（cleanBufferTo）</li>
     *   <li>若无接收者，将 limit 收紧到 senderPosition（阻止继续写入）</li>
     * </ul>
     *
     * @return 1 if the limit has been updated otherwise 0.
     */
    int updatePublisherPositionAndLimit()
    {
        int workCount = 0;

        if (State.ACTIVE == state)
        {
            final long producerPosition = producerPosition();
            final long senderPosition = this.senderPosition.getVolatile();

            // 更新 publisherPos counter（写入共享内存，客户端可以读取）
            publisherPos.setRelease(producerPosition);

            if (hasSubscribers())
            {
                // min(senderPosition, 所有 spy 的消费位置)，确保最慢的消费者不被覆盖
                long minConsumerPosition = senderPosition;
                for (final ReadablePosition spyPosition : spyPositions)
                {
                    minConsumerPosition = Math.min(minConsumerPosition, spyPosition.getVolatile());
                }

                final long newLimitPosition = minConsumerPosition + termWindowLength;
                if (newLimitPosition > publisherLimit.get())
                {
                    // 清零已安全消费的旧 term 数据（minConsumerPosition 后退一个 termLength）
                    cleanBufferTo(minConsumerPosition - termBufferLength);
                    final long cleanPosition = this.cleanPosition;
                    final int dirtyTermId =
                        computeTermIdFromPosition(cleanPosition, positionBitsToShift, initialTermId);
                    final int activeTermId =
                        computeTermIdFromPosition(newLimitPosition, positionBitsToShift, initialTermId);
                    final int termGap = activeTermId - dirtyTermId;
                    // 只有在新 limit 所在 term 与脏 term 差距不超过 1 个 term 时才推进 limit
                    // 防止 limit 超前导致写者覆盖未清零的 term
                    if (termGap < 2 || (2 == termGap && 0 != (int)(cleanPosition & termLengthMask)))
                    {
                        publisherLimit.setRelease(newLimitPosition);
                    }
                    workCount = 1;
                }
            }
            else if (publisherLimit.get() > senderPosition)
            {
                // 无接收者（包括 Spy），将 limit 收紧到 senderPosition 阻止写入，并标记 disconnected
                updateConnectedState(false);
                publisherLimit.setRelease(senderPosition);
                cleanBufferTo(senderPosition - termBufferLength);
                workCount = 1;
            }
        }

        return workCount;
    }

    boolean hasSpies()
    {
        return hasSpies;
    }

    void updateHasReceivers(final long timeNs)
    {
        livenessTracker.onIdle(timeNs, connectionTimeoutNs);
        final boolean isLive = livenessTracker.hasReceivers();

        if (hasReceivers != isLive)
        {
            hasReceivers = isLive;
        }

        timeOfLastUpdateReceivers = timeNs;
    }

    private int sendData(final long nowNs, final long senderPosition, final int termOffset)
    {
        int bytesSent = 0;
        // 可用发送窗口 = senderLimit（由 FlowControl / SM 更新）- 当前 senderPosition
        final long availableWindow = senderLimit.get() - senderPosition;
        if (availableWindow > 0)
        {
            // 扫描限制：不超过一个 MTU，也不超过剩余窗口
            final int scanLimit = (int)Math.min(availableWindow, mtuLength);
            final int activeIndex = indexByPosition(senderPosition, positionBitsToShift);

            // 扫描当前 term 从 termOffset 开始的可用数据（连续已提交的帧）
            final long scanOutcome = scanForAvailability(termBuffers[activeIndex], termOffset, scanLimit);
            final int available = available(scanOutcome);
            if (available > 0)
            {
                // 设置 ByteBuffer 的 position/limit，直接指向 LogBuffer 内存（零拷贝）
                final ByteBuffer sendBuffer = sendBuffers[activeIndex];
                sendBuffer.limit(termOffset + available).position(termOffset);

                if (available == doSend(sendBuffer))
                {
                    timeOfLastDataOrHeartbeatNs = nowNs;
                    trackSenderLimits = true;
                    // available 是实际数据字节数，padding 是对齐填充，senderPosition 推进总量
                    bytesSent = available + padding(scanOutcome);
                    this.senderPosition.setRelease(senderPosition + bytesSent);
                }
                else
                {
                    // 发送不完整（OS 缓冲区满）
                    shortSends.increment();
                }
            }
            else if (available < 0)
            {
                // available < 0 表示扫描到 padding 帧（term 末尾的填充），说明被流量控制限制
                if (trackSenderLimits)
                {
                    trackSenderLimits = false;
                    senderBpe.incrementRelease();          // Back Pressure Events 计数
                    senderFlowControlLimits.incrementRelease();
                }
            }
        }
        else if (trackSenderLimits)
        {
            // senderLimit 等于 senderPosition：流量控制窗口耗尽，Sender 被阻塞
            trackSenderLimits = false;
            senderBpe.incrementRelease();
            senderFlowControlLimits.incrementRelease();
        }

        return bytesSent;
    }

    private void setupMessageCheck(final long nowNs, final int activeTermId, final int termOffset)
    {
        if ((timeOfLastSetupNs + PUBLICATION_SETUP_TIMEOUT_NS) - nowNs < 0)
        {
            timeOfLastSetupNs = nowNs;

            final int flags =
                (isSendResponseSetupFlag() ? SetupFlyweight.SEND_RESPONSE_SETUP_FLAG : 0) |
                (hasGroupSemantics() ? SetupFlyweight.GROUP_FLAG : 0);

            setupBuffer.clear();
            setupHeader
                .activeTermId(activeTermId)
                .termOffset(termOffset)
                .sessionId(sessionId)
                .streamId(streamId)
                .initialTermId(initialTermId)
                .termLength(termBufferLength)
                .mtuLength(mtuLength)
                .ttl(channelEndpoint.multicastTtl())
                .flags((short)(flags & 0xFFFF));

            if (isSetupElicited)
            {
                flowControl.onSetup(setupHeader, senderLimit.get(), senderPosition.get(), positionBitsToShift, nowNs);
            }

            if (SetupFlyweight.HEADER_LENGTH != doSend(setupBuffer))
            {
                shortSends.increment();
            }

            if (isSetupElicited && hasReceivers)
            {
                isSetupElicited = false;
            }
        }
    }

    private int heartbeatMessageCheck(
        final long nowNs, final int activeTermId, final int termOffset)
    {
        int bytesSent = 0;

        if (hasInitialConnection && (timeOfLastDataOrHeartbeatNs + PUBLICATION_HEARTBEAT_TIMEOUT_NS) - nowNs < 0)
        {
            final short flags;

            if (LogBufferDescriptor.isPublicationRevoked(metaDataBuffer))
            {
                flags = BEGIN_END_EOS_AND_REVOKED_FLAGS;
            }
            else if (signalEos && isEndOfStream)
            {
                flags = BEGIN_END_AND_EOS_FLAGS;
            }
            else
            {
                flags = BEGIN_AND_END_FLAGS;
            }

            heartbeatBuffer.clear();
            heartbeatDataHeader
                .sessionId(sessionId)
                .streamId(streamId)
                .termId(activeTermId)
                .termOffset(termOffset)
                .flags(flags);

            bytesSent = doSend(heartbeatBuffer);
            if (DataHeaderFlyweight.HEADER_LENGTH != bytesSent)
            {
                shortSends.increment();
            }

            timeOfLastDataOrHeartbeatNs = nowNs;
            heartbeatsSent.incrementRelease();
        }

        return bytesSent;
    }

    private void cleanBufferTo(final long position)
    {
        final long cleanPosition = this.cleanPosition;
        if (position > cleanPosition)
        {
            final UnsafeBuffer dirtyTermBuffer = termBuffers[indexByPosition(cleanPosition, positionBitsToShift)];
            final int bytesForCleaning = (int)(position - cleanPosition);
            final int termOffset = (int)cleanPosition & termLengthMask;
            final int length = Math.min(bytesForCleaning, termBufferLength - termOffset);

            dirtyTermBuffer.setMemory(termOffset + SIZE_OF_LONG, length - SIZE_OF_LONG, (byte)0);
            dirtyTermBuffer.putLongRelease(termOffset, 0);
            this.cleanPosition = cleanPosition + length;
        }
    }

    private void checkForBlockedPublisher(final long producerPosition, final long senderPosition, final long nowNs)
    {
        if (senderPosition == lastSenderPosition && isPossiblyBlocked(producerPosition, senderPosition))
        {
            if ((timeOfLastActivityNs + unblockTimeoutNs) - nowNs < 0)
            {
                if (LogBufferUnblocker.unblock(termBuffers, metaDataBuffer, senderPosition, termBufferLength))
                {
                    unblockedPublications.incrementRelease();
                }
            }
        }
        else
        {
            timeOfLastActivityNs = nowNs;
            lastSenderPosition = senderPosition;
        }
    }

    private boolean isPossiblyBlocked(final long producerPosition, final long consumerPosition)
    {
        final int producerTermCount = activeTermCount(metaDataBuffer);
        final int expectedTermCount = (int)(consumerPosition >> positionBitsToShift);

        if (producerTermCount != expectedTermCount)
        {
            return true;
        }

        return producerPosition > consumerPosition;
    }

    private boolean spiesFinishedConsuming(final DriverConductor conductor, final long eosPosition)
    {
        if (hasSpies)
        {
            for (final ReadablePosition spyPosition : spyPositions)
            {
                if (spyPosition.getVolatile() < eosPosition)
                {
                    return false;
                }
            }

            hasSpies = false;
            conductor.cleanupSpies(this);
        }

        return true;
    }

    private long maxSpyPosition(final long senderPosition)
    {
        long position = senderPosition;

        for (final ReadablePosition spyPosition : spyPositions)
        {
            position = Math.max(position, spyPosition.getVolatile());
        }

        return position;
    }

    private void updateConnectedState(final boolean newConnectedState)
    {
        if (newConnectedState != isConnected)
        {
            LogBufferDescriptor.isConnected(metaDataBuffer, newConnectedState);
            isConnected = newConnectedState;
        }
    }

    private boolean hasSubscribers()
    {
        return (spiesSimulateConnection && hasSpies) || (hasReceivers && flowControl.hasRequiredReceivers());
    }

    private void checkUntetheredSubscriptions(final long nowNs, final DriverConductor conductor)
    {
        final ArrayList<UntetheredSubscription> untetheredSubscriptions = this.untetheredSubscriptions;
        final int untetheredSubscriptionsSize = untetheredSubscriptions.size();
        if (untetheredSubscriptionsSize > 0)
        {
            final long senderPosition = this.senderPosition.getVolatile();
            final long untetheredWindowLimit = (senderPosition - termWindowLength) + (termWindowLength >> 2);

            for (int lastIndex = untetheredSubscriptionsSize - 1, i = lastIndex; i >= 0; i--)
            {
                final UntetheredSubscription untethered = untetheredSubscriptions.get(i);
                if (UntetheredSubscription.State.ACTIVE == untethered.state)
                {
                    if (untethered.position.getVolatile() > untetheredWindowLimit)
                    {
                        untethered.timeOfLastUpdateNs = nowNs;
                    }
                    else if ((untethered.timeOfLastUpdateNs + untetheredWindowLimitTimeoutNs) - nowNs <= 0)
                    {
                        conductor.notifyUnavailableImageLink(registrationId, untethered.subscriptionLink);
                        untethered.state(UntetheredSubscription.State.LINGER, nowNs, streamId, sessionId);
                    }
                }
                else if (UntetheredSubscription.State.LINGER == untethered.state)
                {
                    if ((untethered.timeOfLastUpdateNs + untetheredLingerTimeoutNs) - nowNs <= 0)
                    {
                        removeSpyPosition(untethered.position);
                        if (untethered.subscriptionLink.isRejoin())
                        {
                            untethered.state(UntetheredSubscription.State.RESTING, nowNs, streamId, sessionId);
                        }
                        else
                        {
                            ArrayListUtil.fastUnorderedRemove(untetheredSubscriptions, i, lastIndex--);
                            untethered.position.close();
                        }
                    }
                }
                else if (UntetheredSubscription.State.RESTING == untethered.state)
                {
                    if ((untethered.timeOfLastUpdateNs + untetheredRestingTimeoutNs) - nowNs <= 0)
                    {
                        addSpyPosition(untethered.position);
                        conductor.notifyAvailableImageLink(
                            registrationId,
                            sessionId,
                            untethered.subscriptionLink,
                            untethered.position.id(),
                            senderPosition,
                            rawLog.fileName(),
                            CommonContext.IPC_CHANNEL);
                        untethered.state(UntetheredSubscription.State.ACTIVE, nowNs, streamId, sessionId);
                    }
                }
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    public void onTimeEvent(final long timeNs, final long timeMs, final DriverConductor conductor)
    {
        switch (state)
        {
            case ACTIVE:
            {
                if (LogBufferDescriptor.isPublicationRevoked(metaDataBuffer))
                {
                    final long revokedPos = producerPosition();
                    publisherLimit.setRelease(revokedPos);
                    endOfStreamPosition(metaDataBuffer, revokedPos);
                    updateConnectedState(false);
                    isConnected = false;

                    isEndOfStream = true;

                    conductor.cleanupSpies(this);

                    state = State.LINGER;

                    logRevoke(revokedPos, sessionId(), streamId(), channel());
                    publicationsRevoked.increment();
                }
                else
                {
                    checkUntetheredSubscriptions(timeNs, conductor);
                    updateConnectedState(hasSubscribers());
                    final long producerPosition = producerPosition();
                    publisherPos.setRelease(producerPosition);
                    if (!isExclusive)
                    {
                        checkForBlockedPublisher(producerPosition, senderPosition.getVolatile(), timeNs);
                    }
                }
                break;
            }

            case DRAINING:
            {
                final long producerPosition = producerPosition();
                publisherPos.setRelease(producerPosition);
                final long senderPosition = this.senderPosition.getVolatile();
                if (producerPosition > senderPosition)
                {
                    if (LogBufferUnblocker.unblock(termBuffers, metaDataBuffer, senderPosition, termBufferLength))
                    {
                        unblockedPublications.incrementRelease();
                        break;
                    }

                    if (hasReceivers)
                    {
                        break;
                    }
                }
                else
                {
                    isEndOfStream = true;
                }

                if (spiesFinishedConsuming(conductor, producerPosition))
                {
                    timeOfLastActivityNs = timeNs;
                    state = State.LINGER;
                }
                break;
            }

            case LINGER:
                if (0 == refCount &&
                    (hasReceivedUnicastEos || (timeOfLastActivityNs + lingerTimeoutNs) - timeNs < 0))
                {
                    channelEndpoint.decRef();
                    conductor.cleanupPublication(this);
                    timeOfLastActivityNs = timeNs;
                    state = State.DONE;
                }
                break;

            case DONE:
                break;
        }
    }

    /**
     * {@inheritDoc}
     */
    public boolean hasReachedEndOfLife()
    {
        return hasSenderReleased;
    }

    /**
     * Get the response correlation id for the publication.
     *
     * @return the response correlation id for the publication.
     */
    public long responseCorrelationId()
    {
        return responseCorrelationId;
    }

    void revoke()
    {
        LogBufferDescriptor.isPublicationRevoked(metaDataBuffer, true);
    }

    void decRef()
    {
        if (0 == --refCount)
        {
            final long producerPosition = producerPosition();
            publisherLimit.setRelease(producerPosition);
            endOfStreamPosition(metaDataBuffer, producerPosition);

            if (!LogBufferDescriptor.isPublicationRevoked(metaDataBuffer))
            {
                if (senderPosition.getVolatile() >= producerPosition)
                {
                    isEndOfStream = true;
                }

                state = State.DRAINING;
            }
        }
    }

    void incRef()
    {
        ++refCount;
    }

    State state()
    {
        return state;
    }

    void senderRelease()
    {
        hasSenderReleased = true;
    }

    long producerPosition()
    {
        final long rawTail = rawTailVolatile(metaDataBuffer);
        final int termOffset = termOffset(rawTail, termBufferLength);

        return computePosition(termId(rawTail), termOffset, positionBitsToShift, initialTermId);
    }

    long consumerPosition()
    {
        return senderPosition.getVolatile();
    }

    private void addSpyPosition(final ReadablePosition position)
    {
        spyPositions = ArrayUtil.add(spyPositions, position);
        hasSpies = true;
    }

    private void removeSpyPosition(final ReadablePosition position)
    {
        spyPositions = ArrayUtil.remove(spyPositions, position);
        hasSpies = 0 != spyPositions.length;
    }

    private boolean isSendResponseSetupFlag()
    {
        return !isResponse && Aeron.NULL_VALUE != responseCorrelationId;
    }

    private boolean hasGroupSemantics()
    {
        return channelEndpoint().udpChannel().hasGroupSemantics();
    }

    private static void logRevoke(
        final long revokedPos,
        final int sessionId,
        final int streamId,
        final String channel)
    {
    }
}
