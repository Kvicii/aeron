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

import io.aeron.CommonContext;
import io.aeron.driver.media.UdpChannel;
import io.aeron.driver.status.FlowControlReceivers;
import io.aeron.protocol.ErrorFlyweight;
import io.aeron.protocol.SetupFlyweight;
import io.aeron.protocol.StatusMessageFlyweight;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.CountersManager;

import java.net.InetSocketAddress;
import java.util.Arrays;

import static io.aeron.logbuffer.LogBufferDescriptor.computePosition;
import static io.aeron.protocol.StatusMessageFlyweight.END_OF_STREAM_FLAG;
import static org.agrona.AsciiEncoding.parseIntAscii;
import static org.agrona.AsciiEncoding.parseLongAscii;
import static org.agrona.SystemUtil.parseDuration;
import static org.agrona.collections.ArrayUtil.add;

// 缓存行填充（左侧），防止 hot fields 与其他字段产生伪共享（False Sharing）
// Sender 线程高频访问 lastSetupSenderLimit 等字段，需要独占 CPU 缓存行（64 字节）
abstract class AbstractMinMulticastFlowControlLhsPadding
{
    byte p000, p001, p002, p003, p004, p005, p006, p007, p008, p009, p010, p011, p012, p013, p014, p015;
    byte p016, p017, p018, p019, p020, p021, p022, p023, p024, p025, p026, p027, p028, p029, p030, p031;
    byte p032, p033, p034, p035, p036, p037, p038, p039, p040, p041, p042, p043, p044, p045, p046, p047;
    byte p048, p049, p050, p051, p052, p053, p054, p055, p056, p057, p058, p059, p060, p061, p062, p063;
}

// Sender 线程高频读写的流控 hot fields，被缓存行填充包围
abstract class AbstractMinMulticastFlowControlFields extends AbstractMinMulticastFlowControlLhsPadding
{
    long lastSetupSenderLimit;              // SETUP 帧触发时记录的 senderLimit（用于新接收者冷启动保护）
    long timeOfLastSetupNs;                 // 最近一次 SETUP 帧的时间戳
    boolean hasTaggedStatusMessageTriggeredSetup; // 是否收到了带 tag 的 SM 需要触发 SETUP 重发
}

// 缓存行填充（右侧）
abstract class AbstractMinMulticastFlowControlRhsPadding extends AbstractMinMulticastFlowControlFields
{
    byte p064, p065, p066, p067, p068, p069, p070, p071, p072, p073, p074, p075, p076, p077, p078, p079;
    byte p080, p081, p082, p083, p084, p085, p086, p087, p088, p089, p090, p091, p092, p093, p094, p095;
    byte p096, p097, p098, p099, p100, p101, p102, p103, p104, p105, p106, p107, p108, p109, p110, p111;
    byte p112, p113, p114, p115, p116, p117, p118, p119, p120, p121, p122, p123, p124, p125, p126, p127;
}

/**
 * 组播最小流控抽象基类（Min-based Multicast Flow Control）。
 *
 * <p>核心思路：Publisher 的发送速率受制于<b>最慢接收者</b>（木桶原则）。
 * 与 IPC 流控不同，这里的接收者集合不是固定的——接收者通过 Status Message（SM）
 * 主动报告自己的消费位置和接收窗口，Driver 据此动态维护接收者列表。
 *
 * <p>接收者跟踪机制：
 * <pre>
 *   Subscriber 定期发送 SM (StatusMessage)
 *       → onStatusMessage() 更新接收者的 lastPositionPlusWindow
 *       → 新接收者加入 receivers 数组
 *       → 超时（receiverTimeoutNs）未收到 SM 的接收者被 onIdle() 移除
 * </pre>
 *
 * <p>流控上限计算：
 * {@code senderLimit = min(receiver.lastPosition + receiver.windowLength) for all receivers}
 * 即 Publisher 不能超过最慢接收者的接收窗口上沿。
 *
 * <p>groupMinSize（最小组大小）保护：
 * 在观察到的接收者数量达到 groupMinSize 之前，使用原始 senderLimit（不做限制），
 * 避免单个 Subscriber 上线前 Publisher 被不必要地阻塞。
 *
 * <p>子类区别：
 * <ul>
 *   <li>{@link MinMulticastFlowControl}：跟踪所有发送 SM 的接收者</li>
 *   <li>{@link PreferredMulticastFlowControl}：只跟踪带 gtag 标签的接收者</li>
 *   <li>{@link TaggedMulticastFlowControl}：只跟踪指定 gtag 的接收者</li>
 * </ul>
 */
public abstract class AbstractMinMulticastFlowControl
    extends AbstractMinMulticastFlowControlRhsPadding
    implements FlowControl
{
    private static final Receiver[] EMPTY_RECEIVERS = new Receiver[0];

    private final boolean isGroupTagAware;        // 是否只跟踪带特定 gtag 的接收者
    private volatile boolean hasRequiredReceivers; // 是否达到 groupMinSize（volatile：Conductor 读，Sender 写）
    private int groupMinSize;                      // 最小接收者组大小，达到前使用原始 senderLimit
    private long groupTag;                         // 用于筛选接收者的组标签
    private long receiverTimeoutNs;                // 接收者心跳超时（SM 停止发送后保留时长）
    private Receiver[] receivers = EMPTY_RECEIVERS; // 活跃接收者列表（Sender 线程独占读写）
    private String channel;
    private AtomicCounter receiverCount;           // 接收者数量计数器（共享内存，供监控读取）
    private ErrorHandler errorHandler;
    private int retransmitReceiverWindowMultiple;  // 重传数据量 = min(resend, window * multiple)

    /**
     * Base constructor for use by specialised implementations.
     *
     * @param isGroupTagAware true if the group tag is used.
     */
    protected AbstractMinMulticastFlowControl(final boolean isGroupTagAware)
    {
        this.isGroupTagAware = isGroupTagAware;
    }

    /**
     * {@inheritDoc}
     */
    public void initialize(
        final MediaDriver.Context context,
        final CountersManager countersManager,
        final UdpChannel udpChannel,
        final int streamId,
        final int sessionId,
        final long registrationId,
        final int initialTermId,
        final int termBufferLength)
    {
        receiverTimeoutNs = context.flowControlReceiverTimeoutNs();
        groupTag = isGroupTagAware ? context.flowControlGroupTag() : 0;
        groupMinSize = context.flowControlGroupMinSize();
        channel = udpChannel.originalUriString();

        parseUriParam(udpChannel.channelUri().get(CommonContext.FLOW_CONTROL_PARAM_NAME));
        hasRequiredReceivers = receivers.length >= groupMinSize;
        errorHandler = context.errorHandler();
        receiverCount = FlowControlReceivers.allocate(
            context.tempBuffer(), countersManager, registrationId, sessionId, streamId, channel);
        timeOfLastSetupNs = 0;
        lastSetupSenderLimit = -1;
        hasTaggedStatusMessageTriggeredSetup = false;
        retransmitReceiverWindowMultiple = FlowControl.retransmitReceiverWindowMultiple(
            udpChannel,
            context.multicastFlowControlRetransmitReceiverWindowMultiple()
        );
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        CloseHelper.close(errorHandler, receiverCount);
    }

    /**
     * {@inheritDoc}
     */
    public long onSetup(
        final SetupFlyweight flyweight,
        final long senderLimit,
        final long senderPosition,
        final int positionBitsToShift,
        final long timeNs)
    {
        if (hasTaggedStatusMessageTriggeredSetup && receivers.length > 0)
        {
            timeOfLastSetupNs = timeNs;
            lastSetupSenderLimit = senderLimit;
        }

        hasTaggedStatusMessageTriggeredSetup = false;

        return senderLimit;
    }

    /**
     * Sender 空闲时调用，清理超时接收者，同时更新当前 senderLimit。
     *
     * <p>接收者超时逻辑：
     * 若某接收者在 receiverTimeoutNs 内未发送 SM，或已发送 EOS 标志，
     * 则将其从列表中移除（用末尾元素填充当前槽，避免数组移动）。
     *
     * <p>返回值规则：
     * <ul>
     *   <li>receivers.length < groupMinSize（未达到最小组大小）→ 返回原 senderLimit（不限制）</li>
     *   <li>receivers.length == 0（无接收者）→ 返回原 senderLimit（不限制）</li>
     *   <li>其他 → 返回所有接收者中最小的 lastPositionPlusWindow（木桶流控）</li>
     * </ul>
     */
    public long onIdle(final long timeNs, final long senderLimit, final long senderPosition, final boolean isEos)
    {
        long minLimitPosition = lastSetupSenderLimit(timeNs);
        int removed = 0;
        Receiver[] receivers = this.receivers;

        for (int lastIndex = receivers.length - 1, i = lastIndex; i >= 0; i--)
        {
            final Receiver receiver = receivers[i];
            if ((receiver.timeOfLastStatusMessageNs + receiverTimeoutNs) - timeNs < 0 || receiver.eosFlagged)
            {
                // 超时或 EOS：将末尾元素移到当前位置，延迟截断数组（批量处理）
                if (i != lastIndex)
                {
                    receivers[i] = receivers[lastIndex--];
                }
                removed++;
                receiverRemoved(
                    receiver.receiverId, receiver.sessionId, receiver.streamId, channel, receivers.length - removed);
            }
            else
            {
                minLimitPosition = Math.min(minLimitPosition, receiver.lastPositionPlusWindow);
            }
        }

        if (removed > 0)
        {
            receivers = truncateReceivers(receivers, removed);
            hasRequiredReceivers = receivers.length >= groupMinSize;
            this.receivers = receivers;
            receiverCount.setRelease(receivers.length);
        }

        return receivers.length < groupMinSize || receivers.length == 0 ? senderLimit : minLimitPosition;
    }

    /**
     * Has the observed receiver count reached the {@link #groupMinSize()} threshold?
     *
     * @return true if the observed receiver count reached the {@link #groupMinSize()} threshold?
     */
    public boolean hasRequiredReceivers()
    {
        return hasRequiredReceivers;
    }

    /**
     * {@inheritDoc}
     */
    public int maxRetransmissionLength(
        final int termOffset,
        final int resendLength,
        final int termBufferLength,
        final int mtuLength)
    {
        return FlowControl.calculateRetransmissionLength(
            resendLength, termBufferLength, termOffset, retransmitReceiverWindowMultiple);
    }

    /**
     * 处理接收到的 StatusMessage（SM），更新接收者状态并计算新的 senderLimit。
     *
     * <p>SM 携带信息：
     * <ul>
     *   <li>consumptionTermId / consumptionTermOffset → 接收者当前消费位置</li>
     *   <li>receiverWindowLength → 接收者当前可接受的数据量（类似 TCP 窗口）</li>
     *   <li>receiverId → 唯一标识接收者，用于去重</li>
     *   <li>END_OF_STREAM_FLAG → 接收者主动关闭，标记 eosFlagged</li>
     * </ul>
     *
     * <p>新接收者接纳条件：
     * {@code lastPositionPlusWindow >= minPosition - windowLength}
     * 即新接收者不能比最慢接收者落后超过一个窗口（防止严重落后的迟到者拖垮整个流）。
     *
     * <p>返回值：
     * <ul>
     *   <li>接收者数 < groupMinSize → 返回原 senderLimit（等待更多接收者）</li>
     *   <li>接收者数 == 0 → 返回 max(senderLimit, lastPositionPlusWindow)（宽松模式）</li>
     *   <li>其他 → 返回 max(senderLimit, min(receiver.lastPositionPlusWindow))（木桶流控）</li>
     * </ul>
     *
     * @param matchesTag 是否匹配组播组 tag（子类控制，TaggedFlowControl 只接受匹配 tag 的 SM）
     */
    protected final long processStatusMessage(
        final StatusMessageFlyweight flyweight,
        final long senderLimit,
        final int initialTermId,
        final int positionBitsToShift,
        final long timeNs,
        final boolean matchesTag)
    {
        final long position = computePosition(
            flyweight.consumptionTermId(),
            flyweight.consumptionTermOffset(),
            positionBitsToShift,
            initialTermId);

        final long windowLength = flyweight.receiverWindowLength();
        final long receiverId = flyweight.receiverId();
        final long lastPositionPlusWindow = position + windowLength; // 接收者窗口上沿
        final boolean eosFlagged = END_OF_STREAM_FLAG == (flyweight.flags() & END_OF_STREAM_FLAG);
        boolean isExisting = false;
        long minPosition = lastSetupSenderLimit(timeNs);

        Receiver[] receivers = this.receivers;

        for (final Receiver receiver : receivers)
        {
            if (matchesTag && receiverId == receiver.receiverId)
            {
                // 更新已知接收者的消费位置和窗口（lastPosition 只增不减，防止乱序 SM 回退）
                receiver.eosFlagged = eosFlagged;
                receiver.lastPosition = Math.max(position, receiver.lastPosition);
                receiver.lastPositionPlusWindow = lastPositionPlusWindow;
                receiver.timeOfLastStatusMessageNs = timeNs; // 刷新心跳时间
                isExisting = true;
            }

            minPosition = Math.min(minPosition, receiver.lastPositionPlusWindow);
        }

        if (!isExisting &&
            !eosFlagged &&
            matchesTag &&
            // 新接收者不能比最慢接收者落后超过一个窗口（防止严重落后者拖垮流速）
            (0 == receivers.length || lastPositionPlusWindow >= minPosition - windowLength))
        {
            final Receiver receiver = new Receiver(
                receiverId, flyweight.sessionId(), flyweight.streamId(), position, lastPositionPlusWindow, timeNs);
            receivers = add(receivers, receiver);
            hasRequiredReceivers = receivers.length >= groupMinSize;
            this.receivers = receivers;
            minPosition = Math.min(minPosition, lastPositionPlusWindow);
            receiverAdded(receiver.receiverId, receiver.sessionId, receiver.streamId, channel, receivers.length);
            receiverCount.setRelease(receivers.length);
            lastSetupSenderLimit = -1; // 新接收者已记录，清除 SETUP 保护期的 limit
        }

        if (receivers.length < groupMinSize)
        {
            // 组未就绪：不限制 Publisher，等待更多接收者加入
            return senderLimit;
        }
        else if (0 == receivers.length)
        {
            return Math.max(senderLimit, lastPositionPlusWindow);
        }
        else
        {
            // 木桶流控：senderLimit 取所有接收者窗口上沿的最小值
            return Math.max(senderLimit, minPosition);
        }
    }

    /**
     *  Process a status message triggering a setup to be sent.
     *
     * @param flyweight       over the status message receiver.
     * @param receiverAddress of the receiver.
     * @param timeNs          current time (in nanoseconds).
     * @param hasMatchingTag  if the status messages comes from a receiver with a tag matching the group.
     */
    protected void processSendSetupTrigger(
        final StatusMessageFlyweight flyweight,
        final InetSocketAddress receiverAddress,
        final long timeNs,
        final boolean hasMatchingTag)
    {
        if (!hasTaggedStatusMessageTriggeredSetup)
        {
            hasTaggedStatusMessageTriggeredSetup = hasMatchingTag;
        }
    }

    /**
     * Process an error frame from a downstream receiver.
     *
     * @param error             flyweight over the error frame.
     * @param receiverAddress   of the receiver.
     * @param timeNs            current time in nanoseconds.
     * @param hasMatchingTag    if the error message comes from a receiver with a tag matching the group.
     */
    protected void processError(
        final ErrorFlyweight error,
        final InetSocketAddress receiverAddress,
        final long timeNs,
        final boolean hasMatchingTag)
    {
        if (hasMatchingTag)
        {
            final long receiverId = error.receiverId();
            for (final Receiver receiver : receivers)
            {
                if (receiverId == receiver.receiverId)
                {
                    receiver.eosFlagged = true;
                    break;
                }
            }
        }
    }

    /**
     * Timeout after which an inactive receiver will be dropped.
     *
     * @return timeout after which an inactive receiver will be dropped.
     */
    protected final long receiverTimeoutNs()
    {
        return receiverTimeoutNs;
    }

    /**
     * Indicates if the flow control strategy has a group tag it is aware of for tracking membership.
     *
     * @return true if the flow control strategy has a group tag it is aware of for tracking membership.
     */
    protected final boolean hasGroupTag()
    {
        return isGroupTagAware;
    }

    /**
     * The tag used to identify members of the group.
     *
     * @return tag used to identify members of the group.
     */
    protected final long groupTag()
    {
        return groupTag;
    }

    /**
     * The minimum group size required for progress.
     *
     * @return minimum group size required for progress.
     */
    protected final int groupMinSize()
    {
        return groupMinSize;
    }

    static Receiver[] truncateReceivers(final Receiver[] receivers, final int removed)
    {
        final int length = receivers.length;
        final int newLength = length - removed;

        if (0 == newLength)
        {
            return EMPTY_RECEIVERS;
        }
        else
        {
            return Arrays.copyOf(receivers, newLength);
        }
    }

    private void parseUriParam(final String fcValue)
    {
        if (null != fcValue)
        {
            for (final String arg : fcValue.split(","))
            {
                if (arg.startsWith("t:"))
                {
                    receiverTimeoutNs = parseDuration("fc receiver timeout", arg.substring(2));
                }
                else if (arg.startsWith("g:"))
                {
                    final int groupMinSizeIndex = arg.indexOf('/');

                    if (2 != groupMinSizeIndex && isGroupTagAware)
                    {
                        final int lengthToParse = -1 == groupMinSizeIndex ? arg.length() - 2 : groupMinSizeIndex - 2;
                        groupTag = parseLongAscii(arg, 2, lengthToParse);
                    }

                    if (-1 != groupMinSizeIndex)
                    {
                        groupMinSize = parseIntAscii(
                            arg, groupMinSizeIndex + 1, arg.length() - (groupMinSizeIndex + 1));
                    }
                }
            }
        }
    }

    private void receiverAdded(
        final long receiverId, final int sessionId, final int streamId, final String channel, final int receiverCount)
    {
//        System.out.println("Receiver added: receiverCount=" + receiverCount +
//            ", receiverId=" + receiverId + ", sessionId=" + sessionId + ", streamId=" + streamId +
//            ", channel=" + channel);
    }

    private void receiverRemoved(
        final long receiverId, final int sessionId, final int streamId, final String channel, final int receiverCount)
    {
//        System.out.println("Receiver removed: receiverCount=" + receiverCount +
//            ", receiverId=" + receiverId + ", sessionId=" + sessionId + ", streamId=" + streamId +
//            ", channel=" + channel);
    }

    private long lastSetupSenderLimit(final long nowNs)
    {
        if (-1 != lastSetupSenderLimit)
        {
            if ((timeOfLastSetupNs + receiverTimeoutNs) - nowNs < 0)
            {
                lastSetupSenderLimit = -1;
            }
            else
            {
                return lastSetupSenderLimit;
            }
        }

        return Long.MAX_VALUE;
    }

    /**
     * 组播接收者状态快照，由 SM 驱动更新。
     *
     * <p>流控关键字段：
     * {@code lastPositionPlusWindow = lastPosition + receiverWindowLength}
     * 即接收者还能容纳的最大流位置，Publisher 不能超过这个值。
     */
    static final class Receiver
    {
        final int sessionId;
        final int streamId;
        final long receiverId;              // 唯一标识，来自 SM.receiverId（Subscriber 随机生成）
        long lastPosition;                  // 接收者已消费到的流位置（只增不减）
        long lastPositionPlusWindow;        // lastPosition + 接收窗口 = Publisher 可发送的上限
        long timeOfLastStatusMessageNs;     // 最后一次收到该接收者 SM 的时间（用于超时检测）
        boolean eosFlagged;                 // 接收者已关闭（收到 EOS SM），即将被移除

        Receiver(
            final long receiverId,
            final int sessionId,
            final int streamId,
            final long lastPosition,
            final long lastPositionPlusWindow,
            final long timeNs)
        {
            this.receiverId = receiverId;
            this.sessionId = sessionId;
            this.streamId = streamId;
            this.lastPosition = lastPosition;
            this.lastPositionPlusWindow = lastPositionPlusWindow;
            this.timeOfLastStatusMessageNs = timeNs;
            this.eosFlagged = false;
        }
    }
}
