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
import io.aeron.protocol.ErrorFlyweight;
import io.aeron.protocol.SetupFlyweight;
import io.aeron.protocol.StatusMessageFlyweight;
import org.agrona.concurrent.status.CountersManager;

import java.net.InetSocketAddress;

/**
 * Sender 侧流控（Flow Control）策略接口，由 {@link Sender} 在每条流上调用。
 *
 * <p>职责：根据接收者反馈的 Status Message（SM），计算 Publisher 的发送上限
 * {@code senderLimit}——Publisher 只能发送到该位置之前的数据，超过则退避（back-pressure）。
 *
 * <p>核心思想：接收者通过定期发送 SM 报告自身消费位置和可接受窗口大小，
 * Sender 根据这些反馈约束自己的发送速率，防止压垮慢接收者。
 *
 * <p>与拥塞控制（{@link CongestionControl}）的区别：
 * <ul>
 *   <li>流控 = <b>Sender 侧</b>，基于接收者反馈限制发送速率（避免接收端缓冲区溢出）</li>
 *   <li>拥塞控制 = <b>Receiver 侧</b>，基于丢包/RTT 调整通告窗口（避免网络拥塞）</li>
 * </ul>
 *
 * <p>内置实现：
 * <ul>
 *   <li>{@link UnicastFlowControl}：单播，取所有 SM 的右沿最大值（不跟踪接收者）</li>
 *   <li>{@link MaxMulticastFlowControl}：组播，同 Unicast 策略（不跟踪接收者，最快者主导）</li>
 *   <li>{@link MinMulticastFlowControl}：组播，木桶原则（最慢接收者主导）</li>
 *   <li>{@link TaggedMulticastFlowControl}：组播，仅跟踪带指定 tag 的接收者</li>
 *   <li>{@link PreferredMulticastFlowControl}：已废弃，用 Tagged 代替</li>
 * </ul>
 */
public interface FlowControl extends AutoCloseable
{
    /**
     * 计算单次 NAK 重传的最大长度（对 resendLength 做上限截断）。
     *
     * <p>取以下三者的最小值：
     * <ol>
     *   <li>{@code resendLength}：NAK 请求的重传字节数</li>
     *   <li>{@code termBufferLength - termOffset}：当前 Term 剩余空间（不能跨 Term 重传）</li>
     *   <li>{@code receiverWindowLength * retransmitReceiverWindowMultiple}：估算窗口 × 倍数</li>
     * </ol>
     *
     * <p>该限制避免一次 NAK 触发海量重传数据挤爆网络。
     */
    static int calculateRetransmissionLength(
        final int resendLength,
        final int termBufferLength,
        final int termOffset,
        final int retransmitReceiverWindowMultiple)
    {
        final int lengthToEndOfTerm = termBufferLength - termOffset;
        final int estimatedRetransmitLength = Configuration.receiverWindowLength(
            termBufferLength, Configuration.INITIAL_WINDOW_LENGTH_DEFAULT) * retransmitReceiverWindowMultiple;

        return (lengthToEndOfTerm < estimatedRetransmitLength) ?
            Math.min(lengthToEndOfTerm, resendLength) : Math.min(estimatedRetransmitLength, resendLength);
    }

    /**
     * 从 channel URI 中解析 {@code rrwm:} 参数作为重传窗口倍数，缺省则用传入默认值。
     *
     * <p>URI 示例：{@code aeron:udp?fc=min,rrwm:2}（重传最多 2 个 receiverWindow）。
     * 倍数越大，单次 NAK 可触发的重传越多（吞吐高但可能突发），反之更平滑。
     */
    static int retransmitReceiverWindowMultiple(
        final UdpChannel udpChannel, final int defaultRetransmitReceiverWindowMultiple)
    {
        final String fcValue = udpChannel.channelUri().get(CommonContext.FLOW_CONTROL_PARAM_NAME);
        if (fcValue != null)
        {
            for (final String arg : fcValue.split(","))
            {
                if (arg.startsWith("rrwm:"))
                {
                    final int rrwm = Integer.parseInt(arg.substring("rrwm:".length()));
                    if (rrwm <= 0)
                    {
                        throw new IllegalArgumentException("Invalid retransmit receiver window multiple: " + rrwm);
                    }
                    return rrwm;
                }
            }
        }
        return defaultRetransmitReceiverWindowMultiple;
    }

    /**
     * 收到接收者发来的 Status Message（SM）后调用，更新 senderLimit。
     *
     * <p>这是流控最核心的入口：SM 携带接收者消费位置和接收窗口，Sender 据此调整发送上限。
     *
     * @return 新的 senderLimit，Sender 不得发送到该位置之后。
     */
    long onStatusMessage(
        StatusMessageFlyweight flyweight,
        InetSocketAddress receiverAddress,
        long senderLimit,
        int initialTermId,
        int positionBitsToShift,
        long timeNs);

    /**
     * 当收到的 SM 请求重发 SETUP 帧（通常是新接收者冷启动）时调用。
     *
     * <p>常见场景：晚加入的 Subscriber 错过了最初的 SETUP，通过 SM 的 SEND_SETUP_FLAG
     * 请求 Publisher 重发 SETUP 让它获取流元数据。
     */
    void onTriggerSendSetup(
        StatusMessageFlyweight flyweight,
        InetSocketAddress receiverAddress,
        long timeNs);

    /**
     * Sender 发送 SETUP 帧时回调，记录 SETUP 发送上下文（用于新接收者冷启动保护期）。
     *
     * <p>Min 流控实现中会记录 lastSetupSenderLimit，在 receiverTimeoutNs 内
     * 限制 senderLimit 不超过该值，给新接收者留出追赶的余地。
     */
    long onSetup(
        SetupFlyweight flyweight,
        long senderLimit,
        long senderPosition,
        int positionBitsToShift,
        long timeNs);

    /**
     * 收到接收者发来的错误帧时调用（接收者主动上报异常，例如订阅侧关闭、资源限制等）。
     *
     * <p>Min 流控实现会将对应接收者标记为 eosFlagged，后续 onIdle 会将其移除。
     */
    void onError(ErrorFlyweight errorFlyweight, InetSocketAddress receiverAddress, long timeNs);

    /**
     * 流建立时初始化流控策略（解析 URI 参数、分配监控计数器等）。
     */
    void initialize(
        MediaDriver.Context context,
        CountersManager countersManager,
        UdpChannel udpChannel,
        int streamId,
        int sessionId,
        long registrationId,
        int initialTermId,
        int termBufferLength);

    /**
     * Sender 空闲循环时周期性调用，执行维护（如清理超时接收者）并返回当前 senderLimit。
     *
     * <p>Min 流控在此清理 {@code receiverTimeoutNs} 内未发送 SM 的接收者，
     * 并重新计算最小窗口上沿作为 senderLimit。
     */
    long onIdle(long timeNs, long senderLimit, long senderPosition, boolean isEos);

    /**
     * 流控组的必需接收者数量是否已达到（用于判断 Publication 是否 connected）。
     *
     * <p>Min 流控要求 {@code receivers.length >= groupMinSize}；
     * Unicast/Max 永远返回 true。
     */
    boolean hasRequiredReceivers();

    /**
     * 单次 NAK 可重传的最大窗口长度（通常为 {@code receiverWindow * multiple}，
     * 且不跨 Term 边界）。
     */
    int maxRetransmissionLength(int termOffset, int resendLength, int termBufferLength, int mtuLength);

    /**
     * {@inheritDoc}
     */
    void close();
}
