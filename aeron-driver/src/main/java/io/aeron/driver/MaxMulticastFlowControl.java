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

import io.aeron.driver.media.UdpChannel;
import io.aeron.protocol.ErrorFlyweight;
import io.aeron.protocol.SetupFlyweight;
import io.aeron.protocol.StatusMessageFlyweight;
import org.agrona.concurrent.status.CountersManager;

import java.net.InetSocketAddress;

import static io.aeron.logbuffer.LogBufferDescriptor.computePosition;

/**
 * 组播默认流控策略（Max Multicast Flow Control）。
 *
 * <p>核心规则：与 {@link UnicastFlowControl} 一致——取所有 SM 反馈的最大右沿作为 senderLimit，
 * 不跟踪接收者列表。换言之，Publisher 按<b>最快接收者</b>的节奏前进。
 *
 * <p>后果：慢接收者可能丢失数据。适用于：
 * <ul>
 *   <li>实时性优先、允许丢数据的场景（行情、遥测）</li>
 *   <li>接收者性能相近、无需等待最慢者</li>
 *   <li>URI 指定 {@code aeron:udp?fc=max}（或不指定，默认即为 max）</li>
 * </ul>
 *
 * <p>相反场景（要求可靠交付给所有接收者）应使用 {@link MinMulticastFlowControl}（木桶流控）。
 */
public class MaxMulticastFlowControl implements FlowControl
{
    /**
     * URI 参数值标识：{@code aeron:udp?fc=max}
     */
    public static final String FC_PARAM_VALUE = "max";

    /**
     * 单次 NAK 的重传窗口倍数（=  receiverWindow × multiple）。
     */
    private int retransmitReceiverWindowMultiple;

    /**
     * Default constructor.
     */
    public MaxMulticastFlowControl()
    {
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
    }

    /**
     * 根据 SM 更新 senderLimit：取接收者窗口右沿与当前 senderLimit 的最大值。
     *
     * <p>任何接收者的新 SM 都可能推高 senderLimit，但不会下拉——即使慢接收者反馈滞后，
     * Publisher 也不会等它。
     */
    public long onStatusMessage(
        final StatusMessageFlyweight flyweight,
        final InetSocketAddress receiverAddress,
        final long senderLimit,
        final int initialTermId,
        final int positionBitsToShift,
        final long timeNs)
    {
        final long position = computePosition(
            flyweight.consumptionTermId(),
            flyweight.consumptionTermOffset(),
            positionBitsToShift,
            initialTermId);

        return Math.max(senderLimit, position + flyweight.receiverWindowLength());
    }

    /**
     * {@inheritDoc}
     */
    public void onTriggerSendSetup(
        final StatusMessageFlyweight flyweight,
        final InetSocketAddress receiverAddress,
        final long timeNs)
    {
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
        return senderLimit;
    }

    /**
     * {@inheritDoc}
     */
    public long onIdle(final long timeNs, final long senderLimit, final long senderPosition, final boolean isEos)
    {
        return senderLimit;
    }

    /**
     * {@inheritDoc}
     */
    public void onError(final ErrorFlyweight errorFlyweight, final InetSocketAddress receiverAddress, final long timeNs)
    {
    }

    /**
     * {@inheritDoc}
     */
    public boolean hasRequiredReceivers()
    {
        return true;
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
}
