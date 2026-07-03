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
 * 单播默认流控策略（Unicast Flow Control）。
 *
 * <p>核心规则：取所有 SM 反馈的右沿最大值作为 senderLimit。
 * <pre>
 *   senderLimit = max(senderLimit, consumptionPosition + receiverWindowLength)
 * </pre>
 *
 * <p>特点：
 * <ul>
 *   <li>不跟踪接收者列表（单播下只有一个接收者，无需维护）</li>
 *   <li>无空闲清理逻辑（onIdle 直接返回原值）</li>
 *   <li>永远 {@code hasRequiredReceivers == true}（单播不需要组大小概念）</li>
 *   <li>senderLimit 单调递增（Math.max 保证不回退）</li>
 * </ul>
 *
 * <p>与 {@link MaxMulticastFlowControl} 代码几乎一致——组播场景下 Max 策略等价于 Unicast，
 * 即 Publisher 以最快接收者的速度前进，慢接收者可能丢失数据。
 */
public class UnicastFlowControl implements FlowControl
{
    /**
     * 重传窗口倍数：单次 NAK 最多可重传 {@code receiverWindow * multiple} 字节。
     */
    private int retransmitReceiverWindowMultiple;

    /**
     * Default constructor.
     */
    public UnicastFlowControl()
    {
    }

    /**
     * 根据 SM 计算新的 senderLimit。
     *
     * <p>流程：
     * <ol>
     *   <li>将 SM 中的 (termId, termOffset) 组合成绝对流位置</li>
     *   <li>加上 receiverWindowLength 得到接收者窗口右沿</li>
     *   <li>与当前 senderLimit 取最大值（单调不减）</li>
     * </ol>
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
     * 单播无需特殊处理 SETUP 触发请求（没有组冷启动保护概念）。
     */
    public void onTriggerSendSetup(
        final StatusMessageFlyweight flyweight,
        final InetSocketAddress receiverAddress,
        final long timeNs)
    {
    }

    /**
     * 单播下 SETUP 发送不改变 senderLimit（无保护期逻辑）。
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
     * 单播不跟踪接收者，故不需要处理接收者错误。
     */
    public void onError(final ErrorFlyweight errorFlyweight, final InetSocketAddress receiverAddress, final long timeNs)
    {
    }

    /**
     * 初始化：仅解析 URI 中的 rrwm（重传窗口倍数）参数。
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
            context.unicastFlowControlRetransmitReceiverWindowMultiple()
        );
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
    }

    /**
     * 单播空闲循环无维护工作，直接返回当前 senderLimit。
     */
    public long onIdle(final long timeNs, final long senderLimit, final long senderPosition, final boolean isEos)
    {
        return senderLimit;
    }

    /**
     * 单播永远视为"已连接"（不依赖接收者数量判断）。
     */
    public boolean hasRequiredReceivers()
    {
        return true;
    }

    /**
     * 计算单次 NAK 的最大重传长度（复用 FlowControl 的通用算法）。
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
