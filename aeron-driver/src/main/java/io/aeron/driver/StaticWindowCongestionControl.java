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
import org.agrona.concurrent.NanoClock;
import org.agrona.concurrent.status.CountersManager;

import java.net.InetSocketAddress;

/**
 * 静态窗口拥塞控制(默认策略).
 *
 * <p>窗口大小在 Image 建立时一次性确定, 此后<b>永不变化</b>:
 * <pre>
 *   window = min(initialWindowLength, termLength / 2)
 * </pre>
 * 即窗口不超过 Term 半长, 且通常等于配置的初始窗口(默认 128KB).
 *
 * <p>特点:
 * <ul>
 *   <li>零开销: 构造时计算一次, 后续所有调用返回缓存的 ccOutcome</li>
 *   <li>无 RTT 测量: {@link #shouldMeasureRtt} 永远返回 false</li>
 *   <li>丢包不触发窗口缩减: {@link #onTrackRebuild} 忽略 lossOccurred 标志</li>
 * </ul>
 *
 * <p>适用场景:
 * <ul>
 *   <li>低延迟、稳定网络(数据中心内部)</li>
 *   <li>希望 Sender 速率尽量稳定, 不因偶发丢包抖动</li>
 *   <li>接收者处理能力足够, 丢包由 NAK 重传机制兜底</li>
 * </ul>
 *
 * <p>动态调整场景改用 {@code CubicCongestionControl}(URI: {@code cc=cubic}).
 */
public class StaticWindowCongestionControl implements CongestionControl
{
    /**
     * URI 参数值标识: {@code aeron:udp?cc=static}(也是默认值).
     */
    public static final String CC_PARAM_VALUE = "static";

    /**
     * 预计算好的打包结果(低 32 位 = 窗口长度, FORCE_STATUS_MESSAGE_BIT 恒为 0).
     */
    private final long ccOutcome;

    /**
     * 构造时计算最终窗口大小: 取 channel URI 中的 rcv-wnd 或 context 默认值,
     * 再与 termLength/2 取小值, 确保窗口不跨 Term.
     *
     * @param registrationId  for the publication image.
     * @param udpChannel      for the publication image.
     * @param streamId        for the publication image.
     * @param sessionId       for the publication image.
     * @param termLength      for the publication image.
     * @param senderMtuLength for the publication image.
     * @param controlAddress  for the publication image.
     * @param sourceAddress   for the publication image.
     * @param nanoClock       for the precise timing.
     * @param context         for configuration options applied in the driver.
     * @param countersManager for the driver.
     */
    public StaticWindowCongestionControl(
        final long registrationId,
        final UdpChannel udpChannel,
        final int streamId,
        final int sessionId,
        final int termLength,
        final int senderMtuLength,
        final InetSocketAddress controlAddress,
        final InetSocketAddress sourceAddress,
        final NanoClock nanoClock,
        final MediaDriver.Context context,
        final CountersManager countersManager)
    {
        final int initialWindowLength = udpChannel.receiverWindowLength() != 0 ?
            udpChannel.receiverWindowLength() : context.initialWindowLength();

        ccOutcome = CongestionControl.packOutcome(
            Configuration.receiverWindowLength(termLength, initialWindowLength), false);
    }

    /**
     * {@inheritDoc}
     * <p>
     * 无资源需释放.
     */
    public void close()
    {
    }

    /**
     * {@inheritDoc}
     * <p>
     * 静态窗口不需要 RTT 信号, 永远不测量.
     */
    public boolean shouldMeasureRtt(final long nowNs)
    {
        return false;
    }

    /**
     * {@inheritDoc}
     * <p>
     * 无 RTT 测量, 空实现.
     */
    public void onRttMeasurementSent(final long nowNs)
    {
    }

    /**
     * {@inheritDoc}
     * <p>
     * 无 RTT 测量, 空实现.
     */
    public void onRttMeasurement(final long nowNs, final long rttNs, final InetSocketAddress srcAddress)
    {
    }

    /**
     * {@inheritDoc}
     * <p>
     * 不论是否丢包, 始终返回相同的窗口大小(FORCE_BIT=0, 不强制发 SM).
     */
    public long onTrackRebuild(
        final long nowNs,
        final long newConsumptionPosition,
        final long lastSmPosition,
        final long hwmPosition,
        final long startingRebuildPosition,
        final long endingRebuildPosition,
        final boolean lossOccurred)
    {
        return ccOutcome;
    }

    /**
     * {@inheritDoc}
     * <p>
     * 静态窗口: 初始值 == 最大值.
     */
    public int initialWindowLength()
    {
        return CongestionControl.receiverWindowLength(ccOutcome);
    }

    /**
     * {@inheritDoc}
     * <p>
     * 静态窗口: 最大值 == 初始值.
     */
    public int maxWindowLength()
    {
        return CongestionControl.receiverWindowLength(ccOutcome);
    }
}
