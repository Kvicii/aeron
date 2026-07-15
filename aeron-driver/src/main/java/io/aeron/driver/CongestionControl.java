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

import java.net.InetSocketAddress;

/**
 * Receiver 侧拥塞控制(Congestion Control)策略接口, 决定 Status Message 中通告给 Sender 的接收窗口.
 *
 * <p>职责: Receiver 根据丢包、RTT 等信号动态调整 receiverWindow, 通过 SM 反馈给 Sender,
 * 间接影响 Sender 的 senderLimit. 窗口增大则允许更多未确认数据在途, 吞吐提升;
 * 窗口缩小则主动抑制 Sender, 避免网络过载丢包.
 *
 * <p>与流控({@link FlowControl})协作:
 * <pre>
 *   Receiver.CongestionControl → 计算 receiverWindow → 写入 SM
 *                                                          ↓
 *                              Sender.FlowControl.onStatusMessage(SM) → 更新 senderLimit
 * </pre>
 *
 * <p>内置实现:
 * <ul>
 *   <li>{@link StaticWindowCongestionControl}: 固定窗口, 不随丢包变化(默认, 低延迟场景)</li>
 *   <li>{@code CubicCongestionControl}(ext): CUBIC 算法, 基于丢包动态调整(类 TCP, 高吞吐场景)</li>
 * </ul>
 *
 * <p>返回值打包约定: {@link #onTrackRebuild} 的返回 long 通过 {@link #packOutcome}
 * 编码(低 32 位 = 窗口长度, 高 32 位 = 标志位), 避免返回对象导致的 GC 开销.
 */
public interface CongestionControl extends AutoCloseable
{
    /**
     * 强制立即发送 SM 的标志位(位于打包 long 的高 32 位).
     *
     * <p>通常在发生丢包或窗口收缩时设置, 让 Sender 尽快感知新的 receiverWindow.
     */
    int FORCE_STATUS_MESSAGE_BIT = 0x1;

    /**
     * 将窗口长度与 forceStatusMessage 标志打包到一个 long, 避免返回对象触发堆分配.
     *
     * <p>打包布局:
     * <pre>
     *   bit 63 ............... 32 | bit 31 ........... 0
     *       flags(含 FORCE_BIT)  |   receiverWindowLength
     * </pre>
     *
     * @param receiverWindowLength to go in the lower bits.
     * @param forceStatusMessage   to go in the higher bits.
     * @return the packed value.
     */
    static long packOutcome(final int receiverWindowLength, final boolean forceStatusMessage)
    {
        final int flags = forceStatusMessage ? FORCE_STATUS_MESSAGE_BIT : 0x0;

        return ((long)flags << 32) | receiverWindowLength;
    }

    /**
     * 从打包值中解出 receiverWindowLength(低 32 位).
     *
     * @param outcome as the packed value.
     * @return the receiver window length.
     */
    static int receiverWindowLength(final long outcome)
    {
        return (int)(outcome & 0xFFFFFFFFL);
    }

    /**
     * 从打包值中解出是否强制发送 SM 的标志(高 32 位的 FORCE_BIT).
     *
     * @param outcome which is packed containing the force status message flag.
     * @return true if the force status message bit has been set.
     */
    static boolean shouldForceStatusMessage(final long outcome)
    {
        return ((int)(outcome >>> 32) & FORCE_STATUS_MESSAGE_BIT) == FORCE_STATUS_MESSAGE_BIT;
    }

    /**
     * SM 发送阈值: 接收位置前进超过 {@code windowLength / 4} 时触发主动发送 SM.
     *
     * <p>避免对每个数据包都发 SM(浪费带宽), 也避免 SM 间隔太大导致 Sender 反馈延迟.
     *
     * @param windowLength to calculate the threshold from.
     * @return the threshold in the window after which a status message should be scheduled.
     */
    static int threshold(final int windowLength)
    {
        return windowLength >> 2;
    }

    /**
     * {@link Receiver} 轮询此方法决定是否向 Sender 发起 RTT 测量.
     *
     * <p>CUBIC 等基于 RTT 的算法需要定期测量网络往返时延以调整窗口;
     * Static 算法直接返回 false.
     *
     * @param nowNs in nanoseconds
     * @return true for should measure RTT now or false for no measurement
     */
    boolean shouldMeasureRtt(long nowNs);

    /**
     * {@link Receiver} 已发送 RTT 测量请求后回调, 记录发送时间.
     *
     * @param nowNs in nanoseconds.
     */
    void onRttMeasurementSent(long nowNs);

    /**
     * {@link Receiver} 收到 RTT 测量响应后回调, 更新 RTT 样本.
     *
     * @param nowNs      in nanoseconds
     * @param rttNs      to the Sender in nanoseconds
     * @param srcAddress of the Sender
     */
    void onRttMeasurement(long nowNs, long rttNs, InetSocketAddress srcAddress);

    /**
     * {@link DriverConductor} 在 {@link PublicationImage#trackRebuild(long)} 中调用,
     * 是拥塞控制的核心入口: 传入当前重建位置、HWM、丢包状态, 返回新的窗口长度.
     *
     * <p>关键参数:
     * <ul>
     *   <li>{@code newConsumptionPosition}: 应用层已消费位置(Subscriber 进度)</li>
     *   <li>{@code lastSmPosition}: 上次 SM 通告的位置</li>
     *   <li>{@code hwmPosition}: 已接收的最高水位(High Water Mark)</li>
     *   <li>{@code startingRebuildPosition / endingRebuildPosition}: 本轮重建区间</li>
     *   <li>{@code lossOccurred}: 是否在重建过程中发现了丢包</li>
     * </ul>
     *
     * @param nowNs                   current time
     * @param newConsumptionPosition  of the subscribers
     * @param lastSmPosition          of the image
     * @param hwmPosition             of the image
     * @param startingRebuildPosition of the rebuild
     * @param endingRebuildPosition   of the rebuild
     * @param lossOccurred            during rebuild
     * @return outcome of congestion control calculation containing window length and whether to force sending an SM.
     */
    long onTrackRebuild(
        long nowNs,
        long newConsumptionPosition,
        long lastSmPosition,
        long hwmPosition,
        long startingRebuildPosition,
        long endingRebuildPosition,
        boolean lossOccurred);

    /**
     * 新 {@link PublicationImage} 创建时的初始窗口长度.
     *
     * <p>CUBIC 用 {@code INITCWND * MTU}(类似 TCP 慢启动起点), Static 用配置值.
     *
     * @return initial window length for flow and congestion control.
     */
    int initialWindowLength();

    /**
     * 窗口长度的上限(一般为 {@code min(initialWindowLength, termLength/2)}).
     *
     * <p>约束窗口不超过 Term 半长, 避免窗口跨越 Term 边界导致位置计算复杂化.
     *
     * @return maximum window length for flow and congestion control.
     */
    int maxWindowLength();

    /**
     * {@inheritDoc}
     */
    void close();
}
