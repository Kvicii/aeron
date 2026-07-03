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
package io.aeron.driver.ext;

import io.aeron.driver.Configuration;
import io.aeron.driver.CongestionControl;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.media.UdpChannel;
import io.aeron.driver.status.PerImageIndicator;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.NanoClock;
import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.CountersManager;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

import static io.aeron.driver.CongestionControl.packOutcome;

/**
 * CUBIC 拥塞控制算法实现，通过动态调整接收窗口长度响应丢包。
 *
 * <p>参考：
 * <ul>
 *   <li><a href="https://tools.ietf.org/id/draft-rhee-tcpm-cubic-02.txt">CUBIC IETF 草案</a></li>
 *   <li><a href="https://dl.acm.org/doi/10.1145/1400097.1400105">CUBIC 原论文（Ha, Rhee, Xu 2008）</a></li>
 * </ul>
 *
 * <p>CUBIC 窗口函数：
 * <pre>
 *   W_cubic(T) = C(T - K)^3 + w_max
 *   K = cbrt(w_max * B / C)
 *
 *   w_max : 上次丢包前的窗口大小（包数，cwnd）
 *   T     : 距上次丢包的时间（秒）
 *   C = 0.4 : 缩放常数（控制凹/凸区增长速率）
 *   B = 0.2 : 乘性减小系数（丢包时 cwnd 减小为 cwnd*(1-B)）
 * </pre>
 *
 * <p>三阶段增长：
 * <ol>
 *   <li><b>凹区</b>（T &lt; K）：从减小后的窗口快速向 w_max 爬回（三次方曲线凹向上）</li>
 *   <li><b>拐点</b>（T ≈ K）：窗口到达 w_max，增长趋缓</li>
 *   <li><b>凸区</b>（T &gt; K）：探测新带宽，窗口继续以三次方增长</li>
 * </ol>
 * 例如 MTU=4K, max=128KB → w_max=32 MTU → K ≈ 2.5 秒。
 *
 * <p>与 TCP 兼容模式（{@link CubicCongestionControlConfiguration#TCP_MODE}）：
 * 凹区早期若 CUBIC 估算值小于 TCP 线性增长值，取 max 以保证不比标准 TCP 慢。
 */
public class CubicCongestionControl implements CongestionControl
{
    /**
     * URI 参数值标识：{@code aeron:udp?cc=cubic}
     */
    public static final String CC_PARAM_VALUE = "cubic";

    private static final long SECOND_IN_NS = TimeUnit.SECONDS.toNanos(1);
    /** 慢启动初始拥塞窗口（10 MTU，TCP 规范值）。 */
    private static final int INITCWND = 10;
    /** RTT 测量超时系数：测量间隔 = rttNs * 4。 */
    private static final int RTT_TIMEOUT_MULTIPLE = 4;

    /** CUBIC 缩放常数 C：控制窗口增长曲率，值越大恢复越快。 */
    private static final double C = 0.4;
    /** CUBIC 乘性减小系数 B：丢包时 cwnd 缩减为 cwnd*(1-B)。 */
    private static final double B = 0.2;

    private final int mtu;                    // 单个数据包最大长度
    private final int maxCwnd;                // 拥塞窗口上限（= maxWindowLength / mtu）
    private final int initialWindowLength;    // 初始窗口字节数（= INITCWND * mtu）
    private final int maxWindowLength;        // 最大窗口字节数（= maxCwnd * mtu）

    private double k;                         // CUBIC 时间常数 K = cbrt(w_max*B/C)
    private int w_max;                        // 上次丢包前的 cwnd（算法目标点）
    private int windowLength;                 // 当前窗口字节数（= cwnd * mtu）
    private int cwnd;                         // 当前拥塞窗口（以 MTU 为单位）

    private long lastUpdateTimestampNs;       // 最近一次窗口更新时间
    private long lastLossTimestampNs;         // 最近一次丢包时间（CUBIC 时间基准 T 的起点）
    private long lastRttTimestampNs = 0;      // 最近一次 RTT 测量时间
    private long rttNs;                       // 当前 RTT 估计值
    private long rttTimeoutNs;                // 下次 RTT 测量间隔
    private final long windowUpdateTimeoutNs; // 窗口更新最小间隔（= rttNs，避免每包调整）

    private final ErrorHandler errorHandler;
    private final AtomicCounter rttIndicator;     // 暴露给监控的 RTT 计数器
    private final AtomicCounter windowIndicator;  // 暴露给监控的窗口大小计数器

    /**
     * Construct a new {@link CongestionControl} instance for a received stream image using the Cubic algorithm.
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
    @SuppressWarnings("this-escape")
    public CubicCongestionControl(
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
        try
        {
            errorHandler = context.errorHandler();
            mtu = senderMtuLength;

            // 最大窗口 = min(channel 配置 OR context 默认, termLength/2)
            final int receiverWindowLength = 0 != udpChannel.receiverWindowLength() ?
                udpChannel.receiverWindowLength() : context.initialWindowLength();
            maxWindowLength = Configuration.receiverWindowLength(termLength, receiverWindowLength);

            maxCwnd = maxWindowLength / mtu;
            // 慢启动：初始 cwnd = min(10, maxCwnd)
            cwnd = Math.min(INITCWND, maxCwnd);
            this.initialWindowLength = cwnd * mtu;
            // 初始时 w_max 设为最大窗口，使算法从凹区（concave region）开始——
            // 即认为网络"最近刚从"最大窗口丢包过，首次增长遵循 TCP 友好曲线
            w_max = maxCwnd;
            k = StrictMath.cbrt((double)w_max * B / C);

            // 窗口更新频率 = RTT 级别，避免每数据包都调整（算法开销 vs 响应性的平衡）
            rttNs = CubicCongestionControlConfiguration.INITIAL_RTT_NS;
            windowUpdateTimeoutNs = rttNs;
            rttTimeoutNs = rttNs * RTT_TIMEOUT_MULTIPLE;

            rttIndicator = PerImageIndicator.allocate(
                context.tempBuffer(),
                "rcv-cc-cubic-rtt",
                countersManager,
                registrationId,
                sessionId,
                streamId,
                udpChannel.originalUriString());

            windowIndicator = PerImageIndicator.allocate(
                context.tempBuffer(),
                "rcv-cc-cubic-wnd",
                countersManager,
                registrationId,
                sessionId,
                streamId,
                udpChannel.originalUriString());

            windowLength = this.initialWindowLength;
            rttIndicator.setOrdered(0);
            windowIndicator.setOrdered(this.initialWindowLength);

            lastLossTimestampNs = nanoClock.nanoTime();
            lastUpdateTimestampNs = lastLossTimestampNs;
        }
        catch (final Exception ex)
        {
            close();
            throw ex;
        }
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        CloseHelper.close(errorHandler, rttIndicator);
        CloseHelper.close(errorHandler, windowIndicator);
    }

    /**
     * 是否应触发新一轮 RTT 测量：配置开启且距上次测量超过 rttTimeoutNs。
     *
     * <p>CUBIC 需要 RTT 来估算 TCP 兼容模式下的线性增长速率。
     */
    public boolean shouldMeasureRtt(final long nowNs)
    {
        return CubicCongestionControlConfiguration.MEASURE_RTT && ((lastRttTimestampNs + rttTimeoutNs) - nowNs < 0);
    }

    /**
     * RTT 请求已发出，记录时间戳（用于下次触发间隔计算）。
     */
    public void onRttMeasurementSent(final long nowNs)
    {
        lastRttTimestampNs = nowNs;
    }

    /**
     * 收到 RTT 测量响应：更新 RTT 估计，按新 RTT 调整下次测量间隔。
     *
     * <p>使用 {@code max(rtt, INITIAL_RTT)} 作为下限，防止 RTT 异常偏小导致测量过于频繁。
     */
    public void onRttMeasurement(final long nowNs, final long rttNs, final InetSocketAddress srcAddress)
    {
        lastRttTimestampNs = nowNs;
        this.rttNs = rttNs;
        rttIndicator.setOrdered(rttNs);
        rttTimeoutNs = Math.max(rttNs, CubicCongestionControlConfiguration.INITIAL_RTT_NS) * RTT_TIMEOUT_MULTIPLE;
    }

    /**
     * CUBIC 核心逻辑：根据丢包/时间推进调整 cwnd，返回新的窗口大小和是否强制发 SM。
     *
     * <p>三条路径：
     * <ol>
     *   <li><b>发生丢包</b>：乘性减小 cwnd，重算 K，强制发 SM 让 Sender 立即感知窗口收缩</li>
     *   <li><b>未丢包 + 间隔到期</b>：按 CUBIC 公式增长 cwnd，可选 TCP 兼容下限</li>
     *   <li><b>cwnd=1（最小窗口）且消费前进</b>：强制发 SM，避免饿死（窗口=1 时几乎没有 SM 触发机会）</li>
     * </ol>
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
        boolean forceStatusMessage = false;

        if (lossOccurred)
        {
            // 路径 1：丢包 → 乘性减小
            forceStatusMessage = true;
            w_max = cwnd;                                 // 记录丢包前窗口作为算法目标
            k = StrictMath.cbrt((double)w_max * B / C);   // 重算 K（三次方拐点时间）
            cwnd = Math.max(1, (int)(cwnd * (1.0 - B)));  // cwnd *= 0.8，至少保留 1
            windowLength = cwnd * mtu;
            windowIndicator.setOrdered(windowLength);

            lastLossTimestampNs = nowNs;                  // 重置 CUBIC 时间基准 T=0
        }
        else if (cwnd < maxCwnd && ((lastUpdateTimestampNs + windowUpdateTimeoutNs) - nowNs < 0))
        {
            // 路径 2：按 CUBIC 公式增长
            // W_cubic = C(T - K)^3 + w_max
            //   T < K → 凹区，从低点快速爬回 w_max
            //   T = K → 到达 w_max
            //   T > K → 凸区，探测新带宽（三次方加速）
            final double durationSinceDecr = (double)(nowNs - lastLossTimestampNs) / (double)SECOND_IN_NS;
            final double diffToK = durationSinceDecr - k;
            final double incr = C * diffToK * diffToK * diffToK;

            cwnd = Math.min(maxCwnd, w_max + (int)incr);

            // TCP 兼容模式：若 CUBIC 在凹区早期增长比标准 TCP Reno 还慢，
            // 则取 TCP 线性增长下限，保证至少不输 TCP（TCP-Friendly Region）
            if (CubicCongestionControlConfiguration.TCP_MODE && cwnd < w_max)
            {
                // W_tcp(t) = w_max * (1 - B) + 3 * B / (2 - B) * t / RTT
                //   线性增长曲线：每个 RTT 增加 3B/(2-B) ≈ 0.33 个 MTU
                final double rttInSeconds = (double)rttNs / (double)SECOND_IN_NS;
                final double wTcp = (double)w_max * (1.0 - B) +
                    ((3.0 * B / (2.0 - B)) * (durationSinceDecr / rttInSeconds));

                cwnd = Math.max(cwnd, (int)wTcp);
            }

            final int windowLength = cwnd * mtu;
            if (windowLength != this.windowLength)
            {
                this.windowLength = windowLength;
                windowIndicator.setOrdered(windowLength);
            }

            lastUpdateTimestampNs = nowNs;
        }
        else if (1 == cwnd && newConsumptionPosition > lastSmPosition)
        {
            // 路径 3：窗口已压到最小（1 MTU），此时普通 SM 触发阈值可能永远不满足。
            // 只要消费有进展，就强制发 SM 告知 Sender 可继续传输，避免死锁。
            forceStatusMessage = true;
        }

        return packOutcome(windowLength, forceStatusMessage);
    }

    /**
     * 初始窗口字节数（慢启动起点，= INITCWND × MTU）。
     */
    public int initialWindowLength()
    {
        return initialWindowLength;
    }

    /**
     * 窗口上限字节数（对应 maxCwnd × MTU，受 termLength/2 约束）。
     */
    public int maxWindowLength()
    {
        return maxWindowLength;
    }

    /**
     * 拥塞窗口上限（以 MTU 为单位），测试用。
     */
    int maxCongestionWindow()
    {
        return maxCwnd;
    }
}
