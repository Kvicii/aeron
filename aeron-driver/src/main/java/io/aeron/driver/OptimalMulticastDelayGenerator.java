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

import java.util.concurrent.ThreadLocalRandom;

/**
 * Feedback delay used for NAKs as well as for some retransmission use cases.
 * <p>
 * Generates delay based on Optimal Multicast Feedback<br>
 * <a target="_blank" href="http://tools.ietf.org/html/rfc5401#page-13">http://tools.ietf.org/html/rfc5401#page-13</a>
 * <p>
 * {@code maxBackoffT} is max interval for delay
 * <p>
 * C version of the code:
 * <pre>{@code
 * double RandomBackoff(double maxBackoffT, double groupSize)
 * {
 *     double lambda = log(groupSize) + 1;
 *     double x = UniformRand(lambda / maxBackoffT) + lambda / (maxBackoffT * (exp(lambda) - 1));
 *     return ((maxBackoffT / lambda) * log(x * (exp(lambda) - 1) * (maxBackoffT / lambda)));
 * }
 * }</pre>
 * where {@code UniformRand(x)} is uniform distribution from {@code 0..max}
 * <p>
 * In this implementation's calculation:
 * <ul>
 *     <li>the {@code groupSize} is a constant (could be configurable as system property)</li>
 *     <li>{@code maxBackoffT} is a constant (could be configurable as system property)</li>
 *     <li>{@code GRTT} is a constant (could be configurable as a system property)</li>
 * </ul>
 * <p>
 * {@code N} (the expected number of feedback messages per RTT) is:<br>
 * {@code N = exp(1.2 * L / (2 * maxBackoffT / GRTT))}
 * <p>
 * <b>Assumptions:</b>
 * <p>
 * {@code maxBackoffT = K * GRTT (K >= 1)}
 * <p>
 * Recommended {@code K}:
 * <ul>
 *     <li>K = 4 for situations where responses come from multiple places (i.e. for NAKs, multiple retransmitters)</li>
 *     <li>K = 6 for situations where responses come from single places (i.e. for NAKs, source only retransmit)</li>
 * </ul>
 */
/**
 * 组播 NAK 反馈最优随机退避延迟生成器（实现 RFC 5401 §4.2 Optimal Multicast Feedback）。
 *
 * <p>为什么需要随机延迟？
 * 在组播中，N 个接收者同时发现丢包时若立即发 NAK，会导致 NAK 风暴。
 * 随机退避让各接收者错开 NAK 发送时间，第一个 NAK 触发重传后，
 * 其他接收者收到数据包即可取消待发的 NAK（NAK 抑制），理论上只产生 1 个 NAK。
 *
 * <p>延迟公式（预计算常量后简化为）：
 * <pre>
 *   x = Uniform(0, randMax) + baseX
 *   delay = constantT * ln(x * factorT)
 * </pre>
 * 等价于 RFC 5401 的 RandomBackoff 公式，常量在构造时预计算避免热路径中重复 exp/log 运算。
 *
 * <p>Aeron 默认值：
 * <ul>
 *   <li>maxBackoffT = 60,000,000 ns（60ms）</li>
 *   <li>groupSize = 10</li>
 *   <li>推荐 K=4（多点重传）或 K=6（单点重传），K = maxBackoffT / GRTT</li>
 * </ul>
 */
public class OptimalMulticastDelayGenerator implements FeedbackDelayGenerator
{
    // 以下四个值在构造时预计算，避免 generateDelayNs 热路径中重复调用 exp/log
    private final double randMax;    // λ/maxBackoffT，均匀随机数范围上界
    private final double baseX;      // λ/(maxBackoffT*(e^λ-1))，x 的最小值偏移（保证延迟 > 0）
    private final double constantT;  // maxBackoffT/λ，延迟的线性缩放因子
    private final double factorT;    // (e^λ-1)*(maxBackoffT/λ)，对数内的乘法因子

    /**
     * 构造延迟生成器，预计算公式常量。
     *
     * @param maxBackoffT 最大退避时间（纳秒），应为 K * GRTT（K≥1）
     * @param groupSize   预估组播接收者数量（影响 λ，进而影响延迟范围和分布）
     */
    public OptimalMulticastDelayGenerator(final double maxBackoffT, final double groupSize)
    {
        final double lambda = Math.log(groupSize) + 1;  // ln(N)+1，随组大小对数增长

        this.randMax = lambda / maxBackoffT;
        this.baseX = lambda / (maxBackoffT * (Math.exp(lambda) - 1));
        this.constantT = maxBackoffT / lambda;
        this.factorT = (Math.exp(lambda) - 1) * (maxBackoffT / lambda);
    }

    /**
     * {@inheritDoc}
     */
    public long generateDelayNs()
    {
        return (long)generateNewOptimalDelay();
    }

    /**
     * {@inheritDoc}
     */
    public boolean shouldFeedbackImmediately()
    {
        return false;
    }

    /**
     * Generate a new randomized delay value in the units of {@code maxBackoffT}}.
     *
     * @return delay in units of {@code maxBackoffT}.
     */
    public double generateNewOptimalDelay()
    {
        final double x = uniformRandom(randMax) + baseX;

        return constantT * Math.log(x * factorT);
    }

    /**
     * Return uniform random value in the range 0 to max.
     *
     * @param max of the random range
     * @return random value
     */
    public static double uniformRandom(final double max)
    {
        return ThreadLocalRandom.current().nextDouble() * max;
    }

    /**
     * {@inheritDoc}
     */
    public String toString()
    {
        return "OptimalMulticastDelayGenerator{" +
            "randMax=" + randMax +
            ", baseX=" + baseX +
            ", constantT=" + constantT +
            ", factorT=" + factorT +
            ", shouldFeedbackImmediately=" + shouldFeedbackImmediately() +
            '}';
    }
}
