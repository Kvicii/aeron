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
package io.aeron.cluster.service;

import io.aeron.cluster.codecs.ClusterTimeUnit;

import java.util.concurrent.TimeUnit;

/**
 * A clock representing a number of {@link TimeUnit}s since 1 Jan 1970 UTC. Defaults to {@link TimeUnit#MILLISECONDS}.
 * <p>
 * This is the clock used to timestamp sequenced messages for the cluster log and timers. Implementations should
 * be efficient otherwise throughput of the cluster will be impacted due to frequency of use.
 * <p>
 * <b>集群时间</b>的来源. 要点不在于它怎么读时钟, 而在于读到的值<b>只被 leader 使用一次</b>:
 * leader 在把消息追加进日志时打上时间戳, 该时间戳随日志复制到所有节点,
 * 各节点重放时用的都是这个值. 因此 follower 上本类几乎不被调用,
 * 服务代码里更是绝不该直接调它——要取当前时间必须用 {@link Cluster#time()}, 那才是复制过来的集群时间.
 * <p>
 * 由此可知集群时间是<b>单调但不连续</b>的: 它只在 leader 追加日志时前进, 集群空闲时会"停住";
 * 重放历史日志时它更是回到过去. 业务若把它当墙上时钟用会有意外.
 * <p>
 * 时间单位是集群级配置（毫秒或纳秒, 见两个实现）, 必须<b>全集群一致</b>并写进快照,
 * 恢复时会校验——单位不同则同一个数值含义不同, 定时器与超时会整体错位.
 * <p>
 * 实现要足够快: 每条 ingress 消息都要调一次, 它在最热的路径上.
 */
@FunctionalInterface
public interface ClusterClock
{
    /**
     * The unit of time returned from the {@link #time()} method.
     *
     * @return the unit of time returned from the {@link #time()} method.
     */
    default TimeUnit timeUnit()
    {
        return TimeUnit.MILLISECONDS;
    }

    /**
     * The count of {@link #timeUnit()}s since 1 Jan 1970 UTC.
     *
     * @return the count of {@link #timeUnit()}s since 1 Jan 1970 UTC.
     */
    long time();

    /**
     * Get the current time in {@link TimeUnit#MILLISECONDS}.
     *
     * @return the current time in {@link TimeUnit#MILLISECONDS}.
     */
    default long timeMillis()
    {
        return timeUnit().toMillis(time());
    }

    /**
     * Get the current time in {@link TimeUnit#MICROSECONDS}.
     *
     * @return the current time in {@link TimeUnit#MICROSECONDS}.
     */
    default long timeMicros()
    {
        return timeUnit().toMicros(time());
    }

    /**
     * Get the current time in {@link TimeUnit#NANOSECONDS}.
     *
     * @return the current time in {@link TimeUnit#NANOSECONDS}.
     */
    default long timeNanos()
    {
        return timeUnit().toNanos(time());
    }

    /**
     * Convert given Cluster time to {@link TimeUnit#NANOSECONDS}.
     *
     * @param time to convert to nanoseconds.
     * @return time in {@link TimeUnit#NANOSECONDS}.
     */
    default long convertToNanos(final long time)
    {
        return timeUnit().toNanos(time);
    }

    /**
     * Map {@link TimeUnit} to a corresponding {@link ClusterTimeUnit}.
     *
     * @param timeUnit to map to a corresponding {@link ClusterTimeUnit}.
     * @return a corresponding {@link ClusterTimeUnit}.
     */
    static ClusterTimeUnit map(final TimeUnit timeUnit)
    {
        switch (timeUnit)
        {
            case MILLISECONDS:
                return ClusterTimeUnit.MILLIS;

            case MICROSECONDS:
                return ClusterTimeUnit.MICROS;

            case NANOSECONDS:
                return ClusterTimeUnit.NANOS;

            default:
                throw new IllegalArgumentException("unsupported time unit: " + timeUnit);
        }
    }

    /**
     * Map {@link ClusterTimeUnit} to a corresponding {@link TimeUnit}.
     *
     * @param clusterTimeUnit to map to a corresponding {@link TimeUnit}.
     * @return a corresponding {@link TimeUnit}, if {@link ClusterTimeUnit#NULL_VAL} is passed then defaults
     * to {@link TimeUnit#MILLISECONDS}.
     */
    static TimeUnit map(final ClusterTimeUnit clusterTimeUnit)
    {
        switch (clusterTimeUnit)
        {
            case NULL_VAL:
            case MILLIS:
                return TimeUnit.MILLISECONDS;

            case MICROS:
                return TimeUnit.MICROSECONDS;

            case NANOS:
                return TimeUnit.NANOSECONDS;
        }

        throw new IllegalArgumentException("unsupported time unit: " + clusterTimeUnit);
    }
}
