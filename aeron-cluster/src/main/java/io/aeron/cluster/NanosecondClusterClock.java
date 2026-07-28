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
package io.aeron.cluster;

import io.aeron.cluster.service.ClusterClock;
import org.agrona.concurrent.HighResolutionClock;

import java.util.concurrent.TimeUnit;

/**
 * A {@link ClusterClock} implemented by calling {@link HighResolutionClock#epochNanos()}.
 * <p>
 * 纳秒精度的集群时钟, 用于需要细粒度时间戳的场景.
 * <p>
 * 注意 {@code epochNanos()} 是<b>epoch 纳秒</b>（自 1970 起算的绝对时间）,
 * 不是 {@code System.nanoTime()} 那种只能做差值的相对值——集群时间戳要跨节点跨重启有意义,
 * 必须是绝对时间.
 * <p>
 * 选它之前掂量两点: 取纳秒时间的开销高于 {@code currentTimeMillis()}, 而这是每条消息都要付的;
 * 且时间单位一经选定就<b>写进快照且全集群绑定</b>, 事后更换需要重建集群.
 */
public class NanosecondClusterClock implements ClusterClock
{
    /**
     * Default constructor.
     */
    public NanosecondClusterClock()
    {
    }

    /**
     * {@inheritDoc}
     */
    public TimeUnit timeUnit()
    {
        return TimeUnit.NANOSECONDS;
    }

    /**
     * {@inheritDoc}
     */
    public long time()
    {
        return HighResolutionClock.epochNanos();
    }

    /**
     * {@inheritDoc}
     */
    public long timeMillis()
    {
        return System.currentTimeMillis();
    }

    /**
     * {@inheritDoc}
     */
    public long timeMicros()
    {
        return HighResolutionClock.epochMicros();
    }

    /**
     * {@inheritDoc}
     */
    public long timeNanos()
    {
        return HighResolutionClock.epochNanos();
    }

    /**
     * {@inheritDoc}
     */
    public long convertToNanos(final long time)
    {
        return time;
    }
}
