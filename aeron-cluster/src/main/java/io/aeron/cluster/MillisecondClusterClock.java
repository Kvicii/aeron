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

import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * A {@link ClusterClock} implemented by calling {@link System#currentTimeMillis()}.
 * <p>
 * 默认的集群时钟, 毫秒精度. 覆写各个转换方法是为了绕开父接口"先取 time() 再换算"的默认路径:
 * 毫秒本身就是目标单位时直接返回, 省掉一次单位换算——这条路径每条消息都要走一次.
 * <p>
 * 毫秒对绝大多数业务够用, 且数值小、日志与快照里更紧凑. 需要更细粒度时间戳
 * （如按时间排序同一毫秒内的事件）才考虑 {@link NanosecondClusterClock}.
 */
public class MillisecondClusterClock implements ClusterClock
{
    /**
     * Default constructor.
     */
    public MillisecondClusterClock()
    {
    }

    /**
     * {@inheritDoc}
     */
    public long time()
    {
        return System.currentTimeMillis();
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
        return MILLISECONDS.toMicros(System.currentTimeMillis());
    }

    /**
     * {@inheritDoc}
     */
    public long timeNanos()
    {
        return MILLISECONDS.toNanos(System.currentTimeMillis());
    }

    /**
     * {@inheritDoc}
     */
    public long convertToNanos(final long time)
    {
        return MILLISECONDS.toNanos(time);
    }
}
