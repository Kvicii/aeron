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

import org.agrona.collections.Long2LongHashMap;

/**
 * Tracks liveness of receivers by their receiver id for a publication.
 * <p>
 * 按 receiverId 记录各接收者最近一次发 SM 的时间. 用途是判断某个接收者是否还在 ——
 * 组播木桶流控据此把久无音讯的接收者<b>移出跟踪</b>, 否则一个挂掉的接收者会永久把发送速度卡在 0.
 */
class ReceiverLivenessTracker
{
    private static final int MISSING_VALUE = -1;

    private final Long2LongHashMap lastSmTimestampNsByReceiverIdMap = new Long2LongHashMap(MISSING_VALUE);

    public boolean hasReceivers()
    {
        return !lastSmTimestampNsByReceiverIdMap.isEmpty();
    }

    public void onStatusMessage(final long receiverId, final long nowNs)
    {
        lastSmTimestampNsByReceiverIdMap.put(receiverId, nowNs);
    }

    public boolean onRemoteClose(final long receiverId)
    {
        return MISSING_VALUE != lastSmTimestampNsByReceiverIdMap.remove(receiverId);
    }

    public void onIdle(final long nowNs, final long timeoutNs)
    {
        final long timeoutThresholdNs = nowNs - timeoutNs;
        final Long2LongHashMap.EntryIterator iterator = lastSmTimestampNsByReceiverIdMap.entrySet().iterator();
        while (iterator.hasNext())
        {
            iterator.next();
            if (iterator.getLongValue() <= timeoutThresholdNs)
            {
                iterator.remove();
            }
        }
    }
}
