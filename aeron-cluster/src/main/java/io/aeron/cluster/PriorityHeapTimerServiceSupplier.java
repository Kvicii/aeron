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

import java.util.concurrent.TimeUnit;

/**
 * Supplies instances of the {@link PriorityHeapTimerService}.
 */
/**
 * Supplier of {@link PriorityHeapTimerService}.
 * <p>
 * 选<b>优先队列</b>实现的定时器: O(log n) 增删, 但<b>到期顺序严格按时间</b>且重启后可复现 ——
 * 集群要求确定性, 所以这是默认选择.
 */
public class PriorityHeapTimerServiceSupplier implements TimerServiceSupplier
{
    /**
     * Default constructor.
     */
    public PriorityHeapTimerServiceSupplier()
    {
    }

    /**
     * {@inheritDoc}
     */
    public TimerService newInstance(final TimeUnit timeUnit, final TimerService.TimerHandler timerHandler)
    {
        return new PriorityHeapTimerService(timerHandler);
    }
}
