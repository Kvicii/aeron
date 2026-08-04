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

import org.agrona.concurrent.AgentTerminationException;
import org.agrona.concurrent.OneToOneConcurrentArrayQueue;
import org.agrona.concurrent.status.AtomicCounter;

/**
 * Base for proxies that offer commands into an agent's command queue.
 * <p>
 * {@code SenderProxy} 与 {@code ReceiverProxy} 的公共基类: 持有目标线程的命令队列与失败计数器.
 * <p>
 * 关键取舍在<b>队列满时怎么办</b> —— 不阻塞、不丢弃, 而是计数并让上层把它当作背压
 * (conductor 因此暂停受理新的客户端命令), 使压力如实传导回客户端.
 */
abstract class CommandProxy
{
    final OneToOneConcurrentArrayQueue<Runnable> commandQueue;
    private final AtomicCounter failCount;

    CommandProxy(
        final OneToOneConcurrentArrayQueue<Runnable> commandQueue,
        final AtomicCounter failCount)
    {
        this.commandQueue = commandQueue;
        this.failCount = failCount;
    }

    final void offer(final Runnable cmd)
    {
        while (!commandQueue.offer(cmd))
        {
            if (!failCount.isClosed())
            {
                failCount.increment();
            }

            Thread.yield();
            if (Thread.currentThread().isInterrupted())
            {
                throw new AgentTerminationException("interrupted");
            }
        }
    }

    final boolean isApplyingBackpressure()
    {
        return commandQueue.remainingCapacity() < 1;
    }
}
