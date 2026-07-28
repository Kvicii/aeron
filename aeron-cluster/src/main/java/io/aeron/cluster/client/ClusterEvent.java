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
package io.aeron.cluster.client;

import io.aeron.exceptions.AeronEvent;
import io.aeron.exceptions.AeronException;

/**
 * A means to capture a Cluster event of significance that does not require a stack trace, so it can be lighter-weight
 * and take up less space in a {@link org.agrona.concurrent.errors.DistinctErrorLog}.
 * <p>
 * 集群侧"记一笔但不抛栈"的载体, 继承 {@link AeronEvent} 故堆栈为空(填栈是构造异常的主要开销).
 * 默认 {@link io.aeron.exceptions.AeronException.Category#WARN}: 语义上是事件而非崩溃.
 * <p>
 * 集群里的典型用法是交给 {@code countedErrorHandler().onError(...)} 或直接
 * {@code errorLog.record(...)} —— 例如换主期间的超时、副本追赶失败、quorum 位置异常.
 * 这些都属于"预期内、可能高频"的情况, 需要落到错误日志供排障, 但不该为它付堆栈的代价.
 * <p>
 * 少数地方也直接 {@code throw} 它: 此时它是一个带消息的控制流信号, 由上层的错误处理器接住记账,
 * 排障时在 DistinctErrorLog 里看到的就是这条 message(没有栈, 靠 message 自带足够定位信息).
 */
public class ClusterEvent extends AeronEvent
{
    private static final long serialVersionUID = -3787117048989508866L;

    /**
     * Cluster event with provided message and {@link io.aeron.exceptions.AeronException.Category#WARN}.
     *
     * @param message to detail the event.
     */
    public ClusterEvent(final String message)
    {
        super(message, AeronException.Category.WARN);
    }

    /**
     * Cluster event with provided message and {@link io.aeron.exceptions.AeronException.Category}.
     *
     * @param message  to detail the event.
     * @param category of the event.
     */
    public ClusterEvent(final String message, final AeronException.Category category)
    {
        super(message, category);
    }
}
