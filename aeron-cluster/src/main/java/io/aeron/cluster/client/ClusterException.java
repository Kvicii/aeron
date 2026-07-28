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

import io.aeron.exceptions.AeronException;

/**
 * Exceptions specific to Cluster operation.
 * <p>
 * 集群模块统一的 unchecked 异常, 与 {@link ClusterEvent} 是一对: 这个带完整堆栈(真异常),
 * 那个不带栈(只记账). 拿不准时的分界是——"需要有人去看栈找根因"用本类, "只需要留一条痕"用 ClusterEvent.
 * <p>
 * {@link io.aeron.exceptions.AeronException.Category} 决定上层反应: 默认 ERROR(能定位就纠正,
 * 否则按 FATAL 处理), FATAL 建议立刻终止进程以防状态损坏. 集群里典型场景是握手与协议校验失败
 * (schemaId 不匹配、版本不兼容、会话不存在), 这类错误必须炸出来, 不能静默继续.
 */
public class ClusterException extends AeronException
{
    private static final long serialVersionUID = -2688245045186545277L;

    /**
     * Default Cluster exception as {@link io.aeron.exceptions.AeronException.Category#ERROR}.
     */
    public ClusterException()
    {
    }

    /**
     * Cluster exception with provided message and {@link io.aeron.exceptions.AeronException.Category#ERROR}.
     *
     * @param message to detail the exception.
     */
    public ClusterException(final String message)
    {
        super(message);
    }

    /**
     * Cluster exception with a detailed message and provided {@link io.aeron.exceptions.AeronException.Category}.
     *
     * @param message  providing detail on the error.
     * @param category of the exception.
     */
    public ClusterException(final String message, final Category category)
    {
        super(message, category);
    }

    /**
     * Cluster exception with a detailed message, cause, and {@link io.aeron.exceptions.AeronException.Category#ERROR}.
     *
     * @param message providing detail on the error.
     * @param cause   of the error.
     */
    public ClusterException(final String message, final Throwable cause)
    {
        super(message, cause);
    }

    /**
     * Cluster exception with provided cause and {@link io.aeron.exceptions.AeronException.Category#ERROR}.
     *
     * @param cause of the error.
     */
    public ClusterException(final Throwable cause)
    {
        super(cause);
    }

    /**
     * Cluster exception with cause and provided {@link io.aeron.exceptions.AeronException.Category}.
     *
     * @param cause    of the error.
     * @param category of the exception.
     */
    public ClusterException(final Throwable cause, final Category category)
    {
        super(cause, category);
    }

    /**
     * Cluster exception with a detailed message, cause, and {@link io.aeron.exceptions.AeronException.Category}.
     *
     * @param message  providing detail on the error.
     * @param cause    of the error.
     * @param category of the exception.
     */
    public ClusterException(final String message, final Throwable cause, final Category category)
    {
        super(message, cause, category);
    }

    /**
     * Constructs a new Cluster exception with a detail message, cause, suppression enabled or disabled,
     * and writable stack trace enabled or disabled, in the category
     * {@link io.aeron.exceptions.AeronException.Category#ERROR}.
     *
     * @param message            providing detail on the error.
     * @param cause              of the error.
     * @param enableSuppression  is suppression enabled or not.
     * @param writableStackTrace is the stack trace writable or not.
     */
    public ClusterException(
        final String message, final Throwable cause, final boolean enableSuppression, final boolean writableStackTrace)
    {
        super(message, cause, enableSuppression, writableStackTrace);
    }
}
