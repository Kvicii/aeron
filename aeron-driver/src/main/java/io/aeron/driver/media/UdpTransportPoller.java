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
package io.aeron.driver.media;

import org.agrona.ErrorHandler;
import org.agrona.nio.TransportPoller;

/**
 * Encapsulates the polling of a number of {@link UdpChannelTransport}s using whatever means provides the
 * lowest latency.
 */
/**
 * Base for polling UDP transports for received frames.
 * <p>
 * 收包轮询的抽象基类, 两个实现: {@code DataTransportPoller}(Receiver 线程收数据与 SETUP)
 * 与 {@code ControlTransportPoller}(Sender 线程收 SM/NAK/RTT 等控制回包).
 * <p>
 * 复用 Agrona 的 {@code TransportPoller}: socket 少时<b>直接逐个轮询</b>(避开 Selector 的系统调用开销),
 * 多到超过阈值才退回 Selector —— 这是低延迟场景常见的取舍.
 */
public abstract class UdpTransportPoller extends TransportPoller
{
    /**
     * {@link ErrorHandler} which can be used to log errors and continue.
     */
    protected final ErrorHandler errorHandler;

    /**
     * Construct a new {@link TransportPoller} with an {@link ErrorHandler} for logging.
     *
     * @param errorHandler which can be used to log errors and continue.
     */
    public UdpTransportPoller(final ErrorHandler errorHandler)
    {
        this.errorHandler = errorHandler;
    }

    /**
     * Explicit event loop processing as a poll.
     *
     * @return the number of frames processed.
     */
    public abstract int pollTransports();
}
