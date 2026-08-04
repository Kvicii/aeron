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
package io.aeron.driver.ext;

import io.aeron.driver.MediaDriver;
import io.aeron.driver.SendChannelEndpointSupplier;
import io.aeron.driver.media.SendChannelEndpoint;
import io.aeron.driver.media.UdpChannel;
import org.agrona.concurrent.status.AtomicCounter;

/**
 * Supply a debug implementation of a {@link SendChannelEndpoint} for testing loss.
 */
/**
 * Supplier of {@link DebugSendChannelEndpoint} for loss simulation.
 * <p>
 * 把发送端点换成带丢包注入的版本. 配置上替换 supplier 即可, 无需改动 driver 主逻辑.
 */
public class DebugSendChannelEndpointSupplier implements SendChannelEndpointSupplier
{
    /**
     * Create a supplier for the DebugSendChannelEndpoint.
     */
    public DebugSendChannelEndpointSupplier()
    {
    }

    /**
     * Supply a new instance of a {@link DebugSendChannelEndpoint} for testing loss.
     *
     * @param udpChannel      on which the sender will send.
     * @param statusIndicator for the channel.
     * @param context         for the configuration of the driver.
     * @return a new instance of a {@link DebugSendChannelEndpoint} for testing loss.
     */
    public SendChannelEndpoint newInstance(
        final UdpChannel udpChannel, final AtomicCounter statusIndicator, final MediaDriver.Context context)
    {
        return new DebugSendChannelEndpoint(udpChannel, statusIndicator, context);
    }
}
