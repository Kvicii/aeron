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

import io.aeron.ChannelUri;
import io.aeron.driver.media.SendChannelEndpoint;
import org.agrona.concurrent.OneToOneConcurrentArrayQueue;
import org.agrona.concurrent.status.AtomicCounter;

import java.net.InetSocketAddress;

/**
 * Proxy for offering into the Sender Thread's command queue.
 * <p>
 * 与 {@link DriverConductorProxy} 反向: conductor 建好资源后经本类把"接管这条 publication"之类的命令
 * 投给 Sender 线程(单写单读队列 {@code OneToOneConcurrentArrayQueue}).
 * <p>
 * 队列满时计入 failCount 并<b>视为背压</b> —— conductor 会暂停受理新的客户端命令
 * (见 {@code notAcceptingClientCommands}), 让压力如实传导回客户端而不是在内部堆积.
 * ReceiverProxy 与本类同构.
 */
final class SenderProxy extends CommandProxy
{
    private Sender sender;

    SenderProxy(final OneToOneConcurrentArrayQueue<Runnable> commandQueue, final AtomicCounter failCount)
    {
        super(commandQueue, failCount);
    }

    void sender(final Sender sender)
    {
        this.sender = sender;
    }

    void registerSendChannelEndpoint(final SendChannelEndpoint channelEndpoint)
    {
        offer(() -> sender.onRegisterSendChannelEndpoint(channelEndpoint));
    }

    void closeSendChannelEndpoint(final SendChannelEndpoint channelEndpoint)
    {
        offer(() -> sender.onCloseSendChannelEndpoint(channelEndpoint));
    }

    void removeNetworkPublication(final NetworkPublication publication)
    {
        offer(() -> sender.onRemoveNetworkPublication(publication));
    }

    void newNetworkPublication(final NetworkPublication publication)
    {
        offer(() -> sender.onNewNetworkPublication(publication));
    }

    void addDestination(
        final SendChannelEndpoint channelEndpoint,
        final ChannelUri channelUri,
        final InetSocketAddress address,
        final long registrationId)
    {
        offer(() -> sender.onAddDestination(channelEndpoint, channelUri, address, registrationId));
    }

    void removeDestination(
        final SendChannelEndpoint channelEndpoint, final ChannelUri channelUri, final InetSocketAddress address)
    {
        offer(() -> sender.onRemoveDestination(channelEndpoint, channelUri, address));
    }

    void removeDestination(
        final SendChannelEndpoint channelEndpoint, final long destinationRegistrationId)
    {
        offer(() -> sender.onRemoveDestination(channelEndpoint, destinationRegistrationId));
    }

    void onResolutionChange(
        final SendChannelEndpoint channelEndpoint, final String endpoint, final InetSocketAddress newAddress)
    {
        offer(() -> sender.onResolutionChange(channelEndpoint, endpoint, newAddress));
    }
}
