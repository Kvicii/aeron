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
package io.aeron.agent;

import net.bytebuddy.asm.Advice;

import java.net.InetAddress;
import java.net.InetSocketAddress;

import static io.aeron.agent.DriverEventCode.*;
import static io.aeron.agent.DriverEventLogger.LOGGER;

/**
 * ByteBuddy advice woven into media driver methods to emit events.
 * <p>
 * driver 的插桩点集合(与 {@code ClusterInterceptor} 同构): 每个内部类对应一处被拦截的行为 ——
 * 帧收发、命令处理、Image 与 Publication 的建立与移除.
 * <p>
 * advice 必须<b>极简且不抛异常</b>: 它运行在 driver 的收发热路径上, 任何额外开销都会直接变成延迟,
 * 任何异常都会破坏被插桩的方法. 因此只做编码写环形缓冲, 解码留给读取侧.
 */
class DriverInterceptor
{
    static class UntetheredSubscriptionStateChange
    {
        @Advice.OnMethodEnter
        static <E extends Enum<E>> void logStateChange(
            final E oldState, final E newState, final long subscriptionId, final int streamId, final int sessionId)
        {
            LOGGER.logUntetheredSubscriptionStateChange(oldState, newState, subscriptionId, streamId, sessionId);
        }
    }

    static class NameResolution
    {
        static class NeighborAdded
        {
            @Advice.OnMethodEnter
            static void neighborAdded(final long nowMs, final InetSocketAddress address)
            {
                LOGGER.logAddress(NAME_RESOLUTION_NEIGHBOR_ADDED, address);
            }
        }

        static class NeighborRemoved
        {
            @Advice.OnMethodEnter
            static void neighborRemoved(final long nowMs, final InetSocketAddress address)
            {
                LOGGER.logAddress(NAME_RESOLUTION_NEIGHBOR_REMOVED, address);
            }
        }

        static class Resolve
        {
            @Advice.OnMethodEnter
            static void logResolve(
                final String resolverName,
                final long durationNs,
                final String name,
                final boolean isReResolution,
                final InetAddress address)
            {
                LOGGER.logResolve(resolverName, durationNs, name, isReResolution, address);
            }
        }

        static class Lookup
        {
            @Advice.OnMethodEnter
            static void logLookup(
                final String resolverName,
                final long durationNs,
                final String name,
                final boolean isReLookup,
                final String resolvedName)
            {
                LOGGER.logLookup(resolverName, durationNs, name, isReLookup, resolvedName);
            }
        }

        static class HostName
        {
            @Advice.OnMethodEnter
            static void logHostName(
                final long durationNs,
                final String hostName)
            {
                LOGGER.logHostName(durationNs, hostName);
            }
        }
    }

    static class FlowControl
    {
        static class ReceiverAdded
        {
            @Advice.OnMethodEnter
            static void receiverAdded(
                final long receiverId,
                final int sessionId,
                final int streamId,
                final String channel,
                final int receiverCount)
            {
                LOGGER.logFlowControlReceiver(
                    FLOW_CONTROL_RECEIVER_ADDED, receiverId, sessionId, streamId, channel, receiverCount);
            }
        }

        static class ReceiverRemoved
        {
            @Advice.OnMethodEnter
            static void receiverRemoved(
                final long receiverId,
                final int sessionId,
                final int streamId,
                final String channel,
                final int receiverCount)
            {
                LOGGER.logFlowControlReceiver(
                    FLOW_CONTROL_RECEIVER_REMOVED, receiverId, sessionId, streamId, channel, receiverCount);
            }
        }
    }

    static class Revoke
    {
        static class PublicationRevoke
        {
            @Advice.OnMethodEnter
            static void logRevoke(
                final long revokedPos,
                final int sessionId,
                final int streamId,
                final String channel)
            {
                LOGGER.logPublicationRevoke(revokedPos, sessionId, streamId, channel);
            }
        }

        static class PublicationImageRevoke
        {
            @Advice.OnMethodEnter
            static void logRevoke(
                final long revokedPos,
                final int sessionId,
                final int streamId,
                final String channel)
            {
                LOGGER.logPublicationImageRevoke(revokedPos, sessionId, streamId, channel);
            }
        }
    }
}
