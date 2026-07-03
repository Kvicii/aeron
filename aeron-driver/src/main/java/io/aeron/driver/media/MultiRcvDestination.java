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

import io.aeron.CommonContext;
import io.aeron.driver.DriverConductorProxy;
import org.agrona.collections.ArrayUtil;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.PortUnreachableException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import static io.aeron.driver.media.ReceiveChannelEndpoint.DESTINATION_ADDRESS_TIMEOUT;
import static io.aeron.driver.media.UdpChannelTransport.onSendError;

/**
 * MDS（Multi-Destination Subscription）接收端的多传输管理。
 *
 * <p>MDS 场景：Subscriber 订阅来自多个 Publisher 地址的数据流（与 MDC 相反）。
 * 每个 Publisher 地址对应一个 {@link ReceiveDestinationTransport}（独立 socket），
 * 本类管理这些 transport 的生命周期，并将 SM/NAK 等控制帧发回给各 Publisher。
 *
 * <p>transports 数组设计：
 * 采用稀疏数组（可含 null），移除 transport 时置 null 而非移动元素，
 * 避免 transportIndex 失效（ImageConnection 中记录了 transportIndex，依赖其稳定性）。
 *
 * <p>与 SendChannelEndpoint 的对应关系：
 * <pre>
 *   MDC Publisher → MultiSndDestination（一个 socket，向多个 Subscriber 发数据）
 *   MDS Subscriber → MultiRcvDestination（多个 socket，从多个 Publisher 接收数据）
 * </pre>
 */
final class MultiRcvDestination
{
    private static final ReceiveDestinationTransport[] EMPTY_TRANSPORTS = new ReceiveDestinationTransport[0];

    // 稀疏数组：transportIndex 与 ImageConnection.transportIndex 对应，不能随意移位
    private ReceiveDestinationTransport[] transports = EMPTY_TRANSPORTS;

    void closeTransports(final ReceiveChannelEndpoint endpoint, final DataTransportPoller poller)
    {
        for (final ReceiveDestinationTransport transport : transports)
        {
            if (null != transport)
            {
                poller.cancelRead(endpoint, transport);
                transport.closeTransport();
                poller.selectNowWithoutProcessing();
            }
        }
    }

    void closeIndicators(final DriverConductorProxy conductorProxy)
    {
        for (final ReceiveDestinationTransport transport : transports)
        {
            if (null != transport)
            {
                conductorProxy.closeReceiveDestinationIndicators(transport);
            }
        }
    }

    /**
     * 添加新的接收目标 transport，复用已有的 null 槽位（避免数组无限增长）。
     *
     * @return 分配到的数组下标（transportIndex），调用方需保存以便后续 remove
     */
    int addDestination(final ReceiveDestinationTransport transport)
    {
        int index = transports.length; // 默认追加到末尾

        // 优先复用已有 null 槽位（之前 removeDestination 留下的空洞）
        for (int i = 0, length = transports.length; i < length; i++)
        {
            if (null == transports[i])
            {
                index = i;
                break;
            }
        }

        transports = ArrayUtil.ensureCapacity(transports, index + 1);
        transports[index] = transport;

        return index;
    }

    /**
     * 移除指定下标的 transport（置 null 保持其他 slot 的 index 稳定）。
     */
    void removeDestination(final int transportIndex)
    {
        transports[transportIndex] = null;
    }

    boolean hasDestination(final int transportIndex)
    {
        return transports.length > transportIndex && null != transports[transportIndex];
    }

    ReceiveDestinationTransport transport(final int transportIndex)
    {
        return transports[transportIndex];
    }

    int transport(final UdpChannel udpChannel)
    {
        final ReceiveDestinationTransport[] transports = this.transports;
        int index = ArrayUtil.UNKNOWN_INDEX;

        for (int i = 0, length = transports.length; i < length; i++)
        {
            final ReceiveDestinationTransport transport = transports[i];

            if (null != transport && transport.udpChannel().equals(udpChannel))
            {
                index = i;
                break;
            }
        }

        return index;
    }

    void checkForReResolution(
        final ReceiveChannelEndpoint channelEndpoint, final long nowNs, final DriverConductorProxy conductorProxy)
    {
        for (final ReceiveDestinationTransport transport : transports)
        {
            if (null != transport)
            {
                final UdpChannel udpChannel = transport.udpChannel();

                if (udpChannel.hasExplicitControl() &&
                    (transport.timeOfLastActivityNs() + DESTINATION_ADDRESS_TIMEOUT) < nowNs)
                {
                    transport.timeOfLastActivityNs(nowNs);
                    conductorProxy.reResolveControl(
                        udpChannel.channelUri().get(CommonContext.MDC_CONTROL_PARAM_NAME),
                        udpChannel,
                        channelEndpoint,
                        transport.currentControlAddress());
                }
            }
        }
    }

    void updateControlAddress(final int transportIndex, final InetSocketAddress newAddress)
    {
        if (ArrayUtil.UNKNOWN_INDEX != transportIndex)
        {
            final ReceiveDestinationTransport transport = transports[transportIndex];

            if (null != transport)
            {
                transport.currentControlAddress(newAddress);
            }
        }
    }

    /**
     * 向所有活跃的 Publisher 地址发送控制帧（SM 或 NAK）。
     *
     * <p>MDS 场景：Subscriber 需要向每个 Publisher 都发送 SM（告知消费位置和窗口），
     * 或发送 NAK（请求重传）。imageConnections 与 transports 数组下标对齐，
     * 通过 transportIndex 找到对应的 socket 和目标地址。
     *
     * <p>活跃性检测：若某 Publisher 超过 DESTINATION_ADDRESS_TIMEOUT 无活动，
     * 则跳过（避免向失效地址发送）。
     *
     * @return 所有目标发送字节数的最小值（全部成功时等于 bytesToSend）
     */
    int sendToAll(
        final ImageConnection[] imageConnections, final ByteBuffer buffer, final int bytesToSend, final long nowNs)
    {
        final ReceiveDestinationTransport[] transports = this.transports;
        int minBytesSent = bytesToSend;

        for (int lastIndex = imageConnections.length - 1, i = lastIndex; i >= 0; i--)
        {
            final ImageConnection connection = imageConnections[i];

            if (null != connection)
            {
                final UdpChannelTransport transport = transports[i];
                // 只向最近有活动的 Publisher 发送（超时的跳过）
                if (null != transport && ((connection.timeOfLastActivityNs + DESTINATION_ADDRESS_TIMEOUT) - nowNs > 0))
                {
                    buffer.position(0);
                    minBytesSent = Math.min(minBytesSent, sendTo(transport, buffer, connection.controlAddress));
                }
            }
        }

        return minBytesSent;
    }

    static int sendTo(
        final UdpChannelTransport transport, final ByteBuffer buffer, final InetSocketAddress remoteAddress)
    {
        int bytesSent = 0;
        try
        {
            if (null != transport && null != transport.sendDatagramChannel && transport.sendDatagramChannel.isOpen())
            {
                transport.sendHook(buffer, remoteAddress);
                bytesSent = transport.sendDatagramChannel.send(buffer, remoteAddress);
            }
        }
        catch (final PortUnreachableException ignore)
        {
        }
        catch (final IOException ex)
        {
            onSendError(ex, remoteAddress, transport.errorHandler);
        }

        return bytesSent;
    }

    /**
     * {@inheritDoc}
     */
    public String toString()
    {
        return "MultiRcvDestination{" +
            "transports=" + Arrays.toString(transports) +
            '}';
    }
}
