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

import io.aeron.driver.media.UdpChannel;

/**
 * Spy 订阅链路 :  在发送端本地直接读取 NetworkPublication 的 LogBuffer, 零网络开销.
 * <p>
 * 使用方式: Subscription channel 以 "aeron-spy:" 前缀标识, 如 "aeron-spy:aeron:udp?endpoint=localhost:40123"
 * <p>
 * 数据流对比:
 * <pre>
 *   普通订阅:  Publisher → Network → Receiver → LogBuffer → Subscriber
 *   Spy 订阅:  Publisher → LogBuffer ← Spy(直接 mmap 读取, 不走网络)
 * </pre>
 * <p>
 * Spy 与 IPC 的区别: IPC 用于进程内通信(同一 Driver), Spy 用于"窃听"一个 NetworkPublication,
 * 但读取路径和 IPC 一样都是本地 mmap, 因此 onAvailableImage 时 channel 报告为 IPC_CHANNEL.
 */
class SpySubscriptionLink extends SubscriptionLink
{
    /** 被监听的目标 UDP channel(从 "aeron-spy:" 后面解析得到). */
    private final UdpChannel udpChannel;

    SpySubscriptionLink(
        final long registrationId,
        final UdpChannel spiedChannel,
        final int streamId,
        final AeronClient aeronClient,
        final SubscriptionParams params)
    {
        super(registrationId, streamId, spiedChannel.originalUriString(), aeronClient, params);

        this.udpChannel = spiedChannel;
    }

    /*
     * 判断此 Spy 订阅是否匹配给定的 NetworkPublication.
     * 匹配规则(必须同时满足):
     * 1. streamId 相同
     * 2. 以下任一条件成立:
     *    a) channel tag 相同(用于 tag-based 路由)
     *    b) session-id 匹配(支持通配符)且 canonicalForm 相同(IP:port 规范化比较)
     */
    boolean matches(final NetworkPublication publication)
    {
        final UdpChannel publicationChannel = publication.channelEndpoint().udpChannel();
        final boolean isSameChannelTag = udpChannel.hasTag() && udpChannel.tag() == publicationChannel.tag();

        return publication.streamId() == streamId &&
            (isSameChannelTag ||
            isWildcardOrSessionIdMatch(publication.sessionId()) &&
            udpChannel.canonicalForm().equals(publicationChannel.canonicalForm()));
    }
}
