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

import org.agrona.DirectBuffer;

/**
 * Interface for consuming messages coming from the cluster for an unknown schema.
 * <p>
 * egress 的扩展逃生舱: 回包的 SBE {@code schemaId} 不是 Aeron Cluster 自己那套时, 消息落到这里.
 * 用途是让集群在<b>同一条 egress 流</b>上夹带应用自定义 schema 的消息, 客户端不必另开一条流,
 * 也就不需要为它单独做定序与背压.
 * <p>
 * 不注册的后果是抛 {@link ClusterException} 而不是静默丢弃({@link EgressAdapter} 与
 * {@link AeronCluster} 的分发入口都这么做): schema 不匹配通常意味着客户端与集群版本错配,
 * 尽早炸掉比悄悄丢消息安全.
 * <p>
 * 传进来的 offset/length 已跳过 SBE 消息头(头里四个字段单独作参数给出), 直接指向消息体.
 * buffer 是可复用的接收缓冲, 出了本方法就可能被后续帧覆盖, 要留内容必须自己拷走.
 */
@FunctionalInterface
public interface EgressListenerExtension
{
    /**
     * Message of unknown schema to egress that can be handled by specific listener implementation.
     *
     * @param actingBlockLength acting block length from header.
     * @param templateId        template id.
     * @param schemaId          schema id.
     * @param actingVersion     acting version.
     * @param buffer            message buffer.
     * @param offset            message offset.
     * @param length            message length.
     */
    void onExtensionMessage(
        int actingBlockLength,
        int templateId,
        int schemaId,
        int actingVersion,
        DirectBuffer buffer,
        int offset,
        int length);
}
