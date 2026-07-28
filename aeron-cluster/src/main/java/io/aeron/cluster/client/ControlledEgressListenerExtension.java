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

import io.aeron.logbuffer.ControlledFragmentHandler;

/**
 * Interface for consuming extension messages coming from the cluster that also
 * include administrative events in a controlled
 * fashion like {@link ControlledFragmentHandler}.
 * <p>
 * {@link EgressListenerExtension} 的受控版本, 供走 {@code controlledPoll} 的客户端使用
 * ({@link ControlledEgressAdapter} 与 {@link AeronCluster} 的受控分发路径).
 * 返回值直接当作这一帧的 {@link ControlledFragmentHandler.Action} 上抛, 所以扩展消息也能
 * {@code ABORT} 重投 —— 这是它比非受控版多出来的能力.
 * <p>
 * 同样地, 未注册时遇到陌生 schemaId 会抛 {@link ClusterException}; buffer 只在回调期间有效.
 */
@FunctionalInterface
public interface ControlledEgressListenerExtension
{
    /**
     * Message of unknown schema to egress that can be handled by specific listener implementation.
     *
     * @param actingBlockLength acting block length from header
     * @param templateId        template id
     * @param schemaId          schema id
     * @param actingVersion     acting version
     * @param buffer        message buffer
     * @param offset        message offset
     * @param length        message length
     * @return action to be taken after processing the message.
     */
    ControlledFragmentHandler.Action onExtensionMessage(
        int actingBlockLength,
        int templateId,
        int schemaId,
        int actingVersion,
        DirectBuffer buffer,
        int offset,
        int length);
}
