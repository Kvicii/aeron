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
package io.aeron.cluster;

import io.aeron.Publication;

/**
 * Representation of a client session to an Aeron Cluster for use in an {@link ConsensusModuleExtension}.
 * <p>
 * 会话在<b>共识模块侧</b>暴露给扩展的只读视图, 实现类是 {@link ClusterSession}.
 * 与服务侧的 {@link io.aeron.cluster.service.ClientSession} 是同一个会话的两个面, 但用途不同:
 * 服务侧那个面向业务, 提供回消息的能力; 这一面服务于扩展, 因而暴露的是
 * {@code responsePublication} 与活跃时间这类<b>连接层</b>细节.
 * <p>
 * 扩展拿到它可以直接往客户端发自定义消息（绕开日志, 因而不参与共识——
 * 这类回包只应携带无需一致性保证的内容）.
 *
 * @see ConsensusModuleControl#getClientSession(long)
 * @see ConsensusModuleControl#closeClusterSession(long)
 */
public interface ClusterClientSession
{
    /**
     * Cluster session identifier.
     *
     * @return cluster session identifier.
     */
    long id();

    /**
     * Determine if a cluster client session is open, so it is active for operations.
     *
     * @return true of the session is open otherwise false.
     */
    boolean isOpen();

    /**
     * Authenticated principal for a session encoded in byte form.
     *
     * @return authenticated principal for a session encoded in byte form.
     */
    byte[] encodedPrincipal();

    /**
     * Response {@link Publication} to be used for sending responses privately to a client.
     *
     * @return response {@link Publication} to be used for sending responses privately to a client.
     */
    Publication responsePublication();

    /**
     * The time last activity has been recorded for a session to determine if it is active.
     *
     * @return time last activity has been recorded for a session to determine if it is active.
     */
    long timeOfLastActivityNs();

    /**
     * The time last activity recorded for a session to determine if it is active. This should be updated on valid
     * ingress.
     *
     * @param timeNs of last activity recorded for a session to determine if it is active.
     */
    void timeOfLastActivityNs(long timeNs);
}
