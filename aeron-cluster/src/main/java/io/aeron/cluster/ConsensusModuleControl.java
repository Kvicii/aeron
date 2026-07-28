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

import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import io.aeron.security.AuthorisationService;
import org.agrona.concurrent.IdleStrategy;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

/**
 * Control interface for performing operations on the consensus module from a {@link ConsensusModuleExtension}.
 * <p>
 * 扩展<b>反向调用</b>共识模块的接口, 与 {@link ConsensusModuleExtension}（共识模块回调扩展）
 * 方向相反, 二者构成扩展与内核的完整契约. 实现类是 {@code ConsensusModuleAgent} 本身,
 * 这一点与服务侧的 {@link io.aeron.cluster.service.Cluster} 完全同构.
 * <p>
 * 提供的能力集中在扩展无法自行获得、又必须与内核一致的东西: 集群时间（不能读本机时钟）、
 * 成员身份、会话查询与关闭、Archive 与配置的引用, 以及扩展在长耗时操作里该用的 idleStrategy.
 * <p>
 * 取时间务必用这里的 {@link #time()} 而非 {@code System} 时钟, 理由与业务服务相同:
 * 那是 leader 赋予并随日志复制的集群时间.
 */
public interface ConsensusModuleControl
{
    /**
     * The unique id for the hosting member of the cluster.
     *
     * @return unique id for the hosting member of the cluster.
     */
    int memberId();

    /**
     * Cluster time as {@link #timeUnit()}s since 1 Jan 1970 UTC.
     *
     * @return time as {@link #timeUnit()}s since 1 Jan 1970 UTC.
     * @see #timeUnit()
     */
    long time();

    /**
     * The unit of time applied when timestamping and invoking {@link #time()} operations.
     *
     * @return the unit of time applied when timestamping and invoking {@link #time()} operations.
     * @see #time()
     */
    TimeUnit timeUnit();

    /**
     * {@link IdleStrategy} which should be used by the extension when it experiences back-pressure or is undertaking
     * any long-running actions.
     *
     * @return the {@link IdleStrategy} which should be used by the extension when it experiences back-pressure or is
     * undertaking any long-running actions.
     */
    IdleStrategy idleStrategy();

    /**
     * The {@link ConsensusModule.Context} under which the extension is running.
     *
     * @return the {@link ConsensusModule.Context} under which the extension is running.
     */
    ConsensusModule.Context context();

    /**
     * The {@link Aeron} client to be used by the extension.
     *
     * @return the {@link Aeron} client to be used by the extension.
     */
    Aeron aeron();

    /**
     * The {@link AeronArchive} client to be used by the extension.
     *
     * @return the {@link AeronArchive} client to be used by the extension.
     */
    AeronArchive archive();

    /**
     * The {@link AuthorisationService} used by the consensus module.
     *
     * @return the {@link AuthorisationService} used by the consensus module.
     */
    AuthorisationService authorisationService();

    /**
     * Lookup a {@link ClusterClientSession} for a given id.
     *
     * @param clusterSessionId for the session to lookup.
     * @return a {@link ClusterClientSession} for a given id, otherwise {@code null} if not found.
     */
    ClusterClientSession getClientSession(long clusterSessionId);

    /**
     * Close a cluster session as an administrative function.
     *
     * @param clusterSessionId to be closed.
     */
    void closeClusterSession(long clusterSessionId);

    /**
     * Numeric id for the commit position counter.
     *
     * @return commit position counter id.
     */
    int commitPositionCounterId();

    /**
     * Numeric id for the cluster (used when running multiple clusters on the same media driver).
     *
     * @return numeric id for the cluster.
     * @see ConsensusModule.Context#clusterId(int)
     */
    int clusterId();

    /**
     * The current cluster member for this node.
     *
     * @return cluster member for this node.
     */
    ClusterMember clusterMember();

    /**
     * The current cluster members.
     *
     * @return cluster members.
     */
    default ClusterMember[] members()
    {
        throw new UnsupportedOperationException("cluster members are not available");
    }

    /**
     * Iterate over the current client sessions.
     *
     * @return current client sessions.
     */
    default Iterable<? extends ClusterClientSession> clientSessions()
    {
        return Collections.emptyList();
    }

    /**
     * The current consensus state.
     *
     * @return current consensus state.
     */
    default ConsensusModule.State state()
    {
        throw new UnsupportedOperationException("consensus state is not available");
    }
}
