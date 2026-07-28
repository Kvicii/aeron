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
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.Publication;
import io.aeron.api.InternalApi;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.Cluster;
import io.aeron.logbuffer.ControlledFragmentHandler;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.AgentTerminationException;

/**
 * Extension for handling messages from external schemas unknown to core Aeron Cluster code
 * thus providing an extension to the core ingress consensus module behaviour.
 * <p>
 * 共识模块的<b>扩展 SPI</b>: 让使用方把自定义逻辑挂进共识模块内部, 与
 * {@link io.aeron.cluster.service.ClusteredService}（在服务容器里跑业务状态机）是两个不同层次——
 * 这里挂的东西<b>与共识模块同线程</b>, 能看到选举、任期与日志 Publication 这些内部状态,
 * 也因此必须遵守同样的纪律: 不阻塞、不长耗时、不破坏确定性.
 * <p>
 * 挂载点分四类:
 * <ul>
 *     <li><b>自定义消息</b>: 按 {@link #supportedSchemaId()} 把共识通道与 ingress 上
 *     核心不认识的 schema 路由过来（见 {@code ConsensusAdapter} / {@code IngressAdapter} 的分发）;</li>
 *     <li><b>duty cycle</b>: {@link #doWork(long)} 每轮跑, slowTickWork 与 consensusWork
 *     分别对应共识模块自己的慢路径与"非选举期"路径;</li>
 *     <li><b>生命周期</b>: onStart 加载自己的快照状态、onTakeSnapshot 写回、
 *     onElectionComplete/onNewLeadershipTerm 感知换届;</li>
 *     <li><b>会话事件</b>: 会话开关的通知.</li>
 * </ul>
 * 标注 {@code @InternalApi}: 属于内部接口, 上游可能在小版本间调整签名
 * （本 fork 就为 hpm-framework 保留了上游 1.52.0 移除的 {@code supportedSchemaId}, 见其方法注释）.
 */
@InternalApi
public interface ConsensusModuleExtension extends AutoCloseable
{
    /**
     * Start event where the extension can perform any initialisation required and load snapshot state.
     * The snapshot image can be null if no previous snapshot exists.
     * <p>
     * <b>Note:</b> As this is a potentially long-running operation the implementation should use
     * {@link Cluster#idleStrategy()} and then occasionally call {@link org.agrona.concurrent.IdleStrategy#idle()} or
     * {@link org.agrona.concurrent.IdleStrategy#idle(int)}, especially when polling the {@link Image} returns 0.
     *
     * @param consensusModuleControl with which the extension can interact.
     * @param snapshotImage          from which the extension can load its state which can be null when no snapshot.
     */
    void onStart(ConsensusModuleControl consensusModuleControl, Image snapshotImage);

    /**
     * An extension should implement this method to do its work. Long-running operations should be decomposed.
     * <p>
     * The return value is used for implementing an idle strategy that can be employed when no work is
     * currently available for the extension to process.
     * <p>
     * If the extension wished to terminate and close then a {@link AgentTerminationException} can be thrown.
     *
     * @param nowNs is cluster time in nanoseconds.
     * @return 0 to indicate no work was currently available, a positive value otherwise.
     */
    int doWork(long nowNs);

    /**
     * The schema id this extension handles for consensus/ingress extension messages. Messages whose schema id
     * matches are routed to {@link #onConsensusExtensionMessage} / {@link #onIngressExtensionMessage}.
     *
     * <p>hpm-framework compatibility: retained on the fork SPI after upstream removed it in 1.52.0, because the
     * internal {@code ConsensusAdapter}  dispatches custom consensus-channel schemas via this method.
     *
     * @return the schema id this extension handles.
     */
    default int supportedSchemaId()
    {
        return Aeron.NULL_VALUE;
    }

    /**
     * Similar to {@link #doWork(long)}, but executed less frequently.
     * <p>Default no-op so extensions that only implement {@link #doWork(long)} (e.g. hpm-framework) need not
     * override.
     *
     * @param nowNs is cluster time in nanoseconds.
     * @return 0 to indicate no work was currently available, a positive value otherwise.
     */
    default int slowTickWork(final long nowNs)
    {
        return 0;
    }

    /**
     * Similar to {@link #doWork(long)}, but executed only when there's no election in progress.
     * <p>Default no-op so extensions that only implement {@link #doWork(long)} (e.g. hpm-framework) need not
     * override.
     *
     * @param nowNs is cluster time in nanoseconds.
     * @return 0 to indicate no work was currently available, a positive value otherwise.
     */
    default int consensusWork(final long nowNs)
    {
        return 0;
    }

    /**
     * Cluster election is complete and new publication is added for the leadership term. If the node is a follower
     * then the publication will be null.
     *
     * @param consensusControlState state to allow extension to control the consensus module.
     */
    void onElectionComplete(ConsensusControlState consensusControlState);

    /**
     * New Leadership term and the consensus control state has changed.
     *
     * @param consensusControlState state to allow extension to control the consensus module.
     */
    void onNewLeadershipTerm(ConsensusControlState consensusControlState);

    /**
     * Callback for handling messages received as ingress to a cluster.
     * <p>
     * Within this callback reentrant calls to the {@link io.aeron.Aeron} client are not permitted and
     * will result in undefined behaviour.
     *
     * @param actingBlockLength acting block length.
     * @param templateId        the message template id (already parsed from header).
     * @param schemaId          the schema id.
     * @param actingVersion     acting version from header
     * @param buffer            containing the data.
     * @param offset            at which the data begins.
     * @param length            of the data in bytes.
     * @param header            representing the metadata for the data.
     * @return The action to be taken with regard to the stream position after the callback.
     */
    ControlledFragmentHandler.Action onIngressExtensionMessage(
        int actingBlockLength,
        int templateId,
        int schemaId,
        int actingVersion,
        DirectBuffer buffer,
        int offset,
        int length,
        Header header);

    /**
     * Callback for handling committed log messages (for follower or recovery).
     * <p>
     * Within this callback reentrant calls to the {@link io.aeron.Aeron} client are not permitted and
     * will result in undefined behaviour.
     *
     * @param actingBlockLength acting block length.
     * @param templateId        the message template id (already parsed from header).
     * @param schemaId          the schema id.
     * @param actingVersion     acting version from header
     * @param buffer            containing the data.
     * @param offset            at which the data begins.
     * @param length            of the data in bytes.
     * @param header            representing the metadata for the data.
     * @return The action to be taken with regard to the stream position after the callback.
     */
    ControlledFragmentHandler.Action onLogExtensionMessage(
        int actingBlockLength,
        int templateId,
        int schemaId,
        int actingVersion,
        DirectBuffer buffer,
        int offset,
        int length,
        Header header);

    /**
     * {@inheritDoc}
     */
    void close();

    /**
     * Callback indicating a cluster session has opened.
     *
     * @param clusterSessionId of the opened session which is unique and not reused.
     */
    void onSessionOpened(long clusterSessionId);

    /**
     * Callback indicating a cluster session has closed.
     *
     * @param clusterSessionId of the opened session which is unique and not reused.
     * @param closeReason      reason for closing the session.
     */
    void onSessionClosed(long clusterSessionId, CloseReason closeReason);

    /**
     * Callback when preparing for a new Raft leadership term - before election.
     */
    void onPrepareForNewLeadership();

    /**
     * The extension should take a snapshot and store its state to the provided archive {@link ExclusivePublication}.
     * <p>
     * <b>Note:</b> As this is a potentially long-running operation the implementation should use
     * {@link Cluster#idleStrategy()} and then occasionally call {@link org.agrona.concurrent.IdleStrategy#idle()} or
     * {@link org.agrona.concurrent.IdleStrategy#idle(int)},
     * especially when the snapshot {@link ExclusivePublication} returns {@link Publication#BACK_PRESSURED}.
     *
     * @param snapshotPublication to which the state should be recorded.
     */
    void onTakeSnapshot(ExclusivePublication snapshotPublication);

    /**
     * Callback for handling consensus extension messages.
     *
     * @param actingBlockLength acting block length.
     * @param templateId        the message template id (already parsed from header).
     * @param schemaId          the schema id.
     * @param actingVersion     acting version from header.
     * @param buffer            containing the data.
     * @param offset            at which the data begins.
     * @param length            of the data in bytes.
     * @param header            representing the metadata for the data.
     */
    default void onConsensusExtensionMessage(
        final int actingBlockLength,
        final int templateId,
        final int schemaId,
        final int actingVersion,
        final DirectBuffer buffer,
        final int offset,
        final int length,
        final Header header)
    {
    }

    /**
     * node active and join cluster.
     */
    default void active()
    {
    }

    /**
     * node inactive and quit cluster.
     */
    default void inactive()
    {
    }

    /**
     * Handle an ingress session message that arrived while the node is quitting the cluster.
     *
     * @param leadershipTermId leadershipTermId.
     * @param clusterSessionId clusterSessionId.
     * @param buffer           request buffer.
     * @param offset           offset.
     * @param length           length.
     * @return action.
     */
    default ControlledFragmentHandler.Action onFailSessionMessage(
        final long leadershipTermId,
        final long clusterSessionId,
        final DirectBuffer buffer,
        final int offset,
        final int length
    )
    {
        return ControlledFragmentHandler.Action.CONTINUE;
    }
}
