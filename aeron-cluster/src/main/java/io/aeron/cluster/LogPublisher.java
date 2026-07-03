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

import io.aeron.ChannelUri;
import io.aeron.ExclusivePublication;
import io.aeron.Publication;
import io.aeron.cluster.client.ClusterException;
import io.aeron.cluster.codecs.ClusterAction;
import io.aeron.cluster.codecs.ClusterActionRequestEncoder;
import io.aeron.cluster.codecs.MessageHeaderEncoder;
import io.aeron.cluster.codecs.NewLeadershipTermEventEncoder;
import io.aeron.cluster.codecs.SessionCloseEventEncoder;
import io.aeron.cluster.codecs.SessionMessageHeaderEncoder;
import io.aeron.cluster.codecs.SessionOpenEventEncoder;
import io.aeron.cluster.codecs.TimerEventEncoder;
import io.aeron.cluster.service.ClusterClock;
import io.aeron.logbuffer.BufferClaim;
import io.aeron.protocol.DataHeaderFlyweight;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.ErrorHandler;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.concurrent.TimeUnit;

import static io.aeron.cluster.client.AeronCluster.SESSION_HEADER_LENGTH;
import static io.aeron.logbuffer.FrameDescriptor.FRAME_ALIGNMENT;
import static org.agrona.BitUtil.align;

/**
 * <b>【LogPublisher - Raft 日志写入核心】</b>
 *
 * <p>LogPublisher 是 Aeron Cluster Leader 写入 Raft 日志的唯一入口。它封装了一个
 * {@link ExclusivePublication}，将所有集群事件（客户端消息、Session 开关、定时器、
 * 领导权变更等）序列化后追加到共享的日志流中。
 *
 * <p><b>核心设计：日志 = Aeron Publication（MDC 多目标广播）</b>
 * <pre>
 *   Leader
 *     └─ ExclusivePublication (MDC Manual)
 *           ├─ 本地 Archive（录制日志）
 *           ├─ Follower-1 LogSubscription
 *           ├─ Follower-2 LogSubscription
 *           └─ Follower-N LogSubscription
 * </pre>
 *
 * <p>Leader 只需调用一次 {@code publication.offer()} 即可同时写入本地 Archive 和所有
 * Follower（Aeron MDC：Multi-Destination-Cast）。这是相比传统 Raft（需要逐一发 RPC）的
 * 巨大性能优势。
 *
 * <p><b>写入的事件类型（SBE 编码）：</b>
 * <ul>
 *   <li>{@link #appendMessage}：客户端业务消息（带 leadershipTermId + clusterSessionId + timestamp）</li>
 *   <li>{@link #appendSessionOpen}：Session 建立事件</li>
 *   <li>{@link #appendSessionClose}：Session 关闭事件（tryClaim 零拷贝写入）</li>
 *   <li>{@link #appendTimer}：定时器触发事件</li>
 *   <li>{@link #appendClusterAction}：快照/终止等集群动作</li>
 *   <li>{@link #appendNewLeadershipTermEvent}：新 Leader 任期开始事件（关键：含 termBaseLogPosition）</li>
 * </ul>
 */
final class LogPublisher
{
    private static final int SEND_ATTEMPTS = 3;  // 写入重试次数（背压时最多重试3次）

    private final MessageHeaderEncoder messageHeaderEncoder = new MessageHeaderEncoder();
    private final SessionMessageHeaderEncoder sessionHeaderEncoder = new SessionMessageHeaderEncoder();
    private final SessionOpenEventEncoder sessionOpenEventEncoder = new SessionOpenEventEncoder();
    private final SessionCloseEventEncoder sessionCloseEventEncoder = new SessionCloseEventEncoder();
    private final TimerEventEncoder timerEventEncoder = new TimerEventEncoder();
    private final ClusterActionRequestEncoder clusterActionRequestEncoder = new ClusterActionRequestEncoder();
    private final NewLeadershipTermEventEncoder newLeadershipTermEventEncoder = new NewLeadershipTermEventEncoder();
    private final UnsafeBuffer sessionHeaderBuffer = new UnsafeBuffer(new byte[SESSION_HEADER_LENGTH]);
    private final ExpandableArrayBuffer expandableArrayBuffer = new ExpandableArrayBuffer();
    private final BufferClaim bufferClaim = new BufferClaim(); // tryClaim 零拷贝写入用

    private final String destinationChannel; // MDC 目标 channel 模板（log endpoint）
    private ExclusivePublication publication; // 底层 Aeron Publication（MDC Manual 模式）

    LogPublisher(final String destinationChannel)
    {
        this.destinationChannel = destinationChannel;
        sessionHeaderEncoder.wrapAndApplyHeader(sessionHeaderBuffer, 0, new MessageHeaderEncoder());
    }

    void publication(final ExclusivePublication publication)
    {
        if (null != this.publication)
        {
            this.publication.close();
        }
        this.publication = publication;
    }

    ExclusivePublication publication()
    {
        return publication;
    }

    void disconnect(final ErrorHandler errorHandler)
    {
        if (null != publication)
        {
            CloseHelper.close(errorHandler, publication);
            this.publication = null;
        }
    }

    long position()
    {
        if (null == publication)
        {
            return 0;
        }

        return publication.position();
    }

    int sessionId()
    {
        return publication.sessionId();
    }

    void addDestination(final String followerLogEndpoint)
    {
        if (null != publication)
        {
            publication.asyncAddDestination(ChannelUri.createDestinationUri(destinationChannel, followerLogEndpoint));
        }
    }

    /**
     * <b>步骤 3/5</b>：追加客户端业务消息到 Raft 日志。
     * 由 {@code ConsensusModuleAgent.onIngressMessage}（步骤 2/5）在 Leader 节点上调用。
     *
     * <p>消息格式：[SessionMessageHeader(SBE)] + [业务 payload]
     * <ul>
     *   <li>sessionHeader 包含 leadershipTermId（任期标识）、clusterSessionId（会话ID）、
     *       timestamp（集群逻辑时钟）——后两者保证所有节点重放时取到同一时间戳，状态机确定性</li>
     *   <li>使用 {@link ExclusivePublication#offer(DirectBuffer, int, int, DirectBuffer, int, int, ReservedValueSupplier)}
     *       双缓冲 offer，将 header 和 payload 合并为一个 Aeron 帧，零拷贝写入</li>
     * </ul>
     *
     * <p><b>本步骤一次写入完成"持久化 + 复制"双重职责</b>——这是 Aeron Cluster 相对传统 Raft 的关键架构优化：
     * <ul>
     *   <li>该 {@code publication} 是 <b>MDC（Multi-Destination Cast）Publication</b>，
     *       目的地是 <i>每个 Follower 的 log 端点</i>；一次 offer 即向所有 Follower 广播（O(1) 而非 O(N) 串行 RPC）。</li>
     *   <li>同一份 log Publication 又被 Leader 的 <b>Archive 在本地录制</b>，落盘即"日志持久化"——
     *       不需要单独的日志写盘代码。Follower 接收后同样录制到自己的 Archive。</li>
     *   <li>因此一次 offer 同时让消息进入：① Leader 本地持久化、② 所有 Follower 的网络复制队列。</li>
     * </ul>
     *
     * <p><b>注意：offer 返回 &gt; 0 仅意味着写入 LogBuffer 成功，不代表已提交（committed）。</b>
     * 共识提交的判定由 ConsensusModuleAgent 维护：它跟踪每个 Follower 通过 consensus 通道回传的
     * AppendPosition，当 quorum 个成员位置 &ge; X 时，把共享内存 Counter
     * {@code commitPosition} 推进到 X（见 ConsensusModuleAgent.updateCommitPosition）。
     * 这个 Counter 就是步骤 4/5 中 {@code BoundedLogAdapter} 的轮询上界。
     *
     * <p>SEND_ATTEMPTS 多次重试：吸收短暂背压；超过仍失败则返回非正错误码，
     * 由调用方（ConsensusModuleAgent）决定 ABORT ingress 推进、下轮再投。
     *
     * @return 写入后的日志位置（> 0），或 Publication 的错误码（&lt; 0 表示背压/关闭等）
     */
    long appendMessage(
        final long leadershipTermId,
        final long clusterSessionId,
        final long timestamp,
        final DirectBuffer buffer,
        final int offset,
        final int length)
    {
        // Flyweight 编码：sessionHeaderBuffer 是常驻字段，仅原地改写三个字段
        sessionHeaderEncoder
            .leadershipTermId(leadershipTermId)
            .clusterSessionId(clusterSessionId)
            .timestamp(timestamp);

        int attempts = SEND_ATTEMPTS;
        long position;
        do
        {
            // 双缓冲 offer：header + payload 合并为单帧写入 LogBuffer（MDC 广播给所有 Follower + Archive 本地录制）
            position = publication.offer(sessionHeaderBuffer, 0, SESSION_HEADER_LENGTH, buffer, offset, length, null);

            if (position > 0)
            {
                break;
            }

            checkResult(position, publication);
        }
        while (--attempts > 0);

        return position;
    }

    long appendSessionOpen(final ClusterSession session, final long leadershipTermId, final long timestamp)
    {
        long position;
        final byte[] encodedPrincipal = session.encodedPrincipal();
        final String channel = session.responseChannel();

        sessionOpenEventEncoder
            .wrapAndApplyHeader(expandableArrayBuffer, 0, messageHeaderEncoder)
            .leadershipTermId(leadershipTermId)
            .clusterSessionId(session.id())
            .correlationId(session.correlationId())
            .timestamp(timestamp)
            .responseStreamId(session.responseStreamId())
            .responseChannel(channel)
            .putEncodedPrincipal(encodedPrincipal, 0, encodedPrincipal.length);

        final int length = MessageHeaderEncoder.ENCODED_LENGTH + sessionOpenEventEncoder.encodedLength();

        int attempts = SEND_ATTEMPTS;
        do
        {
            position = publication.offer(expandableArrayBuffer, 0, length, null);
            if (position > 0)
            {
                break;
            }

            checkResult(position, publication);
        }
        while (--attempts > 0);

        return position;
    }

    boolean appendSessionClose(
        final int memberId,
        final ClusterSession session,
        final long leadershipTermId,
        final long timestamp,
        final TimeUnit timeUnit)
    {
        final int length = MessageHeaderEncoder.ENCODED_LENGTH + SessionCloseEventEncoder.BLOCK_LENGTH;

        int attempts = SEND_ATTEMPTS;
        do
        {
            final long position = publication.tryClaim(length, bufferClaim);
            if (position > 0)
            {
                sessionCloseEventEncoder
                    .wrapAndApplyHeader(bufferClaim.buffer(), bufferClaim.offset(), messageHeaderEncoder)
                    .leadershipTermId(leadershipTermId)
                    .clusterSessionId(session.id())
                    .timestamp(timestamp)
                    .closeReason(session.closeReason());

                bufferClaim.commit();
                return true;
            }

            checkResult(position, publication);
        }
        while (--attempts > 0);

        return false;
    }

    long appendTimer(final long correlationId, final long leadershipTermId, final long timestamp)
    {
        final int length = MessageHeaderEncoder.ENCODED_LENGTH + TimerEventEncoder.BLOCK_LENGTH;

        int attempts = SEND_ATTEMPTS;
        long position;
        do
        {
            position = publication.tryClaim(length, bufferClaim);
            if (position > 0)
            {
                timerEventEncoder
                    .wrapAndApplyHeader(bufferClaim.buffer(), bufferClaim.offset(), messageHeaderEncoder)
                    .leadershipTermId(leadershipTermId)
                    .correlationId(correlationId)
                    .timestamp(timestamp);

                bufferClaim.commit();
                break;
            }

            checkResult(position, publication);
        }
        while (--attempts > 0);

        return position;
    }

    boolean appendClusterAction(
        final long leadershipTermId,
        final long timestamp,
        final ClusterAction action,
        final int flags)
    {
        final int length = MessageHeaderEncoder.ENCODED_LENGTH + ClusterActionRequestEncoder.BLOCK_LENGTH;
        final int fragmentLength = DataHeaderFlyweight.HEADER_LENGTH + length;
        final int alignedFragmentLength = align(fragmentLength, FRAME_ALIGNMENT);

        int attempts = SEND_ATTEMPTS;
        do
        {
            final long logPosition = publication.position() + alignedFragmentLength;
            final long position = publication.tryClaim(length, bufferClaim);

            if (position > 0)
            {
                clusterActionRequestEncoder.wrapAndApplyHeader(
                    bufferClaim.buffer(), bufferClaim.offset(), messageHeaderEncoder)
                    .leadershipTermId(leadershipTermId)
                    .logPosition(logPosition)
                    .timestamp(timestamp)
                    .action(action)
                    .flags(flags);

                bufferClaim.commit();
                return true;
            }

            checkResult(position, publication);
        }
        while (--attempts > 0);

        return false;
    }

    boolean appendNewLeadershipTermEvent(
        final long leadershipTermId,
        final long timestamp,
        final long termBaseLogPosition,
        final int leaderMemberId,
        final int logSessionId,
        final TimeUnit timeUnit,
        final int appVersion)
    {
        final int length = MessageHeaderEncoder.ENCODED_LENGTH + NewLeadershipTermEventEncoder.BLOCK_LENGTH;
        final int fragmentLength = DataHeaderFlyweight.HEADER_LENGTH + length;
        final int alignedFragmentLength = align(fragmentLength, FRAME_ALIGNMENT);

        int attempts = SEND_ATTEMPTS;
        do
        {
            final long logPosition = publication.position() + alignedFragmentLength;
            final long position = publication.tryClaim(length, bufferClaim);

            if (position > 0)
            {
                newLeadershipTermEventEncoder.wrapAndApplyHeader(
                    bufferClaim.buffer(), bufferClaim.offset(), messageHeaderEncoder)
                    .leadershipTermId(leadershipTermId)
                    .logPosition(logPosition)
                    .timestamp(timestamp)
                    .termBaseLogPosition(termBaseLogPosition)
                    .leaderMemberId(leaderMemberId)
                    .logSessionId(logSessionId)
                    .timeUnit(ClusterClock.map(timeUnit))
                    .appVersion(appVersion);

                bufferClaim.commit();
                return true;
            }

            checkResult(position, publication);
        }
        while (--attempts > 0);

        return false;
    }

    private static void checkResult(final long position, final Publication publication)
    {
        if (Publication.CLOSED == position)
        {
            throw new ClusterException("log publication is closed");
        }

        if (Publication.MAX_POSITION_EXCEEDED == position)
        {
            throw new ClusterException(
                "log publication at max position: term-length=" + publication.termBufferLength());
        }
    }

    /**
     * {@inheritDoc}
     */
    public String toString()
    {
        return "LogPublisher{" +
            "destinationChannel='" + destinationChannel + '\'' +
            '}';
    }
}
