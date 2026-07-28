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

import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.codecs.*;
import io.aeron.logbuffer.BufferClaim;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.collections.ArrayUtil;

import static io.aeron.cluster.ClusterSession.MAX_ENCODED_MEMBERSHIP_QUERY_LENGTH;

/**
 * 客户端<b>出口</b>（egress）的编码发送器, 与 {@link IngressAdapter} 方向相反.
 * <p>
 * 只负责集群主动发给客户端的<b>控制类事件</b>: 会话事件（OK / 错误 / REDIRECT）、认证质询、
 * 换主通知、管理请求应答. 业务响应不走这里——那是服务容器经
 * {@code ClientSession.offer} 直接发出的.
 * <p>
 * 发送模板与 {@link ConsensusPublisher} 一致（tryClaim 就地编码 + 有限次重试）,
 * 差别在于这里的目标是<b>单个会话</b>的回程 publication, 且一律返回 boolean:
 * 发不出去时会话保留 pending 标记, 下一轮重试, 因此绝不阻塞共识线程.
 */
class EgressPublisher
{
    private static final int SEND_ATTEMPTS = 3;

    private final BufferClaim bufferClaim = new BufferClaim();
    private final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(MAX_ENCODED_MEMBERSHIP_QUERY_LENGTH);
    private final MessageHeaderEncoder messageHeaderEncoder = new MessageHeaderEncoder();
    private final SessionEventEncoder sessionEventEncoder = new SessionEventEncoder();
    private final ChallengeEncoder challengeEncoder = new ChallengeEncoder();
    private final NewLeaderEventEncoder newLeaderEventEncoder = new NewLeaderEventEncoder();
    private final AdminResponseEncoder adminResponseEncoder = new AdminResponseEncoder();
    private final long leaderHeartbeatTimeoutNs;

    EgressPublisher(final long leaderHeartbeatTimeoutNs)
    {
        this.leaderHeartbeatTimeoutNs = leaderHeartbeatTimeoutNs;
    }

    boolean sendEvent(
        final ClusterSession session,
        final long leadershipTermId,
        final int leaderMemberId,
        final EventCode code,
        final String detail)
    {
        final int length = MessageHeaderEncoder.ENCODED_LENGTH +
            SessionEventEncoder.BLOCK_LENGTH +
            SessionEventEncoder.detailHeaderLength() +
            detail.length();

        int attempts = SEND_ATTEMPTS;
        do
        {
            final long position = session.tryClaim(length, bufferClaim);
            if (position > 0)
            {
                sessionEventEncoder
                    .wrapAndApplyHeader(bufferClaim.buffer(), bufferClaim.offset(), messageHeaderEncoder)
                    .clusterSessionId(session.id())
                    .correlationId(session.correlationId())
                    .leadershipTermId(leadershipTermId)
                    .leaderMemberId(leaderMemberId)
                    .code(code)
                    .version(AeronCluster.Configuration.PROTOCOL_SEMANTIC_VERSION)
                    .leaderHeartbeatTimeoutNs(leaderHeartbeatTimeoutNs)
                    .detail(detail);

                bufferClaim.commit();

                return true;
            }
        }
        while (--attempts > 0);

        return false;
    }

    boolean sendChallenge(final ClusterSession session, final byte[] encodedChallenge)
    {
        challengeEncoder
            .wrapAndApplyHeader(buffer, 0, messageHeaderEncoder)
            .clusterSessionId(session.id())
            .correlationId(session.correlationId())
            .putEncodedChallenge(encodedChallenge, 0, encodedChallenge.length);

        final int length = MessageHeaderEncoder.ENCODED_LENGTH + challengeEncoder.encodedLength();

        int attempts = SEND_ATTEMPTS;
        do
        {
            final long position = session.offer(buffer, 0, length);
            if (position > 0)
            {
                return true;
            }
        }
        while (--attempts > 0);

        return false;
    }

    // 换主通知: 带上全部成员的 ingress 端点列表, 客户端据此改连新 leader 而无需重新发现集群.
    boolean newLeader(
        final ClusterSession session,
        final long leadershipTermId,
        final int leaderMemberId,
        final String ingressEndpoints)
    {
        final int length = MessageHeaderEncoder.ENCODED_LENGTH +
            NewLeaderEventEncoder.BLOCK_LENGTH +
            NewLeaderEventEncoder.ingressEndpointsHeaderLength() +
            ingressEndpoints.length();

        int attempts = SEND_ATTEMPTS;
        do
        {
            final long position = session.tryClaim(length, bufferClaim);
            if (position > 0)
            {
                newLeaderEventEncoder
                    .wrapAndApplyHeader(bufferClaim.buffer(), bufferClaim.offset(), messageHeaderEncoder)
                    .clusterSessionId(session.id())
                    .leadershipTermId(leadershipTermId)
                    .leaderMemberId(leaderMemberId)
                    .ingressEndpoints(ingressEndpoints);

                bufferClaim.commit();

                return true;
            }
        }
        while (--attempts > 0);

        return false;
    }

    boolean sendAdminResponse(
        final ClusterSession session,
        final long correlationId,
        final AdminRequestType adminRequestType,
        final AdminResponseCode responseCode,
        final String message)
    {
        adminResponseEncoder
            .wrapAndApplyHeader(buffer, 0, messageHeaderEncoder)
            .clusterSessionId(session.id())
            .correlationId(correlationId)
            .requestType(adminRequestType)
            .responseCode(responseCode)
            .message(message)
            .putPayload(ArrayUtil.EMPTY_BYTE_ARRAY, 0, 0);

        final int length = MessageHeaderEncoder.ENCODED_LENGTH + adminResponseEncoder.encodedLength();

        int attempts = SEND_ATTEMPTS;
        do
        {
            final long position = session.offer(buffer, 0, length);
            if (position > 0)
            {
                return true;
            }
        }
        while (--attempts > 0);

        return false;
    }

    public String toString()
    {
        return "EgressPublisher{}";
    }
}
