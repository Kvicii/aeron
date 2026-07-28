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
import io.aeron.ChannelUri;
import io.aeron.ExclusivePublication;
import io.aeron.Publication;
import io.aeron.cluster.client.ClusterEvent;
import io.aeron.cluster.client.ClusterException;
import io.aeron.exceptions.RegistrationException;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;
import org.agrona.collections.Int2ObjectHashMap;

import java.util.List;

import static io.aeron.Aeron.NULL_VALUE;
import static io.aeron.ChannelUri.replacePortWithWildcard;
import static io.aeron.CommonContext.ENDPOINT_PARAM_NAME;
import static io.aeron.CommonContext.MDC_CONTROL_PARAM_NAME;
import static io.aeron.archive.client.AeronArchive.NULL_POSITION;

/**
 * Represents a member of the cluster that participates in consensus for storing state from the perspective
 * of any single member. It is not a global view of the cluster, perspectives only exist from a vantage point.
 * <p>
 * 集群成员的"本地视角"记录. 每个节点都持有一份完整的 ClusterMember[], 但数组里存的是
 * <em>本节点所知道的</em>对端状态（对端投了什么票、日志追加到哪、上次心跳何时到）, 而非全局真相:
 * 同一时刻不同节点看到的同一个成员可能状态不同, 这正是 Raft 里"共识需要多数派确认"的原因.
 * <p>
 * 字段分两类:
 * <ul>
 *     <li><b>静态配置</b>（构造后不变的 6 个 endpoint 与 endpoints 原串）: 由
 *     {@link ConsensusModule.Context#clusterMembers()} 的成员串经 {@link #parse(String)} 解出,
 *     决定该成员的 ingress/consensus/log/catchup/archive 各条通道地址.</li>
 *     <li><b>选举与复制的可变状态</b>（vote / candidateTermId / leadershipTermId / logPosition /
 *     timeOfLastAppendPositionNs 等）: 每轮选举由 {@link #reset()} 清空后重新收集.
 *     其中 logPosition 相当于 Raft 论文里 leader 维护的 matchIndex——follower 已持久化到的日志位置,
 *     leader 据此算 commitPosition（见 {@link #quorumPosition}）.</li>
 * </ul>
 * <p>
 * 注意 {@code publication} 是本节点发往该成员的共识通道单播 Publication（点对点, 与日志的 MDC 广播不同）,
 * 成员变更或选举重连时会关闭重建.
 */
public final class ClusterMember
{
    static final ClusterMember[] EMPTY_MEMBERS = new ClusterMember[0];

    // 选举期状态: 是否已向该成员发出选票请求 / 该成员是否为 leader / 是否已上报终止.
    private boolean isBallotSent;
    private boolean isLeader;
    private boolean hasTerminated;
    private int id;
    // leadershipTermId + logPosition 构成该成员日志的"坐标", 比较日志新旧只看这两项（见 compareLog）.
    private long leadershipTermId = NULL_VALUE;
    // 该成员在本轮选举中投票所用的 candidateTermId; 与 vote 配对才算一张有效票.
    private long candidateTermId = NULL_VALUE;
    // follower 追赶 leader 时, leader 侧为其发起的定向 replay 的会话与关联 id.
    private long catchupReplaySessionId = NULL_VALUE;
    private long catchupReplayCorrelationId = NULL_VALUE;
    private long changeCorrelationId = NULL_VALUE;
    private long logPosition = NULL_POSITION;
    // 最近一次收到该成员 AppendPosition 的时刻, 是判定其存活的唯一依据（见 isActive）.
    private long timeOfLastAppendPositionNs = NULL_VALUE;
    // 本节点发往该成员的共识通道 Publication（单播, 点对点）.
    private ExclusivePublication publication;
    private String consensusChannel;
    // 以下 endpoint 为构造期固定的静态配置.
    private final String consensusEndpoint;
    private final String ingressEndpoint;
    private final String logEndpoint;
    private final String catchupEndpoint;
    private final String archiveEndpoint;
    private final String archiveResponseEndpoint;
    private final String egressResponseEndpoint;
    private final String endpoints;
    // TRUE=赞成, FALSE=反对, null=尚未收到票（三态, 故用包装类型而非 boolean）.
    private Boolean vote = null;

    /**
     * Construct a new member of the cluster.
     *
     * @param id                unique id for the member.
     * @param ingressEndpoint   address and port endpoint to which cluster clients send ingress.
     * @param consensusEndpoint address and port endpoint to which other cluster members connect.
     * @param logEndpoint       address and port endpoint to which the log is replicated.
     * @param catchupEndpoint   address and port endpoint to which a stream is replayed for catchup to the leader.
     * @param archiveEndpoint   address and port endpoint to which the archive control channel can be reached.
     * @param endpoints         comma separated list of endpoints.
     */
    public ClusterMember(
        final int id,
        final String ingressEndpoint,
        final String consensusEndpoint,
        final String logEndpoint,
        final String catchupEndpoint,
        final String archiveEndpoint,
        final String endpoints)
    {
        this(
            id,
            ingressEndpoint,
            consensusEndpoint,
            logEndpoint,
            catchupEndpoint,
            archiveEndpoint,
            null,
            null,
            endpoints);
    }

    /**
     * Construct a new member of the cluster.
     *
     * @param id                      unique id for the member.
     * @param ingressEndpoint         address and port endpoint to which cluster clients send ingress.
     * @param consensusEndpoint       address and port endpoint to which other cluster members connect.
     * @param logEndpoint             address and port endpoint to which the log is replicated.
     * @param catchupEndpoint         address and port endpoint to which a stream is replayed for catchup to the
     *                                leader.
     * @param archiveEndpoint         address and port endpoint to which the archive control channel can be reached.
     * @param archiveResponseEndpoint address and port endpoint to which the archive control response channel can be
     *                                reached.
     * @param egressResponseEndpoint  address and port endpoint to which the egress response channel can be reached.
     * @param endpoints               comma separated list of endpoints.
     */
    public ClusterMember(
        final int id,
        final String ingressEndpoint,
        final String consensusEndpoint,
        final String logEndpoint,
        final String catchupEndpoint,
        final String archiveEndpoint,
        final String archiveResponseEndpoint,
        final String egressResponseEndpoint,
        final String endpoints)
    {
        this.id = id;
        this.ingressEndpoint = ingressEndpoint;
        this.consensusEndpoint = consensusEndpoint;
        this.logEndpoint = logEndpoint;
        this.catchupEndpoint = catchupEndpoint;
        this.archiveEndpoint = archiveEndpoint;
        this.archiveResponseEndpoint = archiveResponseEndpoint;
        this.egressResponseEndpoint = egressResponseEndpoint;
        this.endpoints = endpoints;
    }

    /**
     * Reset the state of a cluster member, so it can be canvassed and reestablished.
     * <p>
     * 每轮选举开始时清空可变状态, 让摸底与投票从零重新收集. 注意 endpoint 等静态配置与
     * publication 不在清除之列——连接可以复用, 但上一轮的票和位置绝不能带入新一轮.
     */
    public void reset()
    {
        isBallotSent = false;
        isLeader = false;
        hasTerminated = false;
        vote = null;
        candidateTermId = NULL_VALUE;
        leadershipTermId = NULL_VALUE;
        logPosition = NULL_POSITION;
    }

    /**
     * Set if this member should be leader.
     *
     * @param isLeader value.
     * @return this for a fluent API.
     */
    public ClusterMember isLeader(final boolean isLeader)
    {
        this.isLeader = isLeader;
        return this;
    }

    /**
     * Is this member currently the leader?
     *
     * @return true if this member is currently the leader otherwise false.
     */
    public boolean isLeader()
    {
        return isLeader;
    }

    /**
     * Is the ballot for the current election sent to this member?
     *
     * @param isBallotSent is the ballot for the current election sent to this member?
     * @return this for a fluent API.
     */
    public ClusterMember isBallotSent(final boolean isBallotSent)
    {
        this.isBallotSent = isBallotSent;
        return this;
    }

    /**
     * Is the ballot for the current election sent to this member?
     *
     * @return true if the ballot has been sent for this member in the current election.
     */
    public boolean isBallotSent()
    {
        return isBallotSent;
    }

    /**
     * Set if this member has terminated.
     *
     * @param hasTerminated in notification to the leader.
     * @return this for a fluent API.
     */
    public ClusterMember hasTerminated(final boolean hasTerminated)
    {
        this.hasTerminated = hasTerminated;
        return this;
    }

    /**
     * Has this member notified that it has terminated?
     *
     * @return has this member notified that it has terminated?
     */
    public boolean hasTerminated()
    {
        return hasTerminated;
    }

    /**
     * Set the unique id for this member of the cluster.
     *
     * @param id for this member of the cluster.
     * @return this for a fluent API.
     */
    public ClusterMember id(final int id)
    {
        this.id = id;
        return this;
    }

    /**
     * Unique identity for this member in the cluster.
     *
     * @return the unique identity for this member in the cluster.
     */
    public int id()
    {
        return id;
    }

    /**
     * Set the result of the vote for this member. {@link Boolean#TRUE} means they voted for this member,
     * {@link Boolean#FALSE} means they voted against this member, and null means no vote was received.
     *
     * @param vote for this member in the election.
     * @return this for a fluent API.
     */
    public ClusterMember vote(final Boolean vote)
    {
        this.vote = vote;
        return this;
    }

    /**
     * The status of the vote for this member in an election. {@link Boolean#TRUE} means they voted for this member,
     * {@link Boolean#FALSE} means they voted against this member, and null means no vote was received.
     *
     * @return the status of the vote for this member in an election.
     */
    public Boolean vote()
    {
        return vote;
    }

    /**
     * The leadership term reached for the cluster member.
     *
     * @param leadershipTermId leadership term reached for the cluster member.
     * @return this for a fluent API.
     */
    public ClusterMember leadershipTermId(final long leadershipTermId)
    {
        this.leadershipTermId = leadershipTermId;
        return this;
    }

    /**
     * The leadership term reached for the cluster member.
     *
     * @return The leadership term reached for the cluster member.
     */
    public long leadershipTermId()
    {
        return leadershipTermId;
    }

    /**
     * The log position this member has persisted.
     *
     * @param logPosition this member has persisted.
     * @return this for a fluent API.
     */
    public ClusterMember logPosition(final long logPosition)
    {
        this.logPosition = logPosition;
        return this;
    }

    /**
     * The log position this member has persisted.
     *
     * @return the log position this member has persisted.
     */
    public long logPosition()
    {
        return logPosition;
    }

    /**
     * The candidate term id used when voting.
     *
     * @param candidateTermId used when voting.
     * @return this for a fluent API.
     */
    public ClusterMember candidateTermId(final long candidateTermId)
    {
        this.candidateTermId = candidateTermId;
        return this;
    }

    /**
     * The candidate term id used when voting.
     *
     * @return the candidate term id used when voting.
     */
    public long candidateTermId()
    {
        return candidateTermId;
    }

    /**
     * The session id for the replay when catching up to the leader.
     *
     * @param replaySessionId for the replay when catching up to the leader.
     * @return this for a fluent API.
     */
    public ClusterMember catchupReplaySessionId(final long replaySessionId)
    {
        this.catchupReplaySessionId = replaySessionId;
        return this;
    }

    /**
     * The session id for the replay when catching up to the leader.
     *
     * @return the session id for the replay when catching up to the leader.
     */
    public long catchupReplaySessionId()
    {
        return catchupReplaySessionId;
    }

    /**
     * The correlation id for the replay when catching up to the leader.
     *
     * @param correlationId for the replay when catching up to the leader.
     * @return this for a fluent API.
     */
    public ClusterMember catchupReplayCorrelationId(final long correlationId)
    {
        this.catchupReplayCorrelationId = correlationId;
        return this;
    }

    /**
     * The correlation id for the replay when catching up to the leader.
     *
     * @return the correlation id for the replay when catching up to the leader.
     */
    public long catchupReplayCorrelationId()
    {
        return catchupReplayCorrelationId;
    }

    /**
     * Correlation id assigned to the current action undertaken by the cluster member.
     *
     * @param correlationId assigned to the current action undertaken by the cluster member.
     * @return this for a fluent API.
     */
    public ClusterMember correlationId(final long correlationId)
    {
        this.changeCorrelationId = correlationId;
        return this;
    }

    /**
     * Correlation id assigned to the current action undertaken by the cluster member.
     *
     * @return correlation id assigned to the current action undertaken by the cluster member.
     */
    public long correlationId()
    {
        return changeCorrelationId;
    }

    /**
     * Time (in ns) of last received appendPosition.
     *
     * @param timeNs of the last received appendPosition.
     * @return this for a fluent API.
     */
    public ClusterMember timeOfLastAppendPositionNs(final long timeNs)
    {
        this.timeOfLastAppendPositionNs = timeNs;
        return this;
    }

    /**
     * Time (in ns) of last received appendPosition.
     *
     * @return time (in ns) of last received appendPosition or {@link Aeron#NULL_VALUE} if none received.
     */
    public long timeOfLastAppendPositionNs()
    {
        return timeOfLastAppendPositionNs;
    }

    /**
     * The address:port endpoint for this cluster member that other members connect to for achieving consensus.
     *
     * @return the address:port endpoint for this cluster member that other members will connect to for consensus.
     */
    public String consensusEndpoint()
    {
        return consensusEndpoint;
    }

    /**
     * The address:port endpoint for this cluster member that clients send ingress to.
     *
     * @return the address:port endpoint for this cluster member that listens for ingress.
     */
    public String ingressEndpoint()
    {
        return ingressEndpoint;
    }

    /**
     * The address:port endpoint for this cluster member that the log is replicated to.
     *
     * @return the address:port endpoint for this cluster member that the log is replicated to.
     */
    public String logEndpoint()
    {
        return logEndpoint;
    }

    /**
     * The address:port endpoint for this cluster member to which a stream is replayed for catchup to the leader.
     * <p>
     * It is recommended a port of 0 is used, so it is system allocated to avoid potential clashes.
     *
     * @return the address:port endpoint for this cluster member to which a stream is replayed for catchup to the
     * leader.
     */
    public String catchupEndpoint()
    {
        return catchupEndpoint;
    }

    /**
     * The address:port endpoint for this cluster member that the archive can be reached.
     *
     * @return the address:port endpoint for this cluster member that the archive can be reached.
     */
    public String archiveEndpoint()
    {
        return archiveEndpoint;
    }

    /**
     * The address:port endpoint for this cluster member to use on the archive to set up a response channel for
     * control, replay and replication.
     *
     * @return the address:port endpoint for the archive response channel to be used by archive clients within the
     * cluster.
     */
    public String archiveResponseEndpoint()
    {
        return archiveResponseEndpoint;
    }

    /**
     * The address:port endpoint for the cluster member that will serve as the control address for the egress response
     * channel that client can connect to.
     *
     * @return the endpoint used for the egress response channel.
     */
    public String egressResponseEndpoint()
    {
        return egressResponseEndpoint;
    }

    /**
     * The string of endpoints for this member in a comma separated list in the same order they are parsed.
     *
     * @return list of endpoints for this member in a comma separated list.
     * @see #parse(String)
     */
    public String endpoints()
    {
        return endpoints;
    }

    /**
     * The {@link Publication} used for send status updates to the member.
     *
     * @return {@link Publication} used for send status updates to the member.
     */
    public ExclusivePublication publication()
    {
        return publication;
    }

    /**
     * {@link Publication} used for send status updates to the member.
     *
     * @param publication used for send status updates to the member.
     */
    public void publication(final ExclusivePublication publication)
    {
        this.publication = publication;
    }

    /**
     * Close consensus publication and null out reference.
     *
     * @param errorHandler to capture errors during close.
     */
    public void closePublication(final ErrorHandler errorHandler)
    {
        CloseHelper.close(errorHandler, publication);
        publication = null;
    }

    /**
     * Parse the details for a cluster members from a string.
     * <p>
     * <code>
     * member-id,ingress:port,consensus:port,log:port,catchup:port,archive:port|1,...
     * </code>
     * <p>
     * 成员间以 {@code |} 分隔, 成员内以 {@code ,} 分隔. 逗号字段数必须在 6 到 8 之间:
     * 前 6 项（id + 5 个 endpoint）必填, 第 7 项 archiveResponse、第 8 项 egressResponse 可选,
     * 缺省则用共享通道而非独立响应通道. 每个节点配置的这一整串必须完全一致,
     * 因为成员在数组中的<b>下标</b>与 id 都会参与共识判定.
     * <p>
     * 五个 endpoint 各司其职: ingress 收客户端请求、consensus 走选举与心跳、log 收日志复制流、
     * catchup 收落后时的定向 replay、archive 连本地 Archive 控制通道.
     *
     * @param value of the string to be parsed.
     * @return An array of cluster members.
     */
    public static ClusterMember[] parse(final String value)
    {
        if (null == value || value.isEmpty())
        {
            return ClusterMember.EMPTY_MEMBERS;
        }

        final String[] memberValues = value.split("\\|");
        final int length = memberValues.length;
        final ClusterMember[] members = new ClusterMember[length];

        for (int i = 0; i < length; i++)
        {
            final String idAndEndpoints = memberValues[i];
            final String[] memberAttributes = idAndEndpoints.split(",");

            if (memberAttributes.length < 6 || 8 < memberAttributes.length)
            {
                throw new ClusterException("invalid member value: " + idAndEndpoints + " within: " + value);
            }

            final int clusterMemberId;
            try
            {
                clusterMemberId = Integer.parseInt(memberAttributes[0]);
            }
            catch (final NumberFormatException ex)
            {
                throw new ClusterException("invalid cluster member id, must be an integer value", ex);
            }

            final String archiveResponseEndpoint = 6 < memberAttributes.length ? memberAttributes[6] : null;
            final String egressResponseEndpoint = 7 < memberAttributes.length ? memberAttributes[7] : null;

            String endpoints = String.join(
                ",",
                memberAttributes[1],
                memberAttributes[2],
                memberAttributes[3],
                memberAttributes[4],
                memberAttributes[5]);

            if (null != archiveResponseEndpoint)
            {
                endpoints += "," + archiveResponseEndpoint;
            }

            if (null != egressResponseEndpoint)
            {
                endpoints += "," + egressResponseEndpoint;
            }

            members[i] = new ClusterMember(
                clusterMemberId,
                memberAttributes[1],
                memberAttributes[2],
                memberAttributes[3],
                memberAttributes[4],
                memberAttributes[5],
                archiveResponseEndpoint,
                egressResponseEndpoint,
                endpoints);
        }

        return members;
    }

    /**
     * Parse a string containing the endpoints for a cluster node and passing to
     * {@link #ClusterMember(int, String, String, String, String, String, String)}.
     *
     * @param id        of the member node.
     * @param endpoints comma separated.
     * @return the {@link ClusterMember} with the endpoints set.
     */
    public static ClusterMember parseEndpoints(final int id, final String endpoints)
    {
        final String[] memberAttributes = endpoints.split(",");
        if (memberAttributes.length != 5)
        {
            throw new ClusterException("invalid member value: " + endpoints);
        }

        return new ClusterMember(
            id,
            memberAttributes[0],
            memberAttributes[1],
            memberAttributes[2],
            memberAttributes[3],
            memberAttributes[4],
            endpoints);
    }

    /**
     * Encode member endpoints from a cluster members array to a String.
     *
     * @param clusterMembers to fill the details from.
     * @return String representation suitable for use with {@link #parse(String)}.
     */
    public static String encodeAsString(final ClusterMember[] clusterMembers)
    {
        if (0 == clusterMembers.length)
        {
            return "";
        }

        final StringBuilder builder = new StringBuilder();

        for (int i = 0, length = clusterMembers.length; i < length; i++)
        {
            final ClusterMember member = clusterMembers[i];

            builder
                .append(member.id)
                .append(',')
                .append(member.endpoints);

            if ((length - 1) != i)
            {
                builder.append('|');
            }
        }

        return builder.toString();
    }

    /**
     * Encode member endpoints from a cluster members {@link List} to a String.
     *
     * @param clusterMembers to fill the details from.
     * @return String representation suitable for use with {@link #parse(String)}.
     */
    public static String encodeAsString(final List<ClusterMember> clusterMembers)
    {
        if (clusterMembers.isEmpty())
        {
            return "";
        }

        final StringBuilder builder = new StringBuilder();

        for (int i = 0, length = clusterMembers.size(); i < length; i++)
        {
            final ClusterMember member = clusterMembers.get(i);

            builder
                .append(member.id)
                .append(',')
                .append(member.endpoints);

            if ((length - 1) != i)
            {
                builder.append('|');
            }
        }

        return builder.toString();
    }

    /**
     * Add the publications for sending consensus messages to the other members of the cluster.
     * <p>
     * 为除自己以外的每个成员建一条单播 Publication: 共识消息（投票、心跳、位置上报）是点对点的,
     * 与日志复制走 MDC 一发多收不同. 通道模板里的 endpoint 换成对端的 consensusEndpoint,
     * 若 {@code bindConsensusControl} 为真还会把本机 consensusEndpoint 设为 control 端点,
     * 使回包能定向送回本节点（见 {@link #setControlEndpoint}）.
     *
     * @param members              of the cluster.
     * @param thisMember           this member when adding publications.
     * @param channelTemplate      for the publications.
     * @param streamId             for the publications.
     * @param bindConsensusControl if the control endpoint should be bound for the publication.
     * @param aeron                to add the publications to.
     * @param errorHandler         to log registration exceptions to.
     */
    public static void addConsensusPublications(
        final ClusterMember[] members,
        final ClusterMember thisMember,
        final String channelTemplate,
        final int streamId,
        final boolean bindConsensusControl,
        final Aeron aeron,
        final ErrorHandler errorHandler)
    {
        final ChannelUri channelUri = ChannelUri.parse(channelTemplate);

        for (final ClusterMember member : members)
        {
            if (member.id != thisMember.id)
            {
                channelUri.put(ENDPOINT_PARAM_NAME, member.consensusEndpoint);
                setControlEndpoint(channelUri, bindConsensusControl, thisMember.consensusEndpoint);
                member.consensusChannel = channelUri.toString();
                tryAddPublication(member, streamId, aeron, errorHandler);
            }
        }
    }

    /**
     * Add an exclusive {@link Publication} for communicating to a member on the consensus channel.
     *
     * @param thisMember           from which the publication is addressed.
     * @param otherMember          to which the publication is addressed.
     * @param channelTemplate      for the target member.
     * @param streamId             for the target member.
     * @param bindConsensusControl if the control endpoint should be bound for the publication.
     * @param aeron                from which the publication will be created.
     * @param errorHandler         to log registration exceptions to.
     */
    public static void addConsensusPublication(
        final ClusterMember thisMember,
        final ClusterMember otherMember,
        final String channelTemplate,
        final int streamId,
        final boolean bindConsensusControl,
        final Aeron aeron,
        final ErrorHandler errorHandler)
    {
        if (null == otherMember.consensusChannel)
        {
            final ChannelUri channelUri = ChannelUri.parse(channelTemplate);
            channelUri.put(ENDPOINT_PARAM_NAME, otherMember.consensusEndpoint);
            setControlEndpoint(channelUri, bindConsensusControl, thisMember.consensusEndpoint);
            otherMember.consensusChannel = channelUri.toString();
        }

        tryAddPublication(otherMember, streamId, aeron, errorHandler);
    }

    /**
     * Try and add an exclusive {@link Publication} for communicating to a member on the consensus channel.
     *
     * @param member       to which the publication is added.
     * @param streamId     for the target member.
     * @param aeron        from which the publication will be created.
     * @param errorHandler to log registration exceptions to.
     */
    public static void tryAddPublication(
        final ClusterMember member, final int streamId, final Aeron aeron, final ErrorHandler errorHandler)
    {
        try
        {
            member.publication = aeron.addExclusivePublication(member.consensusChannel, streamId);
        }
        catch (final RegistrationException ex)
        {
            errorHandler.onError(new ClusterEvent(
                "failed to add consensus publication for member: " + member.id + " - " + ex.getMessage()));
        }
    }

    /**
     * Close the publications associated with members of the cluster used for the consensus protocol.
     *
     * @param errorHandler   to capture errors during close.
     * @param clusterMembers to close the publications for.
     */
    public static void closeConsensusPublications(final ErrorHandler errorHandler, final ClusterMember[] clusterMembers)
    {
        for (final ClusterMember member : clusterMembers)
        {
            member.closePublication(errorHandler);
        }
    }

    /**
     * Populate map of {@link ClusterMember}s which can be looked up by id.
     *
     * @param clusterMembers       to populate the map.
     * @param clusterMemberByIdMap to be populated.
     */
    public static void addClusterMemberIds(
        final ClusterMember[] clusterMembers, final Int2ObjectHashMap<ClusterMember> clusterMemberByIdMap)
    {
        for (final ClusterMember member : clusterMembers)
        {
            clusterMemberByIdMap.put(member.id, member);
        }
    }

    /**
     * Check if the cluster leader has an active quorum of cluster followers.
     * <p>
     * leader 的自检: 若失去多数派的心跳（AppendPosition）则说明自己可能已被隔离在少数派分区,
     * 必须主动下台重新选举, 否则会出现"两个 leader 同时对外服务"的脑裂.
     * 注意统计时把 leader 自己也算在内（leader 每轮会刷新自身的 timeOfLastAppendPositionNs）.
     *
     * @param clusterMembers for the current cluster.
     * @param nowNs          for the current time.
     * @param timeoutNs      after which a member is not considered active.
     * @return true if quorum of cluster members are considered active.
     */
    public static boolean hasActiveQuorum(
        final ClusterMember[] clusterMembers, final long nowNs, final long timeoutNs)
    {
        int threshold = quorumThreshold(clusterMembers.length);

        for (final ClusterMember member : clusterMembers)
        {
            if (member.isActive(nowNs, timeoutNs))
            {
                if (--threshold <= 0)
                {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * The threshold of clusters members required to achieve quorum given a count of cluster members.
     * <p>
     * 多数派门槛 = 成员数的一半再加一（{@code (n >> 1) + 1}）: 3 节点要 2, 5 节点要 3.
     * 任意两个多数派必有交集, 这是 Raft 保证"同一任期只可能选出一个 leader"以及
     * "已提交的日志不会丢失"的数学基础.
     *
     * @param memberCount for the cluster
     * @return the threshold for achieving quorum.
     */
    public static int quorumThreshold(final int memberCount)
    {
        return (memberCount >> 1) + 1;
    }

    /**
     * Calculate the position reached by a quorum of cluster members.
     * <p>
     * 求"多数派都已达到的最大日志位置", 即 Raft 的 commitIndex 推进公式（论文里取 matchIndex 的中位数）.
     * 实现是一次无分配的定长插入排序: {@code rankedPositions} 由调用方按
     * {@link #quorumThreshold(int)} 长度预分配（见 ConsensusModuleAgent 的同名字段）, 数组内始终维持
     * 当前见过的前 K 大位置且降序排列, K = 多数派门槛; 遍历完成后 {@code rankedPositions[K - 1]}
     * 就是第 K 大的位置——恰好有 K 个成员达到或超过它, 即多数派已提交的位置.
     * <p>
     * 两个细节: 数组每轮先清零, 所以不活跃或尚无上报的成员按 0 计入, 不会虚高 commit 位置;
     * 只有 {@link #isActive(long, long)} 的成员参与排名, 失联成员的陈旧 logPosition 不再拖住或抬高进度.
     *
     * @param members         of the cluster.
     * @param rankedPositions temp array to be used for sorting the positions to avoid allocation.
     * @param nowNs           for the current time.
     * @param timeoutNs       after which a member is not considered active.
     * @return the position reached by a quorum of active cluster members.
     */
    public static long quorumPosition(
        final ClusterMember[] members, final long[] rankedPositions, final long nowNs, final long timeoutNs)
    {
        final int length = rankedPositions.length;
        for (int i = 0; i < length; i++)
        {
            rankedPositions[i] = 0;
        }

        for (final ClusterMember member : members)
        {
            if (member.isActive(nowNs, timeoutNs))
            {
                long newPosition = member.logPosition;
                for (int i = 0; i < length; i++)
                {
                    final long rankedPosition = rankedPositions[i];

                    if (newPosition > rankedPosition)
                    {
                        rankedPositions[i] = newPosition;
                        newPosition = rankedPosition;
                    }
                }
            }
        }

        return rankedPositions[length - 1];
    }

    /**
     * Has a quorum of members of appended a position to their local log.
     * <p>
     * 与 {@link #quorumPosition} 的区别: 这里是针对<em>某个指定位置</em>问"够不够多数派",
     * 且要求任期也匹配（{@link #hasReachedPosition}）——选举收尾阶段 leader 用它判断
     * 新任期的基准位置是否已被多数派持久化, 位置对了但任期不对的成员不算数.
     *
     * @param clusterMembers   to check.
     * @param leadershipTermId expected of the members.
     * @param position         to compare the {@link #logPosition()} against.
     * @param nowNs            for the current time.
     * @param timeoutNs        after which a member is not considered active.
     * @return {@code true} if a quorum of members reached this position otherwise {@code false}.
     */
    public static boolean hasQuorumAtPosition(
        final ClusterMember[] clusterMembers,
        final long leadershipTermId,
        final long position,
        final long nowNs,
        final long timeoutNs)
    {
        int votes = 0;

        for (final ClusterMember member : clusterMembers)
        {
            if (member.hasReachedPosition(leadershipTermId, position, nowNs, timeoutNs))
            {
                ++votes;
            }
        }

        return votes >= ClusterMember.quorumThreshold(clusterMembers.length);
    }

    /**
     * Reset the state of all cluster members.
     *
     * @param members to reset.
     */
    public static void reset(final ClusterMember[] members)
    {
        for (final ClusterMember member : members)
        {
            member.reset();
        }
    }

    /**
     * Become a candidate by voting for yourself and resetting the other votes to {@link Aeron#NULL_VALUE}.
     * <p>
     * 参选动作: 给自己投赞成票并把其余成员的票清空待收. 自己的 isBallotSent 直接置 true——
     * 不必给自己发 RequestVote, 这样 {@link ElectionState#CANDIDATE_BALLOT} 阶段
     * 只会向其他成员补发选票请求.
     *
     * @param members           to reset the votes for.
     * @param candidateTermId   for the candidacy.
     * @param candidateMemberId for the election.
     */
    public static void becomeCandidate(
        final ClusterMember[] members, final long candidateTermId, final int candidateMemberId)
    {
        for (final ClusterMember member : members)
        {
            if (member.id == candidateMemberId)
            {
                member.vote(Boolean.TRUE)
                    .candidateTermId(candidateTermId)
                    .isBallotSent(true);
            }
            else
            {
                member.vote(null)
                    .candidateTermId(NULL_VALUE)
                    .isBallotSent(false);
            }
        }
    }

    /**
     * Is a member considered unanimously to be leader after voting.
     * <p>
     * If a leader has been gracefully closed then it is not included in the membership for considering a unanimous
     * position but will be considered in the membership for quorum.
     * <p>
     * <em>Note: all members are considered (i.e. no {@link #isActive(long, long)} check), because this method is called
     * during {@link ElectionState#CANDIDATE_BALLOT} phase before append position is notified from the followers.</em>
     * <p>
     * 当选的<b>快速路径</b>: 要求全体成员（优雅关闭的前 leader 除外）都以相同的 candidateTermId 投了赞成票.
     * 全票即刻当选, 无需等满 electionTimeout, 这是集群正常滚动重启时秒级完成选举的关键;
     * 达不到全票时才退回 {@link #isQuorumLeader} 的超时多数派路径.
     * 末尾仍校验 votes 达到多数派门槛, 防止排除优雅关闭成员后剩余节点不足半数也被判为"全票".
     *
     * @param clusterMembers         to check for votes.
     * @param candidateTermId        for the vote.
     * @param gracefulClosedLeaderId id of a leader if gracefully closed otherwise {@link Aeron#NULL_VALUE}.
     * @return {@code true} if all members voted positively.
     */
    public static boolean isUnanimousLeader(
        final ClusterMember[] clusterMembers, final long candidateTermId, final int gracefulClosedLeaderId)
    {
        int votes = 0;

        for (final ClusterMember member : clusterMembers)
        {
            if (member.id == gracefulClosedLeaderId)
            {
                continue;
            }

            if (candidateTermId != member.candidateTermId || !Boolean.TRUE.equals(member.vote))
            {
                return false;
            }

            votes++;
        }

        return votes >= ClusterMember.quorumThreshold(clusterMembers.length);
    }

    /**
     * Is this member considered leader by a quorum of members by having positive votes being counted for a majority
     * and no negative votes.
     * <p>
     * <em>Note: all members are considered (i.e. no {@link #isActive(long, long)} check), because this method is called
     * during {@link ElectionState#CANDIDATE_BALLOT} phase before append position is notified from the followers.</em>
     * <p>
     * 当选的<b>超时路径</b>: 等满 electionTimeout 后, 赞成票达到多数派即可当选, 未回票的成员按弃权处理.
     * 但只要收到<b>任意一张</b>同任期的反对票就立即失败——反对意味着对方的日志比本节点新,
     * 让它当选才能保证已提交日志不丢, 因此宁可回 CANVASS 重来也不能强推.
     *
     * @param clusterMembers  to check for votes.
     * @param candidateTermId for the vote.
     * @return {@code true} if sufficient positive votes being counted for a majority and no negative votes.
     */
    public static boolean isQuorumLeader(final ClusterMember[] clusterMembers, final long candidateTermId)
    {
        int votes = 0;

        for (final ClusterMember member : clusterMembers)
        {
            if (candidateTermId == member.candidateTermId)
            {
                if (Boolean.FALSE.equals(member.vote))
                {
                    return false;
                }

                if (Boolean.TRUE.equals(member.vote))
                {
                    ++votes;
                }
            }
        }

        return votes >= ClusterMember.quorumThreshold(clusterMembers.length);
    }

    /**
     * Determine which member of a cluster this is and check endpoints.
     *
     * @param clusterMembers  for the current cluster which can be null.
     * @param memberId        for this member.
     * @param memberEndpoints for this member.
     * @return the {@link ClusterMember} determined.
     */
    public static ClusterMember determineMember(
        final ClusterMember[] clusterMembers, final int memberId, final String memberEndpoints)
    {
        ClusterMember member = NULL_VALUE != memberId ? ClusterMember.findMember(clusterMembers, memberId) : null;

        if ((null == clusterMembers || 0 == clusterMembers.length) && null == member)
        {
            member = ClusterMember.parseEndpoints(NULL_VALUE, memberEndpoints);
        }
        else
        {
            if (null == member)
            {
                throw new ClusterException("memberId=" + memberId + " not found in clusterMembers");
            }

            if (!memberEndpoints.isEmpty())
            {
                ClusterMember.validateMemberEndpoints(member, memberEndpoints);
            }
        }

        return member;
    }

    /**
     * Check the member with the memberEndpoints.
     *
     * @param member          to check memberEndpoints against.
     * @param memberEndpoints to check member against.
     * @see ConsensusModule.Context#memberEndpoints()
     * @see ConsensusModule.Context#clusterMembers()
     */
    public static void validateMemberEndpoints(final ClusterMember member, final String memberEndpoints)
    {
        final ClusterMember endpoints = ClusterMember.parseEndpoints(NULL_VALUE, memberEndpoints);

        if (!areSameEndpoints(member, endpoints))
        {
            throw new ClusterException(
                "clusterMembers and endpoints differ: " + member.endpoints + " != " + memberEndpoints);
        }
    }

    /**
     * Are two cluster members using the same endpoints?
     *
     * @param lhs to compare for equality.
     * @param rhs to compare for equality.
     * @return true if both are using the same endpoints or false if not.
     */
    public static boolean areSameEndpoints(final ClusterMember lhs, final ClusterMember rhs)
    {
        return lhs.ingressEndpoint.equals(rhs.ingressEndpoint) &&
            lhs.consensusEndpoint.equals(rhs.consensusEndpoint) &&
            lhs.logEndpoint.equals(rhs.logEndpoint) &&
            lhs.catchupEndpoint.equals(rhs.catchupEndpoint) &&
            lhs.archiveEndpoint.equals(rhs.archiveEndpoint);
    }

    /**
     * Is the member considered a candidate by a unanimous view to be a suitable candidate in an election.
     * <p>
     * If a leader has been gracefully closed then it is not included in the membership for considering a unanimous
     * position but will be considered in the membership for quorum.
     * <p>
     * 这是<b>提名前的自评</b>（{@link ElectionState#CANVASS} 阶段用）, 与上面的计票函数不同:
     * 计票看的是"别人实际投了什么", 这里看的是"按我摸底到的各家日志位置, 他们<em>应该</em>会不会投我"
     * （逐个 {@link #willVoteFor}）. 全体都会投我则立刻提名; 否则等到 CANVASS 超时,
     * 用 {@link #isQuorumCandidate} 的多数派标准再判一次. 目的是让日志落后的节点自觉不参选,
     * 避免无谓地抬高 term 打断当前 leader.
     *
     * @param clusterMembers         to compare the candidate against.
     * @param candidate              for leadership.
     * @param gracefulClosedLeaderId id of a leader if gracefully closed otherwise {@link Aeron#NULL_VALUE}.
     * @return true if the candidate is suitable otherwise false.
     */
    public static boolean isUnanimousCandidate(
        final ClusterMember[] clusterMembers, final ClusterMember candidate, final int gracefulClosedLeaderId)
    {
        int possibleVotes = 0;

        for (final ClusterMember member : clusterMembers)
        {
            if (member.id == gracefulClosedLeaderId)
            {
                continue;
            }

            if (!member.willVoteFor(candidate))
            {
                return false;
            }

            possibleVotes++;
        }

        return possibleVotes >= ClusterMember.quorumThreshold(clusterMembers.length);
    }

    /**
     * Has the member achieved a quorum view to be a suitable candidate in an election.
     *
     * @param clusterMembers to compare the candidate against.
     * @param candidate      for leadership.
     * @return true if the candidate is suitable otherwise false.
     */
    public static boolean isQuorumCandidate(final ClusterMember[] clusterMembers, final ClusterMember candidate)
    {
        int possibleVotes = 0;

        for (final ClusterMember member : clusterMembers)
        {
            if (member.willVoteFor(candidate))
            {
                ++possibleVotes;
            }
        }

        return possibleVotes >= ClusterMember.quorumThreshold(clusterMembers.length);
    }

    /**
     * The result is positive if lhs has the more recent log, zero if logs are equal, and negative if rhs has the more
     * recent log.
     * <p>
     * Raft 的日志新旧比较规则（论文 5.4.1 的 "up-to-date" 判定）: <b>先比任期, 任期相同再比位置</b>.
     * 顺序不能颠倒——位置更靠后但任期更旧的日志属于已被推翻的分叉, 反而更"旧";
     * 只有这样比较, 才能保证选出的 leader 一定包含全部已提交日志.
     *
     * @param lhsLogLeadershipTermId term for which the position is most recent.
     * @param lhsLogPosition         reached in the provided term.
     * @param rhsLogLeadershipTermId term for which the position is most recent.
     * @param rhsLogPosition         reached in the provided term.
     * @return positive if lhs has the more recent log, zero if logs are equal, and negative if rhs has the more
     * recent log.
     */
    public static int compareLog(
        final long lhsLogLeadershipTermId,
        final long lhsLogPosition,
        final long rhsLogLeadershipTermId,
        final long rhsLogPosition)
    {
        if (lhsLogLeadershipTermId > rhsLogLeadershipTermId)
        {
            return 1;
        }
        else if (lhsLogLeadershipTermId < rhsLogLeadershipTermId)
        {
            return -1;
        }
        else if (lhsLogPosition > rhsLogPosition)
        {
            return 1;
        }
        else if (lhsLogPosition < rhsLogPosition)
        {
            return -1;
        }

        return 0;
    }

    /**
     * The result is positive if lhs has the more recent log, zero if logs are equal, and negative if rhs has the more
     * recent log.
     *
     * @param lhs member to compare.
     * @param rhs member to compare.
     * @return positive if lhs has the more recent log, zero if logs are equal, and negative if rhs has the more
     * recent log.
     */
    public static int compareLog(final ClusterMember lhs, final ClusterMember rhs)
    {
        return compareLog(lhs.leadershipTermId, lhs.logPosition, rhs.leadershipTermId, rhs.logPosition);
    }

    /**
     * Find a {@link ClusterMember} with a given id.
     *
     * @param clusterMembers to search.
     * @param memberId       to search for.
     * @return the {@link ClusterMember} if found otherwise null.
     */
    public static ClusterMember findMember(final ClusterMember[] clusterMembers, final int memberId)
    {
        for (final ClusterMember member : clusterMembers)
        {
            if (memberId == member.id)
            {
                return member;
            }
        }

        return null;
    }

    /**
     * Create a string of ingress endpoints by member id in format {@code id=endpoint,id=endpoint, ...}.
     *
     * @param members for which the ingress endpoints string will be generated.
     * @return a string of ingress endpoints by id.
     */
    public static String ingressEndpoints(final ClusterMember[] members)
    {
        final StringBuilder builder = new StringBuilder(100);

        for (int i = 0, length = members.length; i < length; i++)
        {
            if (0 != i)
            {
                builder.append(',');
            }

            final ClusterMember member = members[i];
            builder.append(member.id).append('=').append(member.ingressEndpoint);
        }

        return builder.toString();
    }

    /**
     * Run through the list of cluster members and set the isLeader field based on the supplied leaderMemberId.
     *
     * @param clusterMembers list of cluster members.
     * @param leaderMemberId memberId of the current leader.
     */
    public static void setIsLeader(final ClusterMember[] clusterMembers, final int leaderMemberId)
    {
        for (final ClusterMember clusterMember : clusterMembers)
        {
            clusterMember.isLeader(clusterMember.id() == leaderMemberId);
        }
    }

    // 把本机 consensusEndpoint 设为通道的 MDC control 端点
    static void setControlEndpoint(final ChannelUri channelUri, final boolean shouldBind, final String endpoint)
    {
        if (!shouldBind)
        {
            return;
        }

        // 端口换成通配(0)让驱动自行分配, 避免与本机已绑定的 consensus 接收端口冲突
        final String controlEndpoint = replacePortWithWildcard(endpoint);
        if (null == controlEndpoint)
        {
            return;
        }

        channelUri.put(MDC_CONTROL_PARAM_NAME, controlEndpoint);
    }

    // 存活判定: 距上次收到该成员的 AppendPosition 未超时.
    // AppendPosition 兼作心跳, 故 follower 即使无新日志也会周期性上报, 否则会被 leader 判死
    boolean isActive(final long nowNs, final long timeoutNs)
    {
        return timeOfLastAppendPositionNs + timeoutNs > nowNs;
    }

    // 预测该成员会不会把票投给 candidate:
    // 它必须已上报过位置(NULL_POSITION 表示还没摸底到), 且日志不比 candidate 新
    boolean willVoteFor(final ClusterMember candidate)
    {
        // we do not check `isActive()` here, because doing so breaks the nomination phase whereby nodes will no longer
        // propose themselves as candidates when `timeOfLastAppendPositionNs` on other nodes stops advancing (i.e.
        // node crash, network partition etc.).
        return logPosition != NULL_POSITION && compareLog(this, candidate) <= 0;
    }

    // 三重条件缺一不可: 成员存活、任期与预期一致(排除来自旧任期的陈旧上报)、位置已追平.
    boolean hasReachedPosition(final long leadershipTermId, final long position, final long nowNs, final long timeoutNs)
    {
        return isActive(nowNs, timeoutNs) && leadershipTermId == this.leadershipTermId && logPosition >= position;
    }

    /**
     * {@inheritDoc}
     */
    public String toString()
    {
        return "ClusterMember{" +
            "id=" + id +
            ", isBallotSent=" + isBallotSent +
            ", isLeader=" + isLeader +
            ", leadershipTermId=" + leadershipTermId +
            ", logPosition=" + logPosition +
            ", candidateTermId=" + candidateTermId +
            ", catchupReplaySessionId=" + catchupReplaySessionId +
            ", correlationId=" + changeCorrelationId +
            ", timeOfLastAppendPositionNs=" + timeOfLastAppendPositionNs +
            ", ingressEndpoint='" + ingressEndpoint + '\'' +
            ", consensusEndpoint='" + consensusEndpoint + '\'' +
            ", logEndpoint='" + logEndpoint + '\'' +
            ", catchupEndpoint='" + catchupEndpoint + '\'' +
            ", archiveEndpoint='" + archiveEndpoint + '\'' +
            ", endpoints='" + endpoints + '\'' +
            ", publication=" + publication +
            ", vote=" + vote +
            '}';
    }
}
