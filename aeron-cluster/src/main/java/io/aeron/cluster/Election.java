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
import io.aeron.ChannelUriStringBuilder;
import io.aeron.Image;
import io.aeron.Subscription;
import io.aeron.archive.codecs.RecordingSignal;
import io.aeron.cluster.client.ClusterEvent;
import io.aeron.cluster.client.ClusterException;
import io.aeron.cluster.service.Cluster;
import io.aeron.exceptions.AeronException;
import io.aeron.exceptions.TimeoutException;
import io.aeron.status.ChannelEndpointStatus;
import org.agrona.CloseHelper;
import org.agrona.LangUtil;
import org.agrona.collections.Int2ObjectHashMap;
import org.agrona.concurrent.AgentTerminationException;

import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static io.aeron.Aeron.NULL_VALUE;
import static io.aeron.CommonContext.MDC_CONTROL_MODE_MANUAL;
import static io.aeron.CommonContext.NULL_SESSION_ID;
import static io.aeron.CommonContext.UDP_MEDIA;
import static io.aeron.archive.client.AeronArchive.NULL_POSITION;
import static io.aeron.cluster.ClusterMember.compareLog;
import static io.aeron.cluster.ConsensusModuleAgent.APPEND_POSITION_FLAG_NONE;
import static io.aeron.cluster.ElectionState.CANDIDATE_BALLOT;
import static io.aeron.cluster.ElectionState.CANVASS;
import static io.aeron.cluster.ElectionState.CLOSED;
import static io.aeron.cluster.ElectionState.FOLLOWER_BALLOT;
import static io.aeron.cluster.ElectionState.FOLLOWER_CATCHUP;
import static io.aeron.cluster.ElectionState.FOLLOWER_CATCHUP_AWAIT;
import static io.aeron.cluster.ElectionState.FOLLOWER_CATCHUP_INIT;
import static io.aeron.cluster.ElectionState.FOLLOWER_LOG_AWAIT;
import static io.aeron.cluster.ElectionState.FOLLOWER_LOG_INIT;
import static io.aeron.cluster.ElectionState.FOLLOWER_LOG_REPLICATION;
import static io.aeron.cluster.ElectionState.FOLLOWER_READY;
import static io.aeron.cluster.ElectionState.FOLLOWER_REPLAY;
import static io.aeron.cluster.ElectionState.INIT;
import static io.aeron.cluster.ElectionState.LEADER_INIT;
import static io.aeron.cluster.ElectionState.LEADER_LOG_REPLICATION;
import static io.aeron.cluster.ElectionState.LEADER_READY;
import static io.aeron.cluster.ElectionState.LEADER_REPLAY;
import static io.aeron.cluster.ElectionState.NOMINATE;
import static java.lang.Math.max;
import static java.lang.Math.min;

/**
 * Election process to determine a new cluster leader and catch up followers.
 * <p>
 * 选举状态机的<b>驱动器</b>: {@link ElectionState} 只定义状态, 真正的转移逻辑全在这里.
 * 由 {@link ConsensusModuleAgent} 在每个 duty cycle 调用 {@link #doWork(long)} 推进,
 * 单线程运行, 无锁无同步.
 * <p>
 * 它做的事比 Raft 论文里的"选举"更多, 实际是<b>三件事的合并</b>:
 * <ol>
 *     <li><b>选主</b>: CANVASS 摸底 --&gt; NOMINATE 随机延迟 --&gt; CANDIDATE_BALLOT 计票, 或
 *     FOLLOWER_BALLOT 投票给别人;</li>
 *     <li><b>日志对齐</b>: 新 leader 等多数派复制追平（LEADER_LOG_REPLICATION）, 落后的 follower
 *     用 Archive Replication 主动拉取缺失段（FOLLOWER_LOG_REPLICATION）, 必要时截断本地分叉;</li>
 *     <li><b>接流</b>: 双方各自重放本地日志尾巴到状态机（*_REPLAY）, follower 再追赶并接入
 *     leader 的 live 日志（FOLLOWER_CATCHUP_* / FOLLOWER_LOG_*）, 最后互相确认就绪（*_READY）.</li>
 * </ol>
 * 论文里第 2、3 步隐含在 AppendEntries 的回退探测中, Aeron 把它们展开成显式状态, 因为日志复制
 * 走的是 Archive 录制的复制而非 leader 逐条推送.
 * <p>
 * <b>三个位置务必分清</b>（读本类代码的最大障碍）:
 * <ul>
 *     <li>{@code appendPosition}: 本地日志<b>已持久化</b>（Archive 已录制）到的位置, 最靠前;</li>
 *     <li>{@code logPosition}: 本地状态机<b>已消费</b>到的位置, 即 commitPosition 计数器的值;</li>
 *     <li>{@code notifiedCommitPosition}: leader 告知的<b>多数派已提交</b>位置.</li>
 * </ul>
 * 正常有 {@code logPosition ≤ appendPosition}, 两者之差就是"已落盘未执行"的尾巴, 需要 replay 补上;
 * 而 {@code appendPosition} 超出 commit 的部分属于未确认日志, 若与新 leader 冲突会被截断
 * （{@link #onTruncateLogEntry}）.
 * <p>
 * 任期 id 也有两个: {@code leadershipTermId} 是当前<b>已确立</b>的任期,
 * {@code candidateTermId} 是本节点<b>提议或投过票</b>的任期, 经 NodeStateFile 持久化以防重启后任期回退;
 * {@code logLeadershipTermId} 则是本地日志最后所属的任期, 落后节点它会小于 leadershipTermId.
 * <p>
 * 任何一步失败都抛异常回到 INIT 重来（见 {@link #handleError}）, 状态机不做部分回滚——
 * 选举是幂等的, 重来一次的代价远小于维护半完成状态的复杂度.
 */
class Election
{
    private final ClusterMember[] clusterMembers;
    private final ClusterMember thisMember;
    private final Int2ObjectHashMap<ClusterMember> clusterMemberByIdMap;
    private final ConsensusPublisher consensusPublisher;
    private final ConsensusModule.Context ctx;
    private final ConsensusModuleAgent consensusModuleAgent;
    private final long initialLogLeadershipTermId;
    private final long initialTimeOfLastUpdateNs;
    private final long initialTermBaseLogPosition;
    // true 表示本次选举因节点启动而发起(而非运行期 leader 失联), 影响 CANVASS 的超时长度与快照重放策略.
    private final boolean isNodeStartup;
    private long timeOfLastStateChangeNs;
    private long timeOfLastUpdateNs;
    private long timeOfLastCommitPositionUpdateNs;
    // NOMINATE 阶段的随机延迟到点时刻, 用于打散各节点的提名时刻避免选票分裂.
    private long nominationDeadlineNs;
    // 三个位置: 状态机已消费到 / 本地已持久化到 / leader 告知的多数派已提交到. 详见类注释.
    private long logPosition;
    private long appendPosition;
    private long notifiedCommitPosition;
    // 追赶目标位置: 落后于当前任期 live 日志时由 NewLeadershipTerm 给出, NULL_POSITION 表示无需追赶.
    private long catchupJoinPosition = NULL_POSITION;
    // 以下 replication* 为 follower 用 Archive Replication 拉取缺失日志段时的参数与超时.
    private long replicationLeadershipTermId = NULL_VALUE;
    private long replicationStopPosition = NULL_POSITION;
    private long replicationDeadlineNs;
    private long replicationTermBaseLogPosition;
    // leader 侧日志录制的 recordingId, follower 据此从 leader 的 Archive 拉取.
    private long leaderRecordingId = NULL_VALUE;
    // 三个任期 id: 已确立的 / 本节点提议或投票过的(持久化) / 本地日志最后所属的. 详见类注释.
    private long leadershipTermId;
    private long logLeadershipTermId;
    private long candidateTermId;
    private long lastPublishedCommitPosition;
    private long lastPublishedAppendPosition;
    // leader 日志流的 sessionId, follower 凭它在 MDC 订阅里精确认出 live 日志的 Image.
    private int logSessionId = NULL_SESSION_ID;
    // 若上任 leader 是优雅关闭的, 记其 id: 计票时把它排除在"全票"之外, 但仍计入多数派分母.
    private int gracefulClosedLeaderId;
    private boolean isFirstInit = true;
    private boolean isLeaderStartup;
    // 启动首轮 CANVASS 用更长的超时(startupCanvassTimeout), 给同时冷启动的其他节点留出上线时间.
    private boolean isExtendedCanvass;
    private ClusterMember leaderMember = null;
    private ElectionState state = INIT;
    private Subscription logSubscription = null;
    private LogReplay logReplay = null;
    private RecordingReplication logReplication = null;

    Election(
        final boolean isNodeStartup,
        final int gracefulClosedLeaderId,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long appendPosition,
        final ClusterMember[] clusterMembers,
        final Int2ObjectHashMap<ClusterMember> clusterMemberByIdMap,
        final ClusterMember thisMember,
        final ConsensusPublisher consensusPublisher,
        final ConsensusModule.Context ctx,
        final ConsensusModuleAgent consensusModuleAgent)
    {
        this.isNodeStartup = isNodeStartup;
        this.isExtendedCanvass = isNodeStartup;
        this.gracefulClosedLeaderId = gracefulClosedLeaderId;
        this.logPosition = logPosition;
        this.appendPosition = appendPosition;
        this.logLeadershipTermId = leadershipTermId;
        this.initialLogLeadershipTermId = leadershipTermId;
        this.initialTermBaseLogPosition = termBaseLogPosition;
        this.leadershipTermId = leadershipTermId;
        this.candidateTermId = leadershipTermId;
        this.clusterMembers = clusterMembers;
        this.clusterMemberByIdMap = clusterMemberByIdMap;
        this.thisMember = thisMember;
        this.consensusPublisher = consensusPublisher;
        this.ctx = ctx;
        this.consensusModuleAgent = consensusModuleAgent;

        final long nowNs = nowNs(ctx);
        this.initialTimeOfLastUpdateNs = nowNs - TimeUnit.DAYS.toNanos(1);
        this.timeOfLastUpdateNs = initialTimeOfLastUpdateNs;
        this.timeOfLastCommitPositionUpdateNs = initialTimeOfLastUpdateNs;

        Objects.requireNonNull(thisMember);
        ctx.electionStateCounter().setRelease(INIT.code());
        ctx.electionCounter().incrementRelease();
    }

    ClusterMember leader()
    {
        return leaderMember;
    }

    int logSessionId()
    {
        return logSessionId;
    }

    long leadershipTermId()
    {
        return leadershipTermId;
    }

    long logPosition()
    {
        return logPosition;
    }

    boolean isLeaderStartup()
    {
        return isLeaderStartup;
    }

    int thisMemberId()
    {
        return thisMember.id();
    }

    // 状态机主循环: 每 duty cycle 调一次, 按当前状态分派. 各处理函数只"推进一步"
    // 并返回本轮工作量(0 表示空转, 供上层空闲策略退避)
    int doWork(final long nowNs)
    {
        int workCount = 0;

        switch (state)
        {
            case INIT:
                workCount += init(nowNs);
                break;

            case CANVASS:
                workCount += canvass(nowNs);
                break;

            case NOMINATE:
                workCount += nominate(nowNs);
                break;

            case CANDIDATE_BALLOT:
                workCount += candidateBallot(nowNs);
                break;

            case FOLLOWER_BALLOT:
                workCount += followerBallot(nowNs);
                break;

            case LEADER_LOG_REPLICATION:
                workCount += leaderLogReplication(nowNs);
                break;

            case LEADER_REPLAY:
                workCount += leaderReplay(nowNs);
                break;

            case LEADER_INIT:
                workCount += leaderInit(nowNs);
                break;

            case LEADER_READY:
                workCount += leaderReady(nowNs);
                break;

            case FOLLOWER_LOG_REPLICATION:
                workCount += followerLogReplication(nowNs);
                break;

            case FOLLOWER_REPLAY:
                workCount += followerReplay(nowNs);
                break;

            case FOLLOWER_CATCHUP_INIT:
                workCount += followerCatchupInit(nowNs);
                break;

            case FOLLOWER_CATCHUP_AWAIT:
                workCount += followerCatchupAwait(nowNs);
                break;

            case FOLLOWER_CATCHUP:
                workCount += followerCatchup(nowNs);
                break;

            case FOLLOWER_LOG_INIT:
                workCount += followerLogInit(nowNs);
                break;

            case FOLLOWER_LOG_AWAIT:
                workCount += followerLogAwait(nowNs);
                break;

            case FOLLOWER_READY:
                workCount += followerReady(nowNs);
                break;

            case CLOSED:
                break;
        }

        return workCount;
    }

    // 选举期任何异常的统一出口: 回 INIT 重选. 选举是幂等的, 重来一次远比维护半完成状态简单
    void handleError(final long nowNs, final Throwable ex)
    {
        ctx.countedErrorHandler().onError(ex);
        logPosition = ctx.commitPositionCounter().getPlain();  // 拉回已提交位置, 丢弃未确认的进度
        state(INIT, nowNs, ex.getMessage());

        // 只有 Agent 终止类才继续上抛(节点要真正停机), 其余都当"这轮失败, 再选一次"
        if (ex instanceof AgentTerminationException || ex instanceof InterruptedException)
        {
            LangUtil.rethrowUnchecked(ex);
        }
    }

    void onRecordingSignal(
        final long correlationId, final long recordingId, final long position, final RecordingSignal signal)
    {
        if (INIT == state)
        {
            return;
        }

        if (null != logReplication)
        {
            logReplication.onSignal(correlationId, recordingId, position, signal);
            consensusModuleAgent.logRecordingId(logReplication.recordingId());
        }
    }

    // 收到其他成员的摸底广播: 记下其日志坐标, 供 isUnanimousCandidate/isQuorumCandidate 评估参选资格
    void onCanvassPosition(
        final long logLeadershipTermId,
        final long logPosition,
        final long leadershipTermId,
        final int followerMemberId,
        final int protocolVersion)
    {
        if (INIT == state)
        {
            return;
        }

        if (followerMemberId == gracefulClosedLeaderId)
        {
            gracefulClosedLeaderId = NULL_VALUE;
        }

        final ClusterMember follower = clusterMemberByIdMap.get(followerMemberId);
        if (null != follower && thisMember.id() != followerMemberId)
        {
            consensusModuleAgent.updateMemberLogPosition(follower, logLeadershipTermId, logPosition);

            // 对方任期比我旧且我是 leader: 主动补发宣告把它拉回正轨(它可能刚重启)
            if (logLeadershipTermId < this.leadershipTermId)
            {
                if (Cluster.Role.LEADER == consensusModuleAgent.role())
                {
                    final long nowNs = nowNs(ctx);
                    publishNewLeadershipTerm(
                        follower,
                        logLeadershipTermId,
                        consensusModuleAgent.quorumPositionBoundedByLeaderLog(
                            appendPosition, nowNs),
                        nanosToTimestamp(ctx, nowNs));
                }
            }
            // 对方任期比我新且我正在 leader 收尾态: 已有更新的选举在跑, 放弃本轮
            else if (logLeadershipTermId > this.leadershipTermId)
            {
                switch (state)
                {
                    case LEADER_LOG_REPLICATION:
                    case LEADER_READY:
                        throw new ClusterEvent("potential new election in progress");

                    default:
                        break;
                }
            }
        }
    }

    // 收到候选人的拉票请求, 对应 Raft 的 RequestVote 处理
    void onRequestVote(
        final long logLeadershipTermId,
        final long logPosition,
        final long candidateTermId,
        final int candidateId,
        final int protocolVersion)
    {
        if (INIT == state)
        {
            return;
        }

        if (candidateId == thisMember.id())
        {
            return;
        }

        // 任期不比自己见过的新: 反对(可能是网络延迟的旧请求)
        if (candidateTermId <= this.candidateTermId)
        {
            placeVote(candidateTermId, candidateId, false);
        }
        // 自己日志更新: 反对. 比较用 appendPosition 而非 logPosition —— 已落盘即算数, 与论文一致
        else if (compareLog(this.logLeadershipTermId, appendPosition, logLeadershipTermId, logPosition) > 0)
        {
            // 即便投反对也要把见过的任期提上去并持久化, 防重启后对同一任期再投一次
            this.candidateTermId = ctx.nodeStateFile().proposeMaxCandidateTermId(
                candidateTermId, logPosition, ctx.epochClock().time());

            placeVote(candidateTermId, candidateId, false);

            // 自己还是 leader 就补发宣告, 让对方认清现状
            final ClusterMember candidateMember = clusterMemberByIdMap.get(candidateId);
            if (null != candidateMember && Cluster.Role.LEADER == consensusModuleAgent.role())
            {
                final long nowNs = nowNs(ctx);
                publishNewLeadershipTerm(
                    candidateMember,
                    logLeadershipTermId,
                    consensusModuleAgent.quorumPositionBoundedByLeaderLog(appendPosition, nowNs),
                    nanosToTimestamp(ctx, nowNs));
            }
        }
        // 日志不占优且正处在投票期: 赞成, 转 FOLLOWER_BALLOT 等结果
        else if (CANVASS == state || NOMINATE == state || CANDIDATE_BALLOT == state || FOLLOWER_BALLOT == state)
        {
            final long nowNs = nowNs(ctx);
            this.candidateTermId = ctx.nodeStateFile().proposeMaxCandidateTermId(
                candidateTermId, logPosition, TimeUnit.MILLISECONDS.convert(nowNs, TimeUnit.NANOSECONDS));
            placeVote(candidateTermId, candidateId, true);
            state(FOLLOWER_BALLOT, nowNs, "");
        }
    }

    void onVote(
        final long logLeadershipTermId,
        final long logPosition,
        final long candidateTermId,
        final int candidateId,
        final int voterId,
        final boolean vote)
    {
        if (INIT == state)
        {
            return;
        }

        // 三重校验: 自己正在计票 / 任期匹配 / 确实是投给我的.
        // 少一条都可能把上一轮选举的迟到选票错算进本轮
        if (CANDIDATE_BALLOT == state &&
            candidateTermId == this.candidateTermId &&
            candidateId == thisMember.id())
        {
            final ClusterMember follower = clusterMemberByIdMap.get(voterId);
            if (null != follower)
            {
                follower
                    .candidateTermId(candidateTermId)
                    .vote(vote ? Boolean.TRUE : Boolean.FALSE);
                consensusModuleAgent.updateMemberLogPosition(follower, logLeadershipTermId, logPosition);
            }
        }
    }

    // 收到新 leader 的任期宣告 —— follower 侧最关键的分叉点, 决定走"复制/重放/追赶"中的哪条路
    @SuppressWarnings("MethodLength")
    void onNewLeadershipTerm(
        final long logLeadershipTermId,
        final long nextLeadershipTermId,
        final long nextTermBaseLogPosition,
        final long nextLogPosition,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long commitPosition,
        final long leaderRecordingId,
        final long timestamp,
        final int leaderMemberId,
        final int logSessionId,
        final boolean isStartup)
    {
        if (INIT == state)
        {
            return;
        }

        final ClusterMember leader = clusterMemberByIdMap.get(leaderMemberId);
        if (null == leader || (leaderMemberId == thisMember.id() && leadershipTermId == this.leadershipTermId))
        {
            return;
        }

        if (leaderMemberId == gracefulClosedLeaderId)
        {
            gracefulClosedLeaderId = NULL_VALUE;
        }

        if (((FOLLOWER_BALLOT == state || CANDIDATE_BALLOT == state) && leadershipTermId == candidateTermId) ||
            CANVASS == state)
        {
            // 前提: 本地日志任期与 leader 认知一致, 否则(见末尾 else)回 CANVASS 重新摸底
            if (logLeadershipTermId == this.logLeadershipTermId)
            {
                // 截断: 下一任期起点比本地 appendPosition 还小, 说明本地多出的那截是
                // 上一任期未提交的分叉 —— 这就是 Raft 的日志冲突消解. 截断后会抛异常回 INIT
                if (NULL_POSITION != nextTermBaseLogPosition && nextTermBaseLogPosition < appendPosition)
                {
                    onTruncateLogEntry(
                        thisMember.id(),
                        state,
                        logLeadershipTermId,
                        this.leadershipTermId,
                        candidateTermId,
                        ctx.commitPositionCounter().getPlain(),
                        this.logPosition,
                        appendPosition,
                        appendPosition,
                        nextTermBaseLogPosition);
                }

                this.leaderMember = leader;
                this.isLeaderStartup = isStartup;
                this.leadershipTermId = leadershipTermId;
                this.candidateTermId = max(leadershipTermId, candidateTermId);
                this.logSessionId = logSessionId;
                this.leaderRecordingId = leaderRecordingId;
                // 本地落后于 leader 当前 logPosition 时才需要追赶
                this.catchupJoinPosition = appendPosition < logPosition ? logPosition : NULL_POSITION;
                notifiedCommitPosition = max(notifiedCommitPosition, commitPosition);

                // 本地缺整段日志 -> 走 Archive 复制; 拉取区间按 next* 三元组精确划定
                if (this.appendPosition < termBaseLogPosition)
                {
                    if (NULL_VALUE != nextLeadershipTermId)
                    {
                        // 还没到下一任期起点: 先补到起点为止
                        if (appendPosition < nextTermBaseLogPosition)
                        {
                            replicationLeadershipTermId = logLeadershipTermId;
                            replicationStopPosition = nextTermBaseLogPosition;
                            // Here we should have an open, but uncommitted term so the base position
                            // is already known. We could look it up from the recording log only to write
                            // it back again...
                            replicationTermBaseLogPosition = NULL_VALUE;
                            state(FOLLOWER_LOG_REPLICATION, nowNs(ctx), "");
                        }
                        // 正好在起点: 复制下一任期已知的那段
                        else if (appendPosition == nextTermBaseLogPosition)
                        {
                            if (NULL_POSITION != nextLogPosition)
                            {
                                replicationLeadershipTermId = nextLeadershipTermId;
                                replicationStopPosition = nextLogPosition;
                                replicationTermBaseLogPosition = nextTermBaseLogPosition;
                                state(FOLLOWER_LOG_REPLICATION, nowNs(ctx), "");
                            }
                        }
                    }
                    else
                    {
                        throw new ClusterException(
                            "invalid newLeadershipTerm - this.appendPosition=" + appendPosition +
                            " < termBaseLogPosition=" + termBaseLogPosition +
                            " and nextLeadershipTermId=" + nextLeadershipTermId +
                            ", logLeadershipTermId=" + logLeadershipTermId +
                            ", nextTermBaseLogPosition=" + nextTermBaseLogPosition +
                            ", nextLogPosition=" + nextLogPosition +
                            ", leadershipTermId=" + leadershipTermId +
                            ", termBaseLogPosition=" + termBaseLogPosition +
                            ", logPosition=" + logPosition +
                            ", commitPosition=" + commitPosition +
                            ", leaderRecordingId=" + leaderRecordingId +
                            ", leaderMemberId=" + leaderMemberId +
                            ", logSessionId=" + logSessionId +
                            ", isStartup=" + isStartup);
                    }
                }
                else
                {
                    // 本地日志够长, 先重放落盘未执行的尾巴
                    state(FOLLOWER_REPLAY, nowNs(ctx), "");
                }
            }
            else
            {
                state(CANVASS, nowNs(ctx), "");  // 任期认知不一致, 回摸底
            }
        }

        // 复制途中收到宣告即视为 leader 仍活着, 顺延超时
        if (FOLLOWER_LOG_REPLICATION == state &&
            logLeadershipTermId == this.logLeadershipTermId &&
            leaderMember.id() == leaderMemberId)
        {
            replicationDeadlineNs = nowNs(ctx) + ctx.leaderHeartbeatTimeoutNs();
        }
    }

    // leader 收 follower 的位置上报(兼作心跳), 并检查其追赶是否已完成
    void onAppendPosition(
        final long leadershipTermId,
        final long logPosition,
        final int followerMemberId,
        final short flags)
    {
        if (INIT == state)
        {
            return;
        }

        // 只接受不超过当前任期的上报, 未来任期的一律忽略
        if (leadershipTermId <= this.leadershipTermId)
        {
            final ClusterMember follower = clusterMemberByIdMap.get(followerMemberId);
            if (null != follower)
            {
                consensusModuleAgent.updateMemberLogPosition(follower, leadershipTermId, logPosition);
                consensusModuleAgent.trackCatchupCompletion(follower, leadershipTermId, flags);
            }
        }
    }

    void onCommitPosition(final long leadershipTermId, final long logPosition, final int leaderMemberId)
    {
        final ElectionState state = this.state;
        if (INIT == state)
        {
            return;
        }

        // we do not check `leadershipTermId == this.leadershipTermId` here, because prior to fixes the leader was
        // sending wrong `leadershipTermId` value in the `CommitPosition` message (i.e. not matching the one sent
        // by the `NewLeadershipTerm` message).
        if (null != leaderMember && leaderMember.id() == leaderMemberId)
        {
            notifiedCommitPosition = max(notifiedCommitPosition, logPosition);
            if (FOLLOWER_LOG_REPLICATION == state)
            {
                replicationDeadlineNs = nowNs(ctx) + ctx.leaderHeartbeatTimeoutNs();
            }
        }
        else if (leadershipTermId > this.leadershipTermId && LEADER_READY == state)
        {
            throw new ClusterEvent("new leader detected due to commit position - " +
                " memberId=" + thisMemberId() +
                " this.leadershipTermId=" + this.leadershipTermId +
                " this.leaderMemberId=" + (null != leaderMember ? leaderMember.id() : NULL_VALUE) +
                " this.logPosition=" + this.logPosition +
                " newLeadershipTermId=" + leadershipTermId +
                " newLeaderMemberId=" + leaderMemberId +
                " newCommitPosition=" + logPosition +
                ")");
        }
    }

    void onReplayNewLeadershipTermEvent(
        final long leadershipTermId,
        final long logPosition,
        final long timestamp,
        final long termBaseLogPosition)
    {
        if (INIT == state)
        {
            return;
        }

        if (FOLLOWER_CATCHUP == state || FOLLOWER_REPLAY == state)
        {
            final long nowNs = timestampToNanos(ctx, timestamp);
            ensureRecordingLogCoherent(leadershipTermId, termBaseLogPosition, NULL_VALUE, nowNs);
            this.logPosition = logPosition;
            this.logLeadershipTermId = leadershipTermId;
        }
    }

    // 截断本地未提交的日志分叉到 newPosition
    void onTruncateLogEntry(
        final int memberId,
        final ElectionState state,
        final long logLeadershipTermId,
        final long leadershipTermId,
        final long candidateTermId,
        final long commitPosition,
        final long logPosition,
        final long appendPosition,
        final long oldPosition,
        final long newPosition)
    {
        consensusModuleAgent.truncateLogEntry(logLeadershipTermId, newPosition);
        this.appendPosition = newPosition;
        // 抛异常是刻意的: 截断让 appendPosition 变小, 状态机上下文里的各种位置全部失效,
        // 与其逐个修正不如回 INIT 用新事实重来
        throw new ClusterEvent("Truncating Cluster Log - memberId=" + memberId +
            " state=" + state +
            " this.logLeadershipTermId=" + logLeadershipTermId +
            " this.leadershipTermId=" + leadershipTermId +
            " this.candidateTermId=" + candidateTermId +
            " this.commitPosition=" + commitPosition +
            " this.logPosition=" + logPosition +
            " this.appendPosition=" + appendPosition +
            " oldPosition=" + oldPosition +
            " newPosition=" + newPosition);
    }

    long notifiedCommitPosition()
    {
        return notifiedCommitPosition;
    }

    // INIT: 整理本地状态准备参选
    private int init(final long nowNs)
    {
        if (isFirstInit)
        {
            // 首次进入(节点刚启动): 状态本就干净, 无需拆解
            isFirstInit = false;
            if (!isNodeStartup)
            {
                prepareForNewLeadership(nowNs);
            }
        }
        else
        {
            // 重来(前一轮选举失败): 必须拆掉上一轮留下的一切, 否则残留的
            // Image/destination 会污染新一轮
            stopLogReplication();
            stopCatchup();

            prepareForNewLeadership(nowNs);
            logSessionId = NULL_SESSION_ID;
            stopReplay();

            if (null != logSubscription)
            {
                CloseHelper.close(logSubscription);
                consensusModuleAgent.awaitLocalSocketsClosed(logSubscription.registrationId());
                logSubscription = null;
            }
        }

        notifiedCommitPosition = 0;
        // 取"持久化过的任期"与"当前任期"的较大者: 保证重启后任期单调不回退
        candidateTermId = max(ctx.nodeStateFile().candidateTerm().candidateTermId(), leadershipTermId);

        // 单节点集群短路: 无人可选, 自己就是 leader, 跳过整个投票流程
        if (clusterMembers.length == 1 && thisMember.id() == clusterMembers[0].id())
        {
            // short-circuit nominating self to a candidate and winning the ballot
            candidateTermId += 1;
            ctx.nodeStateFile().updateCandidateTermId(candidateTermId, logPosition, ctx.epochClock().time());
            leaderMember = thisMember;
            leadershipTermId = candidateTermId;
            state(LEADER_LOG_REPLICATION, nowNs, "single-node cluster leader");
        }
        else
        {
            state(CANVASS, nowNs, "");
        }

        return 1;
    }

    // CANVASS: 周期性广播自己的日志坐标并收集他人的, 直到确认自己够格参选
    private int canvass(final long nowNs)
    {
        int workCount = 0;
        // 两种超时基准: 启动首轮给足时间等其他节点一起上线;
        // 运行期则从"最后一次收到 leader 消息"起算, 确认 leader 真失联了才开选
        final long deadlineNs = isExtendedCanvass ?
            timeOfLastStateChangeNs + ctx.startupCanvassTimeoutNs() :
            consensusModuleAgent.timeOfLastLeaderUpdateNs() + ctx.leaderHeartbeatTimeoutNs();

        if (hasUpdateIntervalExpired(nowNs, ctx.electionStatusIntervalNs()))
        {
            timeOfLastUpdateNs = nowNs;
            publishCanvassPosition();

            workCount++;
        }

        // 配了指定主且不是自己: 永不提名, 只当投票者
        if (ctx.appointedLeaderId() != NULL_VALUE && ctx.appointedLeaderId() != thisMember.id())
        {
            return workCount;
        }

        // 全体都会投我 -> 立即提名; 或超时后多数派会投我 -> 提名
        if (ClusterMember.isUnanimousCandidate(clusterMembers, thisMember, gracefulClosedLeaderId) ||
            (nowNs >= deadlineNs && ClusterMember.isQuorumCandidate(clusterMembers, thisMember)))
        {
            // Raft 的 randomized election timeout: 打散各节点提名时刻以避免选票分裂
            final long delayNs = (long)(ctx.random().nextDouble() * (ctx.electionTimeoutNs() >> 1));
            nominationDeadlineNs = nowNs + delayNs;
            state(NOMINATE, nowNs, "");
            workCount++;
        }

        return workCount;
    }

    // NOMINATE: 等随机延迟到点后正式参选
    private int nominate(final long nowNs)
    {
        if (nowNs >= nominationDeadlineNs)
        {
            // 任期加一并**持久化**后才参选: 防重启后对同一任期投第二次票
            candidateTermId = ctx.nodeStateFile().proposeMaxCandidateTermId(
                candidateTermId + 1, logPosition, ctx.epochClock().time());
            ClusterMember.becomeCandidate(clusterMembers, candidateTermId, thisMember.id());
            state(CANDIDATE_BALLOT, nowNs, "");

            return 1;
        }
        // 延迟期间继续广播摸底: 若有更合适的节点先提名, 收到其拉票时会改投对方而不空转
        else if (hasUpdateIntervalExpired(nowNs, ctx.electionStatusIntervalNs()))
        {
            timeOfLastUpdateNs = nowNs;
            publishCanvassPosition();

            return 1;
        }

        return 0;
    }

    // CANDIDATE_BALLOT: 计票
    private int candidateBallot(final long nowNs)
    {
        int workCount = 0;

        // 快速路径: 全票即刻当选, 不等超时 —— 滚动重启时选举能秒级完成靠的就是它
        if (ClusterMember.isUnanimousLeader(clusterMembers, candidateTermId, gracefulClosedLeaderId))
        {
            leaderMember = thisMember;
            leadershipTermId = candidateTermId;
            // 注意: 当选后并不立刻掌权, 先进 LEADER_LOG_REPLICATION 等日志对齐
            state(LEADER_LOG_REPLICATION, nowNs, "unanimous leader");
            workCount++;
        }
        else if (nowNs >= (timeOfLastStateChangeNs + ctx.electionTimeoutNs()))
        {
            if (ClusterMember.isQuorumLeader(clusterMembers, candidateTermId))
            {
                leaderMember = thisMember;
                leadershipTermId = candidateTermId;
                state(LEADER_LOG_REPLICATION, nowNs, "quorum leader");
            }
            else
            {
                state(CANVASS, nowNs, "");  // 票不够, 回摸底重来(对应论文的 split vote 重试)
            }

            workCount++;
        }
        else
        {
            for (final ClusterMember member : clusterMembers)
            {
                if (!member.isBallotSent())
                {
                    workCount++;
                    // 用返回值记录是否发出: 发送失败(背压)下轮会再试
                    member.isBallotSent(consensusPublisher.requestVote(
                        member.publication(), logLeadershipTermId, appendPosition, candidateTermId, thisMember.id()));
                }
            }
        }

        return workCount;
    }

    // FOLLOWER_BALLOT: 票已投出, 等候选人的 NewLeadershipTerm 宣告(由 onNewLeadershipTerm 推进状态)
    private int followerBallot(final long nowNs)
    {
        int workCount = 0;

        // 等不到就回 CANVASS —— 候选人可能已崩溃或被网络隔离
        if (nowNs >= (timeOfLastStateChangeNs + ctx.electionTimeoutNs()))
        {
            state(CANVASS, nowNs, "");
            workCount++;
        }

        return workCount;
    }

    // LEADER_LOG_REPLICATION: 已当选但未掌权, 等多数派把日志复制追平到自己的 appendPosition.
    // 这是"leader 的日志即真理"的落实: 论文中当选即服务, 这里当选只是对齐的开始
    private int leaderLogReplication(final long nowNs)
    {
        int workCount = 0;

        thisMember.logPosition(appendPosition).timeOfLastAppendPositionNs(nowNs);

        // 持续广播新任期(含拉取参数)与 commitPosition, 落后的 follower 收到后自行发起 Archive 复制
        final long quorumPosition = consensusModuleAgent.quorumPositionBoundedByLeaderLog(appendPosition, nowNs);
        workCount += publishNewLeadershipTermOnInterval(quorumPosition, nowNs);
        workCount += publishCommitPositionOnInterval(quorumPosition, nowNs);

        // 多数派已持有本节点全部日志, 可以进入重放
        if (quorumPosition >= appendPosition)
        {
            workCount++;
            state(LEADER_REPLAY, nowNs, "");
        }

        return workCount;
    }

    // LEADER_REPLAY: 把本地"已落盘未执行"的尾巴重放给服务, 让状态机追平日志
    private int leaderReplay(final long nowNs)
    {
        int workCount = 0;

        if (null == logReplay)
        {
            if (logPosition < appendPosition)
            {
                // leader 重放到 appendPosition —— 它的日志就是真理, 无需受 commit 位置约束
                // (与 followerReplay 的 min(...) 对照)
                logReplay = consensusModuleAgent.newLogReplay(logPosition, appendPosition);
            }
            else
            {
                state(LEADER_INIT, nowNs, "");  // 无尾巴可重放
            }

            workCount++;
            isLeaderStartup = isNodeStartup;
            thisMember
                .leadershipTermId(leadershipTermId)
                .logPosition(appendPosition)
                .timeOfLastAppendPositionNs(nowNs);
        }
        else
        {
            workCount += logReplay.doWork();
            if (logReplay.isDone())
            {
                stopReplay();
                logPosition = appendPosition;
                state(LEADER_INIT, nowNs, "");
            }
        }

        // 重放期间仍要广播任期与提交位置, 否则 follower 会因收不到心跳而重开选举
        final long quorumPosition = consensusModuleAgent.quorumPositionBoundedByLeaderLog(appendPosition, nowNs);
        workCount += publishNewLeadershipTermOnInterval(quorumPosition, nowNs);
        workCount += publishCommitPositionOnInterval(quorumPosition, nowNs);

        return workCount;
    }

    // LEADER_INIT: 正式开新任期
    private int leaderInit(final long nowNs)
    {
        // 建日志 MDC Publication 并开始录制; 至此 logSessionId 才有值, 后续宣告才带得上它
        consensusModuleAgent.joinLogAsLeader(leadershipTermId, logPosition, logSessionId, isLeaderStartup);
        updateRecordingLog(nowNs);
        state(LEADER_READY, nowNs, "");

        return 1;
    }

    // LEADER_READY: 选举最后一关. 广播新任期, 等多数派在**本任期**上报到达 logPosition(接入新日志流)
    private int leaderReady(final long nowNs)
    {
        final long quorumPosition = consensusModuleAgent.quorumPositionBoundedByLeaderLog(appendPosition, nowNs);
        int workCount = consensusModuleAgent.updateLeaderPosition(nowNs, appendPosition, quorumPosition);
        workCount += publishNewLeadershipTermOnInterval(quorumPosition, nowNs);

        // hasQuorumAtPosition 要求任期也匹配: 仍停留在旧任期的成员不算数
        if (ClusterMember.hasQuorumAtPosition(
                clusterMembers, leadershipTermId, logPosition, nowNs, ctx.leaderHeartbeatTimeoutNs()))
        {
            // 往日志里追加换届事件, 让服务侧也知道; 追加成功才算真正掌权
            if (consensusModuleAgent.appendNewLeadershipTermEvent(nowNs))
            {
                consensusModuleAgent.electionComplete(nowNs);
                state(CLOSED, nowNs, "");
                workCount++;
            }
        }

        return workCount;
    }

    // FOLLOWER_LOG_REPLICATION: follower 侧补日志 —— 用 Archive Replication 从 leader 的 Archive
    // **主动拉取**缺失段, 而非等 leader 推. 这是与 Raft 论文最大的实现差异, 省掉了逐条回退探测
    private int followerLogReplication(final long nowNs)
    {
        int workCount = 0;

        if (null == logReplication)
        {
            if (appendPosition < replicationStopPosition)
            {
                logReplication = consensusModuleAgent.newLogReplication(
                    leaderMember.archiveEndpoint(),
                    leaderMember.archiveResponseEndpoint(),
                    leaderRecordingId,
                    replicationStopPosition,
                    nowNs);
                replicationDeadlineNs = nowNs + ctx.leaderHeartbeatTimeoutNs();
                workCount++;
            }
            else
            {
                // 无需复制, 登记后回摸底
                updateRecordingLogForReplication(
                    replicationLeadershipTermId, replicationTermBaseLogPosition, replicationStopPosition, nowNs);
                state(CANVASS, nowNs, "");
            }
        }
        else
        {
            // 复制在 Archive 侧后台异步进行, 这里只 poll 进度
            workCount += consensusModuleAgent.pollArchiveEvents();
            logReplication.poll(nowNs);
            // 两个标志都要: ended 表示复制会话结束, stopped 表示目标录制已落定给出最终位置
            final boolean replicationDone = logReplication.hasReplicationEnded() && logReplication.hasStopped();
            // Log replication runs concurrently, calling this after the check for completion ensures that the
            // last position at the end of the leadership is published as an appendPosition event.
            workCount += publishFollowerReplicationPosition(nowNs);

            if (replicationDone)
            {
                // 光拉到本地不够: 必须确认这段已被多数派提交, 否则可能拉到了
                // leader 自己都还没提交的分叉
                if (notifiedCommitPosition >= appendPosition)
                {
                    ConsensusModuleAgent.logReplicationEnded(
                        thisMember.id(),
                        "ELECTION",
                        logReplication.srcArchiveChannel(),
                        logReplication.recordingId(),
                        leaderRecordingId,
                        logReplication.position(),
                        logReplication.hasSynced());

                    appendPosition = logReplication.position();
                    stopLogReplication();
                    updateRecordingLogForReplication(
                        replicationLeadershipTermId, replicationTermBaseLogPosition, replicationStopPosition, nowNs);
                    state(CANVASS, nowNs, "");
                    workCount++;
                }
                else if (nowNs >= replicationDeadlineNs)
                {
                    throw new TimeoutException("timeout awaiting commit position", AeronException.Category.WARN);
                }
            }
        }

        return workCount;
    }

    // FOLLOWER_REPLAY: 与 LEADER_REPLAY 对称, 重放本地落盘未执行的尾巴
    private int followerReplay(final long nowNs)
    {
        int workCount = 0;

        if (null == logReplay)
        {
            if (logPosition < appendPosition)
            {
                if (0 == notifiedCommitPosition)
                {
                    // 还不知道多数派提交到哪, 无从判断能重放到哪; 先上报位置继续等
                    return publishFollowerAppendPosition(nowNs);
                }
                else if (logPosition >= notifiedCommitPosition)
                {
                    // 本地已消费位置反超 commit 位置, 状态不一致, 回摸底
                    state(CANVASS, nowNs, "log replay rejected: logPosition=" + logPosition + " is " +
                        (logPosition > notifiedCommitPosition ? "greater than" : "equal to") +
                        " quorumPosition=" + notifiedCommitPosition);
                }
                else
                {
                    // 关键: 终点取 min(...) —— **绝不重放未提交的日志**,
                    // 那部分可能属于会被截断的分叉, 执行了就回不去了
                    logReplay =
                        consensusModuleAgent.newLogReplay(logPosition, min(appendPosition, notifiedCommitPosition));
                    workCount++;
                }
            }
            else
            {
                // 无尾巴可重放, 按是否需要追赶分流
                state(
                    NULL_POSITION != catchupJoinPosition ? FOLLOWER_CATCHUP_INIT : FOLLOWER_LOG_INIT,
                    nowNs,
                    "nothing to replay");
                workCount++;
            }
        }
        else
        {
            workCount += logReplay.doWork();
            if (logReplay.isDone())
            {
                logPosition = logReplay.position();
                stopReplay();

                if (logPosition == appendPosition)
                {
                    state(
                        NULL_POSITION != catchupJoinPosition ? FOLLOWER_CATCHUP_INIT : FOLLOWER_LOG_INIT,
                        nowNs,
                        "log replay done");
                }
                else
                {
                    state(CANVASS, nowNs, "incomplete log replay: logPosition=" + logPosition +
                        " appendPosition=" + appendPosition);
                }
            }
        }

        return workCount;
    }

    // FOLLOWER_CATCHUP_INIT: 追赶三部曲之一 —— 请 leader 从自己的位置起做定向 replay
    private int followerCatchupInit(final long nowNs)
    {
        if (null == logSubscription)
        {
            logSubscription = addFollowerSubscription();
            addCatchupLogDestination();
        }

        String catchupEndpoint = null;
        final String endpoint = thisMember.catchupEndpoint();
        // 端口配成 ":0"(推荐, 避免冲突)时真实端口由驱动分配, 必须等订阅解析出
        // resolvedEndpoint 后把真实端口拼回去再上报, 否则 leader 无处投递
        if (endpoint.endsWith(":0"))
        {
            final String resolvedEndpoint = logSubscription.resolvedEndpoint();
            if (null != resolvedEndpoint)
            {
                final int i = resolvedEndpoint.lastIndexOf(':');
                catchupEndpoint = endpoint.substring(0, endpoint.length() - 2) + resolvedEndpoint.substring(i);
            }
        }
        else
        {
            catchupEndpoint = endpoint;
        }

        if (null != catchupEndpoint && sendCatchupPosition(catchupEndpoint))
        {
            timeOfLastUpdateNs = nowNs;
            consensusModuleAgent.catchupInitiated(nowNs);
            state(FOLLOWER_CATCHUP_AWAIT, nowNs, "");
        }
        else if (nowNs >= (timeOfLastStateChangeNs + ctx.leaderHeartbeatTimeoutNs()))
        {
            throw new TimeoutException("failed to send catchup position", AeronException.Category.WARN);
        }

        return 1;
    }

    // FOLLOWER_CATCHUP_AWAIT: 追赶三部曲之二 —— 等 leader 的定向 replay 流到达
    private int followerCatchupAwait(final long nowNs)
    {
        int workCount = 0;

        // 按 logSessionId 认领: 同一订阅上可能有多条流
        final Image image = logSubscription.imageBySessionId(logSessionId);
        if (null != image)
        {
            verifyLogJoinPosition("followerCatchupAwait", image.joinPosition());
            if (consensusModuleAgent.tryJoinLogAsFollower(image, isLeaderStartup, nowNs))
            {
                state(FOLLOWER_CATCHUP, nowNs, "");
                workCount++;
            }
            else if (ChannelEndpointStatus.ERRORED == logSubscription.channelStatus())
            {
                final String message = "failed to add catchup log as follower - " + logSubscription.channel();
                throw new ClusterException(message, AeronException.Category.WARN);
            }
            else if (nowNs >= (timeOfLastStateChangeNs + ctx.leaderHeartbeatTimeoutNs()))
            {
                throw new TimeoutException("failed to join catchup log as follower", AeronException.Category.WARN);
            }
        }
        else if (nowNs >= (timeOfLastStateChangeNs + ctx.leaderHeartbeatTimeoutNs()))
        {
            throw new TimeoutException("failed to join catchup log", AeronException.Category.WARN);
        }

        return workCount;
    }

    // FOLLOWER_CATCHUP: 追赶三部曲之三 —— 消费 replay 流直到追平, 再无缝并入 live 日志
    private int followerCatchup(final long nowNs)
    {
        int workCount = consensusModuleAgent.catchupPoll(notifiedCommitPosition, nowNs);

        // 快追平时**提前**挂上 live destination, 让两条流有一段重叠 ——
        // 切换时因此不丢帧也不断流(即 Archive 的 ReplayMerge 思路)
        if (null == consensusModuleAgent.liveLogDestination() &&
            consensusModuleAgent.isCatchupNearLive(max(catchupJoinPosition, notifiedCommitPosition)))
        {
            addLiveLogDestination();
            workCount++;
        }

        // 出口四个条件缺一不可: 追上目标、追上已知 commit 位置、追赶通道已拆、且不在打快照
        final long position = ctx.commitPositionCounter().getPlain();
        if (position >= catchupJoinPosition &&
            position >= notifiedCommitPosition &&
            null == consensusModuleAgent.catchupLogDestination() &&
            ConsensusModule.State.SNAPSHOT != consensusModuleAgent.state())
        {
            appendPosition = position;
            logPosition = position;
            state(FOLLOWER_LOG_INIT, nowNs, "");
            workCount++;
        }

        return workCount;
    }

    // FOLLOWER_LOG_INIT: 建立对 leader live 日志(MDC 流)的订阅
    private int followerLogInit(final long nowNs)
    {
        if (null == logSubscription)
        {
            if (NULL_SESSION_ID != logSessionId)
            {
                logSubscription = addFollowerSubscription();
                addLiveLogDestination();
                state(FOLLOWER_LOG_AWAIT, nowNs, "");
            }
        }
        else
        {
            // 订阅已存在(刚从追赶路径过来, 那条订阅已挂过 live destination), 直接就绪
            state(FOLLOWER_READY, nowNs, "");
        }

        return 1;
    }

    // FOLLOWER_LOG_AWAIT: 等 live 日志的 Image 到达并接入
    private int followerLogAwait(final long nowNs)
    {
        int workCount = 0;

        final Image image = logSubscription.imageBySessionId(logSessionId);
        if (null != image)
        {
            verifyLogJoinPosition("followerLogAwait", image.joinPosition());
            if (consensusModuleAgent.tryJoinLogAsFollower(image, isLeaderStartup, nowNs))
            {
                updateRecordingLog(nowNs);
                state(FOLLOWER_READY, nowNs, "");
                workCount++;
            }
            else if (nowNs >= (timeOfLastStateChangeNs + ctx.leaderHeartbeatTimeoutNs()))
            {
                throw new TimeoutException("failed to join live log as follower", AeronException.Category.WARN);
            }
        }
        else if (ChannelEndpointStatus.ERRORED == logSubscription.channelStatus())
        {
            final String message = "failed to add live log as follower - " + logSubscription.channel();
            throw new ClusterException(message, AeronException.Category.WARN);
        }
        else if (nowNs >= (timeOfLastStateChangeNs + ctx.leaderHeartbeatTimeoutNs()))
        {
            throw new TimeoutException("failed to join live log", AeronException.Category.WARN);
        }

        return workCount;
    }

    // FOLLOWER_READY: 向 leader 上报就绪 —— 这一条正是 leader 在 LEADER_READY 里等的多数派确认
    private int followerReady(final long nowNs)
    {
        if (consensusPublisher.appendPosition(
            leaderMember.publication(), leadershipTermId, logPosition, thisMember.id(), APPEND_POSITION_FLAG_NONE))
        {
            consensusModuleAgent.electionComplete(nowNs);
            state(CLOSED, nowNs, "");
        }
        else if (nowNs >= (timeOfLastStateChangeNs + ctx.leaderHeartbeatTimeoutNs()))
        {
            throw new TimeoutException("ready follower failed to notify leader", AeronException.Category.WARN);
        }

        return 1;
    }

    private void placeVote(final long candidateTermId, final int candidateId, final boolean vote)
    {
        final ClusterMember candidate = clusterMemberByIdMap.get(candidateId);
        if (null != candidate)
        {
            consensusPublisher.placeVote(
                candidate.publication(),
                candidateTermId,
                logLeadershipTermId,
                appendPosition,
                candidateId,
                thisMember.id(),
                vote);
        }
    }

    private int publishNewLeadershipTermOnInterval(final long quorumPosition, final long nowNs)
    {
        int workCount = 0;

        if (hasUpdateIntervalExpired(nowNs, ctx.leaderHeartbeatIntervalNs()))
        {
            timeOfLastUpdateNs = nowNs;
            publishNewLeadershipTerm(quorumPosition, nanosToTimestamp(ctx, nowNs));
            workCount++;
        }

        return workCount;
    }

    private int publishCommitPositionOnInterval(final long quorumPosition, final long nowNs)
    {
        int workCount = 0;

        // We would stop sending `commitPosition` if `quorumPosition` regresses (goes backwards) during election. This
        // is fine, because the NewLeadershipTerm continues to be sent on a regular interval.
        if (lastPublishedCommitPosition < quorumPosition ||
            (lastPublishedCommitPosition == quorumPosition &&
            hasIntervalExpired(nowNs, timeOfLastCommitPositionUpdateNs, ctx.leaderHeartbeatIntervalNs())))
        {
            timeOfLastCommitPositionUpdateNs = nowNs;
            lastPublishedCommitPosition = quorumPosition;
            // use `leadershipTermId` of the election, i.e. match the value used for the `NewLeadershipTerm` event
            consensusModuleAgent.publishCommitPosition(quorumPosition, leadershipTermId);
            workCount++;
        }

        return workCount;
    }

    // 向所有其他成员广播自己的日志坐标
    private void publishCanvassPosition()
    {
        for (final ClusterMember member : clusterMembers)
        {
            if (member.id() != thisMember.id())
            {
                // 顺带补建缺失的 Publication: 对方可能刚重启或此前建连失败,
                // 摸底阶段正好是重试建连的时机
                if (null == member.publication())
                {
                    ClusterMember.tryAddPublication(
                        member,
                        ctx.consensusStreamId(),
                        ctx.aeron(),
                        ctx.countedErrorHandler());
                }

                consensusPublisher.canvassPosition(
                    member.publication(), logLeadershipTermId, appendPosition, leadershipTermId, thisMember.id());
            }
        }
    }

    private void publishNewLeadershipTerm(final long quorumPosition, final long timestamp)
    {
        for (final ClusterMember member : clusterMembers)
        {
            publishNewLeadershipTerm(member, logLeadershipTermId, quorumPosition, timestamp);
        }
    }

    // 向单个成员宣告新任期
    private void publishNewLeadershipTerm(
        final ClusterMember member,
        final long logLeadershipTermId,
        final long quorumPosition,
        final long timestamp)
    {
        // logSessionId 未就绪(尚未 LEADER_INIT)时不发, 否则 follower 无法认领日志流
        if (member.id() != thisMember.id() && NULL_SESSION_ID != logSessionId)
        {
            // 捎带**下一任期**的三元组(next*), 这是给日志落后的 follower 的导航数据:
            // 它据此算出该复制到哪个位置为止(见 onNewLeadershipTerm).
            // 查不到该条目说明对方的日志任期已是最后一个, 退化为用本节点 appendPosition 作边界
            final RecordingLog.Entry logNextTermEntry =
                ctx.recordingLog().findTermEntry(logLeadershipTermId + 1);

            final long nextLeadershipTermId = null != logNextTermEntry ?
                logNextTermEntry.leadershipTermId : leadershipTermId;
            final long nextTermBaseLogPosition = null != logNextTermEntry ?
                logNextTermEntry.termBaseLogPosition : appendPosition;

            final long nextLogPosition = null != logNextTermEntry ?
                (NULL_POSITION != logNextTermEntry.logPosition ? logNextTermEntry.logPosition : appendPosition) :
                NULL_POSITION;

            consensusPublisher.newLeadershipTerm(
                member.publication(),
                logLeadershipTermId,
                nextLeadershipTermId,
                nextTermBaseLogPosition,
                nextLogPosition,
                leadershipTermId,
                appendPosition,
                appendPosition,
                quorumPosition,
                consensusModuleAgent.logRecordingId(),
                timestamp,
                thisMember.id(),
                logSessionId,
                ctx.appVersion(),
                isLeaderStartup);
        }
    }

    private int publishFollowerReplicationPosition(final long nowNs)
    {
        final long position = logReplication.position();
        if (position > appendPosition ||
            (position == appendPosition && hasUpdateIntervalExpired(nowNs, ctx.leaderHeartbeatIntervalNs())))
        {
            if (consensusPublisher.appendPosition(
                leaderMember.publication(), leadershipTermId, position, thisMember.id(), APPEND_POSITION_FLAG_NONE))
            {
                appendPosition = position;
                timeOfLastUpdateNs = nowNs;
                return 1;
            }
        }

        return 0;
    }

    private int publishFollowerAppendPosition(final long nowNs)
    {
        if (lastPublishedAppendPosition != appendPosition ||
            hasUpdateIntervalExpired(nowNs, ctx.leaderHeartbeatIntervalNs()))
        {
            if (consensusPublisher.appendPosition(
                leaderMember.publication(),
                leadershipTermId,
                appendPosition,
                thisMember.id(),
                APPEND_POSITION_FLAG_NONE))
            {
                lastPublishedAppendPosition = appendPosition;
                timeOfLastUpdateNs = nowNs;
                return 1;
            }
        }
        return 0;
    }

    private boolean sendCatchupPosition(final String catchupEndpoint)
    {
        return consensusPublisher.catchupPosition(
            leaderMember.publication(), leadershipTermId, logPosition, thisMember.id(), catchupEndpoint);
    }

    private void addCatchupLogDestination()
    {
        final String destination = ChannelUri.createDestinationUri(ctx.logChannel(), thisMember.catchupEndpoint());
        logSubscription.addDestination(destination);
        consensusModuleAgent.catchupLogDestination(destination);
    }

    private void addLiveLogDestination()
    {
        final String destination;
        if (ctx.isLogMdc())
        {
            destination = ChannelUri.createDestinationUri(ctx.logChannel(), thisMember.logEndpoint());
        }
        else
        {
            destination = ctx.logChannel();
        }
        logSubscription.addDestination(destination);
        consensusModuleAgent.liveLogDestination(destination);
    }

    // 建 follower 侧的日志订阅
    private Subscription addFollowerSubscription()
    {
        final Aeron aeron = ctx.aeron();
        final ChannelUri logChannelUri = ChannelUri.parse(ctx.logChannel());
        final String channel = new ChannelUriStringBuilder()
            .media(UDP_MEDIA)
            .tags(aeron.nextCorrelationId() + "," + aeron.nextCorrelationId())
            // destination 由代码显式增删, 追赶流与 live 流才能并存并完成切换
            .controlMode(MDC_CONTROL_MODE_MANUAL)
            .sessionId(logSessionId)          // 锁定本任期 leader 那条流, 隔离旧任期残留
            .group(Boolean.TRUE)              // 按组播语义处理
            .rejoin(Boolean.FALSE)            // 流结束后不自动重连: 换届必须走选举
            .socketRcvbufLength(logChannelUri)    // 与 leader 侧配置保持一致
            .receiverWindowLength(logChannelUri)
            .alias("log-cm")
            .build();

        return aeron.addSubscription(channel, ctx.logStreamId());
    }

    // 唯一的状态转移入口, 顺带在进入特定状态时做副作用
    private void state(final ElectionState newState, final long nowNs, final String reason)
    {
        if (newState != state)
        {
            if (CANVASS == state)
            {
                isExtendedCanvass = false;  // 离开首轮摸底后不再用加长超时
            }

            switch (newState)
            {
                case CANVASS:
                    resetMembers();
                    consensusModuleAgent.role(Cluster.Role.FOLLOWER);
                    break;

                case CANDIDATE_BALLOT:
                    consensusModuleAgent.role(Cluster.Role.CANDIDATE);
                    break;

                case LEADER_LOG_REPLICATION:
                    consensusModuleAgent.role(Cluster.Role.LEADER);
                    // 日志 Publication **在此建立**, logSessionId 由此产生 ——
                    // 所以更早的状态里它还是 NULL_SESSION_ID
                    logSessionId = consensusModuleAgent.addLogPublication(appendPosition);
                    break;

                case FOLLOWER_LOG_REPLICATION:
                case FOLLOWER_REPLAY:
                    consensusModuleAgent.role(Cluster.Role.FOLLOWER);
                    break;

                default:
                    break;
            }

            logStateChange(
                thisMember.id(),
                state,
                newState,
                null != leaderMember ? leaderMember.id() : NULL_VALUE,
                candidateTermId,
                leadershipTermId,
                logPosition,
                logLeadershipTermId,
                appendPosition,
                catchupJoinPosition,
                reason);

            state = newState;
            // 写共享内存计数器: 外部工具据此实时观测选举进程, 无需连接也无需协议
            ctx.electionStateCounter().setRelease(newState.code());
            timeOfLastStateChangeNs = nowNs;
            // 计时基准回拨到"很久以前", 使新状态的周期性动作立即触发一次而不必等一个间隔
            timeOfLastUpdateNs = initialTimeOfLastUpdateNs;
            timeOfLastCommitPositionUpdateNs = initialTimeOfLastUpdateNs;
        }
    }

    private void stopCatchup()
    {
        consensusModuleAgent.stopAllCatchups();
        catchupJoinPosition = NULL_POSITION;
    }

    private void resetMembers()
    {
        ClusterMember.reset(clusterMembers);
        thisMember.leadershipTermId(leadershipTermId).logPosition(appendPosition);
        leaderMember = null;
    }

    private void stopReplay()
    {
        if (null != logReplay)
        {
            logReplay.close();
            logReplay = null;
        }
        lastPublishedAppendPosition = 0;
    }

    private void stopLogReplication()
    {
        if (null != logReplication)
        {
            logReplication.close();
            logReplication = null;
        }
        replicationDeadlineNs = 0;
        lastPublishedCommitPosition = 0;
    }

    private void ensureRecordingLogCoherent(
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long nowNs)
    {
        ensureRecordingLogCoherent(
            ctx,
            consensusModuleAgent.logRecordingId(),
            initialLogLeadershipTermId,
            initialTermBaseLogPosition,
            leadershipTermId,
            termBaseLogPosition,
            logPosition,
            nowNs);
    }

    static void ensureRecordingLogCoherent(
        final ConsensusModule.Context ctx,
        final long recordingId,
        final long initialLogLeadershipTermId,
        final long initialTermBaseLogPosition,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long nowNs)
    {
        if (NULL_VALUE == recordingId)
        {
            // This can happen during a log replication if the initial appendPosition != 0 and
            // nextTermLogPosition == appendPosition.
            return;
        }

        final long timestamp = nanosToTimestamp(ctx, nowNs);
        final RecordingLog recordingLog = ctx.recordingLog();

        recordingLog.ensureCoherent(
            recordingId,
            initialLogLeadershipTermId,
            initialTermBaseLogPosition,
            leadershipTermId,
            NULL_VALUE != termBaseLogPosition ? termBaseLogPosition : initialTermBaseLogPosition,
            logPosition,
            nowNs,
            timestamp,
            ctx.fileSyncLevel());
    }

    private void updateRecordingLog(final long nowNs)
    {
        ensureRecordingLogCoherent(leadershipTermId, logPosition, NULL_VALUE, nowNs);
        logLeadershipTermId = leadershipTermId;
    }

    private void updateRecordingLogForReplication(
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long nowNs)
    {
        ensureRecordingLogCoherent(leadershipTermId, termBaseLogPosition, logPosition, nowNs);
        logLeadershipTermId = leadershipTermId;
    }

    private void verifyLogJoinPosition(final String state, final long joinPosition)
    {
        if (joinPosition != logPosition)
        {
            final String inequality = joinPosition < logPosition ? " less " : " greater ";
            throw new ClusterEvent(
                state + " - joinPosition=" + joinPosition + inequality + "than logPosition=" + logPosition);
        }
    }

    private boolean hasUpdateIntervalExpired(final long nowNs, final long intervalNs)
    {
        return hasIntervalExpired(nowNs, timeOfLastUpdateNs, intervalNs);
    }

    private boolean hasIntervalExpired(
        final long nowNs, final long previousTimestampForIntervalNs, final long intervalNs)
    {
        return (nowNs - previousTimestampForIntervalNs) >= intervalNs;
    }

    private void logStateChange(
        final int memberId,
        final ElectionState oldState,
        final ElectionState newState,
        final int leaderId,
        final long candidateTermId,
        final long leadershipTermId,
        final long logPosition,
        final long logLeadershipTermId,
        final long appendPosition,
        final long catchupPosition,
        final String reason)
    {
        /*
        System.out.println("Election: memberId=" + memberId + " " + oldState + " -> " + newState +
            " leaderId=" + leaderId +
            " candidateTermId=" + candidateTermId +
            " leadershipTermId=" + leadershipTermId +
            " logPosition=" + logPosition +
            " logLeadershipTermId=" + logLeadershipTermId +
            " appendPosition=" + appendPosition +
            " catchupPosition=" + catchupPosition +
            " notifiedCommitPosition=" + notifiedCommitPosition +
            " reason=" + reason);
         */
    }

    private void prepareForNewLeadership(final long nowNs)
    {
        final long lastAppendPosition = consensusModuleAgent.prepareForNewLeadership(logPosition, nowNs);
        if (NULL_POSITION != lastAppendPosition)
        {
            appendPosition = lastAppendPosition;
        }
    }

    private static long nowNs(final ConsensusModule.Context ctx)
    {
        return ctx.clusterClock().timeNanos();
    }

    private static long nanosToTimestamp(final ConsensusModule.Context ctx, final long timeNs)
    {
        return ctx.clusterClock().timeUnit().convert(timeNs, TimeUnit.NANOSECONDS);
    }

    private static long timestampToNanos(final ConsensusModule.Context ctx, final long timestamp)
    {
        return ctx.clusterClock().timeUnit().toNanos(timestamp);
    }

    public String toString()
    {
        return "Election{" +
            "clusterMembers=" + Arrays.toString(clusterMembers) +
            ", thisMember=" + thisMember +
            ", leaderMember=" + leaderMember +
            ", initialLogLeadershipTermId=" + initialLogLeadershipTermId +
            ", initialTimeOfLastUpdateNs=" + initialTimeOfLastUpdateNs +
            ", initialTermBaseLogPosition=" + initialTermBaseLogPosition +
            ", isNodeStartup=" + isNodeStartup +
            ", timeOfLastStateChangeNs=" + timeOfLastStateChangeNs +
            ", timeOfLastUpdateNs=" + timeOfLastUpdateNs +
            ", timeOfLastCommitPositionUpdateNs=" + timeOfLastCommitPositionUpdateNs +
            ", nominationDeadlineNs=" + nominationDeadlineNs +
            ", logPosition=" + logPosition +
            ", appendPosition=" + appendPosition +
            ", notifiedCommitPosition=" + notifiedCommitPosition +
            ", catchupJoinPosition=" + catchupJoinPosition +
            ", replicationLeadershipTermId=" + replicationLeadershipTermId +
            ", replicationStopPosition=" + replicationStopPosition +
            ", replicationDeadlineNs=" + replicationDeadlineNs +
            ", replicationTermBaseLogPosition=" + replicationTermBaseLogPosition +
            ", leaderRecordingId=" + leaderRecordingId +
            ", leadershipTermId=" + leadershipTermId +
            ", logLeadershipTermId=" + logLeadershipTermId +
            ", candidateTermId=" + candidateTermId +
            ", lastPublishedCommitPosition=" + lastPublishedCommitPosition +
            ", logSessionId=" + logSessionId +
            ", gracefulClosedLeaderId=" + gracefulClosedLeaderId +
            ", isFirstInit=" + isFirstInit +
            ", isLeaderStartup=" + isLeaderStartup +
            ", isExtendedCanvass=" + isExtendedCanvass +
            ", state=" + state +
            ", logSubscription=" + logSubscription +
            ", logReplay=" + logReplay +
            ", logReplication=" + logReplication +
            '}';
    }
}
