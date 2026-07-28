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
import io.aeron.ControlledFragmentAssembler;
import io.aeron.Counter;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.archive.client.RecordingSignalPoller;
import io.aeron.archive.client.ReplicationParams;
import io.aeron.archive.codecs.ControlResponseCode;
import io.aeron.archive.codecs.ControlResponseDecoder;
import io.aeron.archive.codecs.RecordingSignal;
import io.aeron.archive.codecs.RecordingSignalEventDecoder;
import io.aeron.archive.codecs.SourceLocation;
import io.aeron.archive.status.RecordingPos;
import io.aeron.cluster.client.ClusterEvent;
import io.aeron.cluster.client.ClusterException;
import io.aeron.cluster.codecs.AdminRequestDecoder;
import io.aeron.cluster.codecs.AdminRequestType;
import io.aeron.cluster.codecs.AdminResponseCode;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.codecs.ClusterAction;
import io.aeron.cluster.codecs.MessageHeaderDecoder;
import io.aeron.cluster.codecs.SessionMessageHeaderDecoder;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusterClock;
import io.aeron.cluster.service.ClusterMarkFile;
import io.aeron.cluster.service.ClusterTerminationException;
import io.aeron.cluster.service.RecoveryState;
import io.aeron.cluster.service.SnapshotDurationTracker;
import io.aeron.driver.DutyCycleTracker;
import io.aeron.driver.media.UdpChannel;
import io.aeron.exceptions.AeronException;
import io.aeron.logbuffer.ControlledFragmentHandler;
import io.aeron.logbuffer.Header;
import io.aeron.security.AuthorisationService;
import io.aeron.status.LocalSocketAddressStatus;
import io.aeron.status.ReadableCounter;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableRingBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.SemanticVersion;
import org.agrona.Strings;
import org.agrona.collections.Int2ObjectHashMap;
import org.agrona.collections.Long2LongCounterMap;
import org.agrona.collections.LongArrayQueue;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.AgentInvoker;
import org.agrona.concurrent.AgentTerminationException;
import org.agrona.concurrent.CountedErrorHandler;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.status.CountersReader;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static io.aeron.Aeron.NULL_VALUE;
import static io.aeron.ChannelUri.transformAlias;
import static io.aeron.CommonContext.ALIAS_PARAM_NAME;
import static io.aeron.CommonContext.CONTROL_MODE_RESPONSE;
import static io.aeron.CommonContext.ENDPOINT_PARAM_NAME;
import static io.aeron.CommonContext.EOS_PARAM_NAME;
import static io.aeron.CommonContext.INITIAL_TERM_ID_PARAM_NAME;
import static io.aeron.CommonContext.IPC_CHANNEL;
import static io.aeron.CommonContext.LINGER_PARAM_NAME;
import static io.aeron.CommonContext.MDC_CONTROL_MODE_MANUAL;
import static io.aeron.CommonContext.MDC_CONTROL_MODE_PARAM_NAME;
import static io.aeron.CommonContext.MDC_CONTROL_PARAM_NAME;
import static io.aeron.CommonContext.MTU_LENGTH_PARAM_NAME;
import static io.aeron.CommonContext.REJOIN_PARAM_NAME;
import static io.aeron.CommonContext.RELIABLE_STREAM_PARAM_NAME;
import static io.aeron.CommonContext.SESSION_ID_PARAM_NAME;
import static io.aeron.CommonContext.SPIES_SIMULATE_CONNECTION_PARAM_NAME;
import static io.aeron.CommonContext.SPY_PREFIX;
import static io.aeron.CommonContext.TAGS_PARAM_NAME;
import static io.aeron.CommonContext.TERM_ID_PARAM_NAME;
import static io.aeron.CommonContext.TERM_OFFSET_PARAM_NAME;
import static io.aeron.CommonContext.UDP_CHANNEL;
import static io.aeron.archive.client.AeronArchive.NULL_LENGTH;
import static io.aeron.archive.client.AeronArchive.NULL_POSITION;
import static io.aeron.archive.client.ArchiveException.UNKNOWN_REPLAY;
import static io.aeron.archive.client.ReplayMerge.LIVE_ADD_MAX_WINDOW;
import static io.aeron.archive.codecs.SourceLocation.LOCAL;
import static io.aeron.cluster.ConsensusModule.CLUSTER_ACTION_FLAGS_DEFAULT;
import static io.aeron.cluster.ConsensusModule.CLUSTER_ACTION_FLAGS_STANDBY_SNAPSHOT;
import static io.aeron.cluster.ConsensusModule.Configuration.SERVICE_ID;
import static io.aeron.cluster.ConsensusModule.Configuration.SNAPSHOT_TYPE_ID;
import static io.aeron.cluster.ServiceAck.pollServiceAcks;
import static io.aeron.cluster.service.ClusteredServiceContainer.Configuration.MARK_FILE_UPDATE_INTERVAL_NS;
import static io.aeron.exceptions.AeronException.Category.WARN;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * 共识模块的<b>主体</b>, 整个 Aeron Cluster 的中枢. 一个 Agrona {@link Agent},
 * 独占一个线程, 所有状态由它单写, 因此内部<b>无锁无同步</b>——这是理解本类的前提:
 * 看到的每一个字段读写都在同一个线程上, 不必寻找可见性保证.
 * <p>
 * 它统管这些事:
 * <ul>
 *     <li><b>共识</b>: 选举由 {@link Election} 承担, 本类负责在何时进入选举
 *     （{@link #enterElection}）以及选举完成后的收尾; 日志复制与 commit 位置推进在这里;</li>
 *     <li><b>会话</b>: 客户端接入、认证、超时由 {@link SessionManager} 承担, 本类负责把
 *     ingress 消息追加进日志;</li>
 *     <li><b>服务</b>: 经 {@link ServiceProxy} 与服务容器通信, 用 {@link ServiceAck} 收集各服务
 *     对快照/换届/关停的确认;</li>
 *     <li><b>定时器</b>: {@link TimerService} 的到期回调也要走日志, 保证各节点触发一致;</li>
 *     <li><b>运维</b>: 快照、挂起、关停、成员观测的开关（ClusterControl 计数器）.</li>
 * </ul>
 * <p>
 * <b>duty cycle 分两档</b>（{@link #doWork()}）:
 * <ul>
 *     <li>每轮都跑的<b>快路径</b>: 共识消息轮询 + {@link #consensusWork} 里的日志收发,
 *     延迟敏感, 不能有多余动作;</li>
 *     <li>约 10ms 一次的<b>慢路径</b>{@link #slowTickWork}: 会话超时、心跳超时检查、mark file
 *     刷新、Archive 事件轮询等不需要每轮做的事. 上一轮有活干时把间隔压到 1ns,
 *     即"忙的时候慢路径也变快", 空闲时才真正退避.</li>
 * </ul>
 * <p>
 * <b>角色决定行为</b>: LEADER 收 ingress、驱动定时器、推进 commit 位置并广播;
 * FOLLOWER 只消费 leader 的日志、上报自己的位置, 并在心跳超时时发起选举.
 * 处于选举中（{@code election != null}）时, 常规共识工作全部让位给 {@link Election#doWork}.
 * <p>
 * 本类还实现 {@link IdleStrategy}: 把自己交给上层 AgentRunner 作为空闲策略,
 * 从而在空闲等待时仍能顺带驱动 Aeron 客户端的 conductor（见 {@link #idle()}）, 避免死等.
 */
final class ConsensusModuleAgent
    implements Agent, IdleStrategy, TimerService.TimerHandler, ConsensusModuleSnapshotListener, ConsensusModuleControl
{
    static final long SLOW_TICK_INTERVAL_NS = MILLISECONDS.toNanos(10);
    static final short APPEND_POSITION_FLAG_NONE = 0;
    static final short APPEND_POSITION_FLAG_CATCHUP = 1;

    private final long leaderHeartbeatIntervalNs;
    private final long leaderHeartbeatTimeoutNs;
    private long unavailableCounterHandlerRegistrationId;
    private long leadershipTermId = NULL_VALUE;
    // 等待各服务 ack 的日志位置与本轮 ack 的序号: 快照/换届/关停都要求全部服务在**同一位置**确认,
    // serviceAckId 递增用于区分先后两轮 ack, 防止把上一轮的迟到 ack 算进本轮.
    private long expectedAckPosition = 0;
    private long serviceAckId = 0;
    // 关停目标位置: 全体节点在同一日志位置停机, 保证停机时状态一致(见 ClusterTermination).
    private long terminationPosition = NULL_POSITION;
    private long terminationLeadershipTermId = NULL_VALUE;
    // follower 侧: leader 告知的已提交位置, 是 logAdapter 消费的上限——绝不消费未提交的日志.
    private long notifiedCommitPosition = 0;
    private long lastAppendPosition = NULL_POSITION;
    private long lastQuorumBacktrackCommitPosition = NULL_POSITION;
    private long timeOfLastLogUpdateNs = 0;
    private long timeOfLastAppendPositionUpdateNs = 0;
    private long timeOfLastAppendPositionSendNs = 0;
    private long timeOfLastLeaderUpdateNs;
    private long slowTickDeadlineNs = 0;
    private long markFileUpdateDeadlineNs = 0;

    private final ClusterMember[] activeMembers;
    private final ClusterMember thisMember;
    private final long[] rankedPositions;
    private final long[] serviceClientIds;
    private final int serviceCount;
    private final int memberId;
    private final Counter commitPosition;

    private long logPublicationChannelTag;
    // Archive 录制进度计数器的只读视图(共享内存): 日志"已落盘到哪"由 Archive 线程写、这里读,
    // 无需任何跨线程通信. 它是本节点 appendPosition 的权威来源.
    private ReadableCounter appendPosition = null;
    private ConsensusModule.State state = ConsensusModule.State.INIT;
    private Cluster.Role role = Cluster.Role.FOLLOWER;
    private ClusterMember leaderMember;
    private final ArrayDeque<ServiceAck>[] serviceAckQueues;
    private final Counter clusterRoleCounter;
    private final ClusterMarkFile markFile;
    private final AgentInvoker aeronClientInvoker;
    private final ClusterClock clusterClock;
    private final LongConsumer clusterTimeConsumer;
    private final TimeUnit clusterTimeUnit;
    private final TimerService timerService;
    private final Counter moduleState;
    private final Counter controlToggle;
    private final Counter nodeControlToggle;
    private final ConsensusModuleAdapter consensusModuleAdapter;
    private final ServiceProxy serviceProxy;
    private final IngressAdapter ingressAdapter;
    private final EgressPublisher egressPublisher;
    private final LogPublisher logPublisher;
    private final LogAdapter logAdapter;
    private final ConsensusAdapter consensusAdapter;
    private final ConsensusPublisher consensusPublisher = new ConsensusPublisher();
    private final Int2ObjectHashMap<ClusterMember> clusterMemberByIdMap = new Int2ObjectHashMap<>();
    private final SessionManager sessionManager;
    // 以下三个 uncommitted* 结构服务于同一件事: 换主导致日志截断时把本地推测性的动作回滚.
    // 定时器到期、状态变更都是先写日志再生效, 未提交前都可能被推翻.
    private final Long2LongCounterMap expiredTimerCountByCorrelationIdMap = new Long2LongCounterMap(0);
    private final LongArrayQueue uncommittedTimers = new LongArrayQueue(Long.MAX_VALUE);
    private final LongArrayQueue uncommittedPreviousState = new LongArrayQueue(Long.MAX_VALUE);
    private final PendingServiceMessageTracker[] pendingServiceMessageTrackers;
    private final ConsensusModuleExtension consensusModuleExtension;
    private final AuthorisationService authorisationService;
    private final Aeron aeron;
    private final ConsensusModule.Context ctx;
    private final IdleStrategy idleStrategy;
    private final RecordingLog recordingLog;
    private final DutyCycleTracker dutyCycleTracker;
    private final SnapshotDurationTracker totalSnapshotDurationTracker;
    private final ChannelUri responseChannelTemplate;
    private RecordingLog.RecoveryPlan recoveryPlan;
    private AeronArchive archive;
    private AeronArchive extensionArchive;
    private RecordingSignalPoller recordingSignalPoller;
    private Election election;
    private ClusterTermination clusterTermination;
    private long logSubscriptionId = NULL_VALUE;
    private long logRecordingId = NULL_VALUE;
    private long logRecordingStopPosition = 0;
    private String liveLogDestination;
    private String catchupLogDestination;
    private String ingressEndpoints;
    private StandbySnapshotReplicator standbySnapshotReplicator = null;
    private RecordingLogValidator recordingLogValidator = null;
    private String localLogChannel;
    private Subscription extensionLeaderSubscription = null;
    private boolean quitServiceAcked = false;
    private boolean isNodeDeactivating = false;
    private boolean isReactivating = false;

    ConsensusModuleAgent(final ConsensusModule.Context ctx)
    {
        this.ctx = ctx;
        this.aeron = ctx.aeron();
        this.clusterClock = ctx.clusterClock();
        this.clusterTimeUnit = clusterClock.timeUnit();
        this.clusterTimeConsumer = ctx.clusterTimeConsumerSupplier().apply(ctx);
        this.timerService = ctx.timerServiceSupplier().newInstance(clusterTimeUnit, this);
        this.leaderHeartbeatIntervalNs = ctx.leaderHeartbeatIntervalNs();
        this.leaderHeartbeatTimeoutNs = ctx.leaderHeartbeatTimeoutNs();
        this.egressPublisher = ctx.egressPublisher();
        this.moduleState = ctx.moduleStateCounter();
        this.commitPosition = ctx.commitPositionCounter();
        this.controlToggle = ctx.controlToggleCounter();
        this.nodeControlToggle = ctx.nodeControlToggleCounter();
        this.logPublisher = ctx.logPublisher();
        this.idleStrategy = ctx.idleStrategy();
        this.activeMembers = ClusterMember.parse(ctx.clusterMembers());
        this.memberId = ctx.clusterMemberId();
        this.clusterRoleCounter = ctx.clusterNodeRoleCounter();
        this.markFile = ctx.clusterMarkFile();
        this.recordingLog = ctx.recordingLog();
        this.serviceClientIds = new long[ctx.serviceCount()];
        Arrays.fill(serviceClientIds, NULL_VALUE);
        this.serviceCount = ctx.serviceCount();
        this.serviceAckQueues = ServiceAck.newArrayOfQueues(serviceCount);
        this.dutyCycleTracker = ctx.dutyCycleTracker();
        this.totalSnapshotDurationTracker = ctx.totalSnapshotDurationTracker();

        aeronClientInvoker = aeron.conductorAgentInvoker();
        aeronClientInvoker.invoke();

        rankedPositions = new long[ClusterMember.quorumThreshold(activeMembers.length)];
        role(Cluster.Role.FOLLOWER);

        sessionManager = new SessionManager(ctx, activeMembers, consensusPublisher);

        ClusterMember.addClusterMemberIds(activeMembers, clusterMemberByIdMap);
        thisMember = ClusterMember.determineMember(activeMembers, memberId, ctx.memberEndpoints());
        leaderMember = thisMember;

        final ChannelUri consensusUri = ChannelUri.parse(ctx.consensusChannel());
        if (!consensusUri.containsKey(ENDPOINT_PARAM_NAME))
        {
            consensusUri.put(ENDPOINT_PARAM_NAME, thisMember.consensusEndpoint());
        }

        consensusAdapter = new ConsensusAdapter(
            aeron.addSubscription(consensusUri.toString(), ctx.consensusStreamId()), this,
            ctx.consensusModuleExtension());

        ingressAdapter = new IngressAdapter(ctx.ingressFragmentLimit(), this);
        logAdapter = new LogAdapter(this, ctx.logFragmentLimit());

        consensusModuleAdapter = new ConsensusModuleAdapter(
            aeron.addSubscription(ctx.controlChannel(), ctx.consensusModuleStreamId()), this);
        serviceProxy = new ServiceProxy(aeron.addPublication(ctx.controlChannel(), ctx.serviceStreamId()));

        authorisationService = sessionManager.authorisationService();

        pendingServiceMessageTrackers = new PendingServiceMessageTracker[ctx.serviceCount()];
        for (int i = 0, size = ctx.serviceCount(); i < size; i++)
        {
            pendingServiceMessageTrackers[i] = new PendingServiceMessageTracker(
                i, commitPosition, logPublisher, clusterClock);
        }
        this.consensusModuleExtension = ctx.consensusModuleExtension();
        responseChannelTemplate = Strings.isEmpty(ctx.egressChannel()) ? null : ChannelUri.parse(ctx.egressChannel());
    }

    /**
     * {@inheritDoc}
     */
    public void onClose()
    {
        if (!aeron.isClosed())
        {
            aeron.removeUnavailableCounterHandler(unavailableCounterHandlerRegistrationId);

            final CountedErrorHandler errorHandler = ctx.countedErrorHandler();
            CloseHelper.close(errorHandler, consensusModuleExtension);
            CloseHelper.close(errorHandler, extensionArchive);

            logPublisher.disconnect(errorHandler);
            CloseHelper.close(errorHandler, logAdapter.subscription());
            tryStopLogRecording();

            CloseHelper.close(errorHandler, archive);

            if (!ctx.ownsAeronClient())
            {
                ClusterMember.closeConsensusPublications(errorHandler, activeMembers);
                CloseHelper.close(errorHandler, ingressAdapter);
                CloseHelper.close(errorHandler, consensusAdapter);
                CloseHelper.close(errorHandler, serviceProxy);
                CloseHelper.close(errorHandler, consensusModuleAdapter);

                sessionManager.closeSessions(errorHandler, this);
            }

            state(ConsensusModule.State.CLOSED, "closed");
        }

        markFile.signalTerminated();
        ctx.close();
    }

    /**
     * {@inheritDoc}
     */
    public void onStart()
    {
        archive = AeronArchive.connect(ctx.archiveContext().clone());
        recordingSignalPoller = new RecordingSignalPoller(
            archive.controlSessionId(), archive.controlResponsePoller().subscription());

        final long lastTermRecordingId = recordingLog.findLastTermRecordingId();
        if (NULL_VALUE != lastTermRecordingId)
        {
            archive.tryStopRecordingByIdentity(lastTermRecordingId);
        }

        // 恢复入口: 正常启动从"快照 + 日志尾"重建; 带 bootstrapState 的是新集群/迁移的引导起点
        if (null == ctx.bootstrapState())
        {
            replicateStandbySnapshotsForStartup();
            recoveryPlan = recoverFromSnapshotAndLog();
        }
        else
        {
            recoveryPlan = recoverFromBootstrapState();
        }

        ClusterMember.addConsensusPublications(
            activeMembers,
            thisMember,
            ctx.consensusChannel(),
            ctx.consensusStreamId(),
            ctx.enableControlOnConsensusChannel(),
            aeron,
            ctx.countedErrorHandler());

        final long lastLeadershipTermId = recoveryPlan.lastLeadershipTermId();
        final long commitPosition = this.commitPosition.getPlain();
        final long appendedPosition = recoveryPlan.appendedLogPosition();
        logNewElection(memberId, lastLeadershipTermId, commitPosition, appendedPosition, "node started");

        election = new Election(
            true,
            NULL_VALUE,
            lastLeadershipTermId,
            recoveryPlan.lastTermBaseLogPosition(),
            commitPosition,
            appendedPosition,
            activeMembers,
            clusterMemberByIdMap,
            thisMember,
            consensusPublisher,
            ctx,
            this);

        election.doWork(clusterClock.timeNanos());
        state(ConsensusModule.State.ACTIVE, "started");

        if (null != consensusModuleExtension)
        {
            final AeronArchive.Context extensionArchiveCtx = ctx.archiveContext().clone();

            final Function<String, String> suffix = (alias) -> null != alias ? alias + "-ext" : null;
            extensionArchiveCtx
                .controlRequestChannel(transformAlias(extensionArchiveCtx.controlRequestChannel(), suffix))
                .controlResponseChannel(transformAlias(extensionArchiveCtx.controlResponseChannel(), suffix));

            extensionArchive = AeronArchive.connect(extensionArchiveCtx);
        }

        unavailableCounterHandlerRegistrationId = aeron.addUnavailableCounterHandler(this::onUnavailableCounter);
        dutyCycleTracker.update(clusterClock.timeNanos());
    }

    /**
     * {@inheritDoc}
     */
    // Agent 主循环. 返回的 workCount 交给空闲策略: 为 0 表示无事可做, 上层据此退避
    public int doWork()
    {
        final long timestamp = clusterClock.time();
        final long nowNs = clusterClock.convertToNanos(timestamp);
        int workCount = 0;

        dutyCycleTracker.measureAndUpdate(nowNs);

        try
        {
            // 停驻(QUITTING)态的精简循环(hpm 扩展): 不再参与共识,
            // 只保留重新激活所需的最小活动
            if (isNodeDeactivating && state == ConsensusModule.State.QUITTING && quitServiceAcked)
            {
                final NodeControl.ToggleState nodeControlState = NodeControl.ToggleState.get(nodeControlToggle);
                if (NodeControl.ToggleState.REACTIVE == nodeControlState)
                {
                    return reactivateNode();
                }
                else if (NodeControl.ToggleState.INACTIVE == nodeControlState)
                {
                    workCount += checkNodeControlToggle();
                }

                if (nowNs >= slowTickDeadlineNs)
                {
                    workCount += aeronClientInvoker.invoke();
                    slowTickDeadlineNs = nowNs + SLOW_TICK_INTERVAL_NS;
                    if (aeron.isClosed())
                    {
                        throw new AgentTerminationException("unexpected Aeron close");
                    }

                    // keep the mark file live and the archive control session polled while parked, otherwise
                    // monitoring reports the node dead and the archive client is stale on REACTIVE recovery.
                    // Note: polling also makes a parked node self-terminate if the local archive dies
                    // (pollArchiveEvents -> unexpectedTermination); that is intended, as a node without an
                    // archive cannot reactivate, but it means "parked" is not a fully inert state.
                    if (nowNs >= markFileUpdateDeadlineNs)
                    {
                        markFileUpdateDeadlineNs = nowNs + MARK_FILE_UPDATE_INTERVAL_NS;
                        markFile.updateActivityTimestamp(clusterClock.timeMillis());
                    }
                    workCount += pollArchiveEvents();
                }
                workCount += ingressAdapter.poll();
            }
            else
            {
                if (nowNs >= slowTickDeadlineNs)
                {
                    final int slowTickWorkCount = slowTickWork(nowNs);

                    workCount += slowTickWorkCount;
                    // 慢路径有产出就下一轮立刻再来, 否则按正常间隔 —— 忙时不拖慢, 闲时不空转
                    slowTickDeadlineNs = slowTickWorkCount > 0 ? nowNs + 1 : nowNs + SLOW_TICK_INTERVAL_NS;
                }

                workCount += consensusAdapter.poll();

                // 选举期间让位给 Election, 常规业务(consensusWork)暂停
                if (null != election)
                {
                    workCount += election.doWork(nowNs);
                }
                else
                {
                    workCount += consensusWork(timestamp, nowNs);
                }

                if (null != consensusModuleExtension)
                {
                    workCount += consensusModuleExtension.doWork(nowNs);
                }
            }
        }
        catch (final AgentTerminationException ex)
        {
            runTerminationHook();
            throw ex;
        }
        catch (final Exception ex)
        {
            if (null != election)
            {
                election.handleError(nowNs, ex);
            }
            else
            {
                throw ex;
            }
        }

        clusterTimeConsumer.accept(timestamp);

        return workCount;
    }

    public ConsensusModule.Context context()
    {
        return ctx;
    }

    /**
     * {@inheritDoc}
     */
    public int memberId()
    {
        return memberId;
    }

    /**
     * {@inheritDoc}
     */
    public String roleName()
    {
        return ctx.agentRoleName();
    }

    /**
     * {@inheritDoc}
     */
    public long time()
    {
        return clusterClock.time();
    }

    /**
     * {@inheritDoc}
     */
    public TimeUnit timeUnit()
    {
        return clusterTimeUnit;
    }

    /**
     * {@inheritDoc}
     */
    public IdleStrategy idleStrategy()
    {
        return this;
    }

    public void idle()
    {
        checkInterruptStatus();
        aeronClientInvoker.invoke();
        if (aeron.isClosed())
        {
            throw new AgentTerminationException("unexpected Aeron close");
        }

        idleStrategy.idle();
        pollArchiveEvents();
    }

    public void idle(final int workCount)
    {
        checkInterruptStatus();
        aeronClientInvoker.invoke();
        if (aeron.isClosed())
        {
            throw new AgentTerminationException("unexpected Aeron close");
        }

        idleStrategy.idle(workCount);

        if (0 == workCount)
        {
            pollArchiveEvents();
        }
    }

    public void reset()
    {
        idleStrategy.reset();
    }

    /**
     * {@inheritDoc}
     */
    public Aeron aeron()
    {
        return aeron;
    }

    /**
     * {@inheritDoc}
     */
    public AeronArchive archive()
    {
        return extensionArchive;
    }

    /**
     * {@inheritDoc}
     */
    public AuthorisationService authorisationService()
    {
        return authorisationService;
    }

    /**
     * {@inheritDoc}
     */
    public ClusterClientSession getClientSession(final long clusterSessionId)
    {
        return sessionManager.findBySessionId(clusterSessionId);
    }

    /**
     * {@inheritDoc}
     */
    public void closeClusterSession(final long clusterSessionId)
    {
        onServiceCloseSession(clusterSessionId);
    }

    /**
     * {@inheritDoc}
     */
    public int commitPositionCounterId()
    {
        return commitPosition.id();
    }

    /**
     * {@inheritDoc}
     */
    public int clusterId()
    {
        return ctx.clusterId();
    }

    public ClusterMember clusterMember()
    {
        return thisMember;
    }

    @Override
    public ClusterMember[] members()
    {
        return activeMembers;
    }

    @Override
    public Iterable<? extends ClusterClientSession> clientSessions()
    {
        return sessionManager.findAll();
    }

    public void onLoadBeginSnapshot(
        final int appVersion, final TimeUnit timeUnit, final DirectBuffer buffer, final int offset, final int length)
    {
        if (!ctx.appVersionValidator().isVersionCompatible(ctx.appVersion(), appVersion))
        {
            throw new ClusterException(
                "incompatible version: " + SemanticVersion.toString(ctx.appVersion()) +
                    " snapshot=" + SemanticVersion.toString(appVersion),
                AeronException.Category.FATAL);
        }

        if (timeUnit != clusterTimeUnit)
        {
            throw new ClusterException(
                "incompatible time unit: " + clusterTimeUnit + " snapshot=" + timeUnit, AeronException.Category.FATAL);
        }
    }

    public ControlledFragmentHandler.Action onExtensionMessage(
        final int actingBlockLength,
        final int templateId,
        final int schemaId,
        final int actingVersion,
        final DirectBuffer buffer,
        final int offset,
        final int length,
        final Header header)
    {
        if (null != consensusModuleExtension)
        {
            return consensusModuleExtension.onIngressExtensionMessage(
                actingBlockLength, templateId, schemaId, actingVersion, buffer, offset, length, header);
        }
        else
        {
            ctx.countedErrorHandler().onError(new ClusterEvent(
                "expected schemaId=" + MessageHeaderDecoder.SCHEMA_ID + ", actual=" + schemaId));

            return ControlledFragmentHandler.Action.CONTINUE;
        }
    }

    public void onLoadEndSnapshot(final DirectBuffer buffer, final int offset, final int length)
    {
    }

    public void onLoadClusterSession(
        final long clusterSessionId,
        final long correlationId,
        final long openedPosition,
        final long timeOfLastActivity,
        final CloseReason closeReason,
        final int responseStreamId,
        final String responseChannel,
        final DirectBuffer buffer,
        final int offset,
        final int length)
    {
        sessionManager.onLoadClusterSession(
            clusterSessionId,
            correlationId,
            openedPosition,
            timeOfLastActivity,
            closeReason,
            responseStreamId,
            responseChannel);
    }

    public void onLoadConsensusModuleState(
        final long nextSessionId,
        final long nextServiceSessionId,
        final long logServiceSessionId,
        final int pendingMessageCapacity,
        final DirectBuffer buffer,
        final int offset,
        final int length)
    {
        sessionManager.loadNextSessionId(nextSessionId);

        if (pendingServiceMessageTrackers.length > 0)
        {
            pendingServiceMessageTrackers[0].loadState(
                nextServiceSessionId, logServiceSessionId, pendingMessageCapacity);
        }
    }

    public void onLoadPendingMessageTracker(
        final long nextServiceSessionId,
        final long logServiceSessionId,
        final int pendingMessageCapacity,
        final int serviceId,
        final DirectBuffer buffer,
        final int offset,
        final int length)
    {
        if (serviceId < 0 || serviceId >= pendingServiceMessageTrackers.length)
        {
            throw new ClusterException(
                "serviceId=" + serviceId + " invalid for serviceCount=" + pendingServiceMessageTrackers.length);
        }

        pendingServiceMessageTrackers[serviceId].loadState(
            nextServiceSessionId, logServiceSessionId, pendingMessageCapacity);
    }

    public void onLoadPendingMessage(
        final long clusterSessionId, final DirectBuffer buffer, final int offset, final int length)
    {
        final int serviceId = PendingServiceMessageTracker.serviceIdFromLogMessage(clusterSessionId);
        pendingServiceMessageTrackers[serviceId].appendMessage(buffer, offset, length);
    }

    public void onLoadTimer(
        final long correlationId, final long deadline, final DirectBuffer buffer, final int offset, final int length)
    {
        onScheduleTimer(correlationId, deadline);
    }

    public void onSessionConnect(
        final long correlationId,
        final int responseStreamId,
        final int version,
        final String responseChannel,
        final byte[] encodedCredentials,
        final String clientInfo,
        final Header header)
    {
        sessionManager.onSessionConnect(
            correlationId,
            responseStreamId,
            version,
            refineResponseChannel(responseChannel),
            encodedCredentials,
            clientInfo,
            header,
            role,
            ingressEndpoints
        );
    }

    void onSessionClose(final long leadershipTermId, final long clusterSessionId)
    {
        if (leadershipTermId == this.leadershipTermId && Cluster.Role.LEADER == role)
        {
            sessionManager.onSessionClose(leadershipTermId, clusterSessionId);
        }
    }

    void onAdminRequest(
        final long leadershipTermId,
        final long clusterSessionId,
        final long correlationId,
        final AdminRequestType requestType,
        final DirectBuffer payload,
        final int payloadOffset,
        final int payloadLength)
    {
        if (Cluster.Role.LEADER != role || leadershipTermId != this.leadershipTermId)
        {
            return;
        }

        final ClusterSession session = sessionManager.findBySessionId(clusterSessionId);
        if (null == session || session.state() != ClusterSession.State.OPEN)
        {
            return;
        }

        if (!authorisationService.isAuthorised(
            MessageHeaderDecoder.SCHEMA_ID, AdminRequestDecoder.TEMPLATE_ID, requestType, session.encodedPrincipal()))
        {
            final String msg = "Execution of the " + requestType + " request was not authorised";
            egressPublisher.sendAdminResponse(
                session, correlationId, requestType, AdminResponseCode.UNAUTHORISED_ACCESS, msg);
            return;
        }

        if (AdminRequestType.SNAPSHOT == requestType)
        {
            if (ClusterControl.ToggleState.SNAPSHOT.toggle(controlToggle))
            {
                egressPublisher.sendAdminResponse(session, correlationId, requestType, AdminResponseCode.OK, "");
            }
            else
            {
                final String msg = "Failed to switch ClusterControl to the ToggleState.SNAPSHOT state";
                egressPublisher.sendAdminResponse(session, correlationId, requestType, AdminResponseCode.ERROR, msg);
            }
        }
        else
        {
            egressPublisher.sendAdminResponse(
                session, correlationId, requestType, AdminResponseCode.ERROR, "Unknown request type: " + requestType);
        }
    }

    // 客户端业务消息进入共识的入口, 整条写路径最热的一段
    ControlledFragmentAssembler.Action onIngressMessage(
        final long leadershipTermId,
        final long clusterSessionId,
        final DirectBuffer buffer,
        final int offset,
        final int length)
    {
        // 任期不符说明客户端还在往旧 leader 发, 静默丢弃(它很快会收到 REDIRECT)
        if (leadershipTermId == this.leadershipTermId && Cluster.Role.LEADER == role)
        {
            final ClusterSession session = sessionManager.findBySessionId(clusterSessionId);
            if (null != session && session.isOpen())
            {
                // 时间戳由 leader 统一赋予并随日志复制: 各节点重放时用同一个时间,
                // 状态机才能确定性地得到相同结果
                final long timestamp = clusterClock.time();
                if (logPublisher.appendMessage(
                    leadershipTermId, clusterSessionId, timestamp, buffer, offset, length) > 0)
                {
                    session.timeOfLastActivityNs(clusterClock.convertToNanos(timestamp));
                }
                else
                {
                    // 日志背压: 消息留在 ingress 流里下轮重投, 背压原样传导回客户端,
                    // 模块内部因此无需任何缓冲队列
                    return ControlledFragmentHandler.Action.ABORT;
                }
            }
        }

        return ControlledFragmentHandler.Action.CONTINUE;
    }

    void onSessionKeepAlive(final long leadershipTermId, final long clusterSessionId, final Header header)
    {
        if (leadershipTermId == this.leadershipTermId && Cluster.Role.LEADER == role)
        {
            final ClusterSession session = sessionManager.findBySessionId(clusterSessionId);
            if (null != session && session.state() == ClusterSession.State.OPEN)
            {
                session.linkIngressImage(header);
                session.timeOfLastActivityNs(clusterClock.timeNanos());
            }
        }
    }

    void onIngressChallengeResponse(
        final long correlationId, final long clusterSessionId, final byte[] encodedCredentials)
    {
        if (Cluster.Role.LEADER == role)
        {
            sessionManager.onChallengeResponseForUserSession(correlationId, clusterSessionId, encodedCredentials);
        }
        else
        {
            consensusPublisher.challengeResponse(
                leaderMember.publication(), correlationId, clusterSessionId, encodedCredentials);
        }
    }

    void onConsensusChallengeResponse(
        final long correlationId, final long clusterSessionId, final byte[] encodedCredentials)
    {
        sessionManager.onChallengeResponseForBackupSession(correlationId, clusterSessionId, encodedCredentials);
    }

    // 定时器到期回调
    public boolean onTimerEvent(final long correlationId)
    {
        // 到期**不直接通知服务**, 而是先作为 Timer 事件追加进日志 —— 各节点才会在日志的
        // 同一位置触发同一个定时器; 否则本地时钟的细微差异会让状态机发散
        final long appendPosition = logPublisher.appendTimer(correlationId, leadershipTermId, clusterClock.time());
        if (appendPosition > 0)
        {
            // 记入未提交集合: 万一这段日志被截断, 还要回滚成"未触发"
            uncommittedTimers.offerLong(appendPosition);
            uncommittedTimers.offerLong(correlationId);
            return true;
        }

        // 追加失败不算触发, TimerService 会保留该定时器下轮重试
        return false;
    }

    void onCanvassPosition(
        final long logLeadershipTermId,
        final long logPosition,
        final long leadershipTermId,
        final int followerMemberId,
        final int protocolVersion)
    {
        logOnCanvassPosition(
            memberId, logLeadershipTermId, logPosition, leadershipTermId, followerMemberId, protocolVersion);
        checkFollowerForConsensusPublication(followerMemberId);

        if (null != election)
        {
            election.onCanvassPosition(
                logLeadershipTermId, logPosition, leadershipTermId, followerMemberId, protocolVersion);
        }
        else if (Cluster.Role.LEADER == role)
        {
            final ClusterMember follower = clusterMemberByIdMap.get(followerMemberId);
            if (null != follower && logLeadershipTermId <= this.leadershipTermId)
            {
                updateMemberLogPosition(follower, logLeadershipTermId, logPosition);
                stopExistingCatchupReplay(follower);

                final RecordingLog.Entry currentTermEntry = recordingLog.getTermEntry(this.leadershipTermId);
                final long termBaseLogPosition = currentTermEntry.termBaseLogPosition;
                long nextLogLeadershipTermId = NULL_VALUE;
                long nextTermBaseLogPosition = NULL_POSITION;
                long nextLogPosition = NULL_POSITION;

                if (logLeadershipTermId < this.leadershipTermId)
                {
                    final RecordingLog.Entry nextLogEntry = recordingLog.findTermEntry(logLeadershipTermId + 1);
                    nextLogLeadershipTermId = null != nextLogEntry ?
                        nextLogEntry.leadershipTermId : this.leadershipTermId;
                    nextTermBaseLogPosition = null != nextLogEntry ?
                        nextLogEntry.termBaseLogPosition : termBaseLogPosition;
                    nextLogPosition = null != nextLogEntry ? nextLogEntry.logPosition : NULL_POSITION;
                }

                consensusPublisher.newLeadershipTerm(
                    follower.publication(),
                    logLeadershipTermId,
                    nextLogLeadershipTermId,
                    nextTermBaseLogPosition,
                    nextLogPosition,
                    this.leadershipTermId,
                    termBaseLogPosition,
                    logPublisher.position(),
                    commitPosition.getPlain(),
                    logRecordingId,
                    clusterClock.time(),
                    memberId,
                    logPublisher.sessionId(),
                    ctx.appVersion(),
                    false);
            }
        }
    }

    void onRequestVote(
        final long logLeadershipTermId,
        final long logPosition,
        final long candidateTermId,
        final int candidateId,
        final int protocolVersion)
    {
        logOnRequestVote(memberId, logLeadershipTermId, logPosition, candidateTermId, candidateId, protocolVersion);
        if (null != election)
        {
            election.onRequestVote(logLeadershipTermId, logPosition, candidateTermId, candidateId, protocolVersion);
        }
        else if (candidateTermId > leadershipTermId)
        {
            enterElection(false, "unexpected vote request:" +
                " this.leadershipTermId=" + leadershipTermId +
                " candidateTermId=" + candidateTermId);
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
        logOnVote(
            memberId, logLeadershipTermId, logPosition, candidateTermId, candidateId, voterId, vote);
        if (null != election)
        {
            election.onVote(
                logLeadershipTermId, logPosition, candidateTermId, candidateId, voterId, vote);
        }
    }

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
        final int leaderId,
        final int logSessionId,
        final int appVersion,
        final boolean isStartup)
    {
        logOnNewLeadershipTerm(
            memberId,
            logLeadershipTermId,
            nextLeadershipTermId,
            nextTermBaseLogPosition,
            nextLogPosition,
            leadershipTermId,
            termBaseLogPosition,
            logPosition,
            commitPosition,
            leaderRecordingId,
            timestamp,
            leaderId,
            logSessionId,
            appVersion,
            isStartup);

        if (!ctx.appVersionValidator().isVersionCompatible(ctx.appVersion(), appVersion))
        {
            final String error = "incompatible version: " + SemanticVersion.toString(ctx.appVersion()) +
                " log=" + SemanticVersion.toString(appVersion);
            ctx.countedErrorHandler().onError(new ClusterException(error, AeronException.Category.FATAL));
            unexpectedTermination(error);
        }

        final long nowNs = clusterClock.timeNanos();
        if (leadershipTermId >= this.leadershipTermId)
        {
            timeOfLastLeaderUpdateNs = nowNs;
        }

        if (null != election)
        {
            election.onNewLeadershipTerm(
                logLeadershipTermId,
                nextLeadershipTermId,
                nextTermBaseLogPosition,
                nextLogPosition,
                leadershipTermId,
                termBaseLogPosition,
                logPosition,
                commitPosition,
                leaderRecordingId,
                timestamp,
                leaderId,
                logSessionId,
                isStartup);
        }
        else if (Cluster.Role.FOLLOWER == role &&
            leadershipTermId == this.leadershipTermId &&
            leaderId == leaderMember.id())
        {
            notifiedCommitPosition = max(notifiedCommitPosition, commitPosition);
            timeOfLastLogUpdateNs = nowNs;
        }
        else if (leadershipTermId > this.leadershipTermId)
        {
            enterElection(false, "unexpected new leadership term event:" +
                " this.leadershipTermId=" + this.leadershipTermId +
                " newLeadershipTermId=" + leadershipTermId);
        }
    }

    void onAppendPosition(
        final long leadershipTermId,
        final long logPosition,
        final int followerMemberId,
        final short flags)
    {
        logOnAppendPosition(memberId, leadershipTermId, logPosition, followerMemberId, flags);
        if (null != election)
        {
            election.onAppendPosition(leadershipTermId, logPosition, followerMemberId, flags);
        }
        else if (leadershipTermId <= this.leadershipTermId && Cluster.Role.LEADER == role)
        {
            final ClusterMember follower = clusterMemberByIdMap.get(followerMemberId);
            if (null != follower)
            {
                updateMemberLogPosition(follower, leadershipTermId, logPosition);
                trackCatchupCompletion(follower, leadershipTermId, flags);
            }
        }
    }

    void updateMemberLogPosition(final ClusterMember member, final long leadershipTermId, final long logPosition)
    {
        member
            .leadershipTermId(leadershipTermId)
            .logPosition(logPosition)
            .timeOfLastAppendPositionNs(clusterClock.timeNanos());
    }

    // follower 侧提交位置入口: 选举期委派给 Election; 平时同任期且来自当前 leader 才推进消费上限, 更高任期则转选举
    void onCommitPosition(final long leadershipTermId, final long logPosition, final int leaderMemberId)
    {
        logOnCommitPosition(memberId, leadershipTermId, logPosition, leaderMemberId);

        final long nowNs = clusterClock.timeNanos();
        if (leadershipTermId >= this.leadershipTermId)
        {
            timeOfLastLeaderUpdateNs = nowNs;
        }

        if (null != election)
        {
            election.onCommitPosition(leadershipTermId, logPosition, leaderMemberId);
        }
        else if (leadershipTermId == this.leadershipTermId)
        {
            if (leaderMember.id() == leaderMemberId && Cluster.Role.FOLLOWER == role)
            {
                // notifiedCommitPosition 是 follower 消费(执行)日志的上限, 只能单调前进
                notifiedCommitPosition = max(notifiedCommitPosition, logPosition);
                timeOfLastLogUpdateNs = nowNs;
            }
        }
        // 收到更高任期的提交位置=集群已选出新 leader, 本节点落后, 立即转选举重新对齐
        else if (leadershipTermId > this.leadershipTermId)
        {
            enterElection(
                false,
                "unexpected commit position from new leader - " +
                    " memberId=" + memberId +
                    " this.leadershipTermId=" + this.leadershipTermId +
                    " this.leaderMemberId=" + leaderMember.id() +
                    " this.commitPosition=" + this.commitPosition.getPlain() +
                    " this.appendPosition=" +
                    (null != appendPosition ? appendPosition.getPlain() : NULL_POSITION) +
                    " newLeadershipTermId=" + leadershipTermId +
                    " newLeaderMemberId=" + leaderMemberId +
                    " newCommitPosition=" + logPosition + ")");
        }
    }

    // 【追赶流程 · leader 侧起点】为落后的 follower 开一条**定向 replay**.
    // 上游是 Election.FOLLOWER_CATCHUP_INIT, 下游是它的 FOLLOWER_CATCHUP_AWAIT
    void onCatchupPosition(
        final long leadershipTermId, final long logPosition, final int followerMemberId, final String catchupEndpoint)
    {
        logOnCatchupPosition(memberId, leadershipTermId, logPosition, followerMemberId, catchupEndpoint);
        if (leadershipTermId <= this.leadershipTermId && Cluster.Role.LEADER == role)
        {
            // sessionId 非空即"已在为它 replay", 避免重复请求开出多条流
            final ClusterMember follower = clusterMemberByIdMap.get(followerMemberId);
            if (null != follower && follower.catchupReplaySessionId() == NULL_VALUE)
            {
                final ChannelUri channel = ChannelUri.parse(ctx.followerCatchupChannel());
                channel.put(ENDPOINT_PARAM_NAME, catchupEndpoint);
                // 用 logPublisher 的 sessionId, 好让 follower 按 id 认领这条流
                channel.put(SESSION_ID_PARAM_NAME, Integer.toString(logPublisher.sessionId()));
                channel.put(LINGER_PARAM_NAME, "0");
                // eos=false: 这是临时流, 结束时**不能**发 EOS 关掉 follower 的 Image ——
                // 它随后还要无缝切到 live 日志上去
                channel.put(EOS_PARAM_NAME, "false");
                channel.put(ALIAS_PARAM_NAME, "catchup-followerId-" + follower.id());

                // 与 Archive 复制(follower 主动拉)相反, 这里是 leader 推:
                // 从它报的位置起单独放一条流过去, 终点无限(live replay)
                follower.catchupReplaySessionId(archive.startReplay(
                    logRecordingId, logPosition, Long.MAX_VALUE, channel.toString(), ctx.logStreamId()));
                follower.catchupReplayCorrelationId(archive.lastCorrelationId());
            }
        }
    }

    void onStopCatchup(final long leadershipTermId, final int followerMemberId)
    {
        logOnStopCatchup(memberId, leadershipTermId, followerMemberId);
        if (leadershipTermId == this.leadershipTermId && followerMemberId == memberId)
        {
            if (null != catchupLogDestination)
            {
                logAdapter.asyncRemoveDestination(catchupLogDestination);
                catchupLogDestination = null;
            }
        }
    }

    void onTerminationPosition(final long leadershipTermId, final long logPosition)
    {
        logOnTerminationPosition(memberId, leadershipTermId, logPosition);

        if (leadershipTermId == this.leadershipTermId && Cluster.Role.FOLLOWER == role)
        {
            terminationPosition = logPosition;
            terminationLeadershipTermId = leadershipTermId;
            timeOfLastLogUpdateNs = clusterClock.timeNanos();
        }
    }

    void onTerminationAck(final long leadershipTermId, final long logPosition, final int memberId)
    {
        logOnTerminationAck(this.memberId, leadershipTermId, logPosition, memberId);

        if (leadershipTermId == this.leadershipTermId &&
            logPosition >= terminationPosition &&
            Cluster.Role.LEADER == role)
        {
            final ClusterMember member = clusterMemberByIdMap.get(memberId);
            if (null != member)
            {
                member.hasTerminated(true);

                if (clusterTermination.canTerminate(activeMembers, clusterClock.timeNanos()))
                {
                    recordingLog.commitLogPosition(leadershipTermId, terminationPosition);
                    closeAndTerminate();
                }
            }
        }
    }

    void onBackupQuery(
        final long correlationId,
        final int responseStreamId,
        final int version,
        final long logPosition,
        final String responseChannel,
        final byte[] encodedCredentials,
        final Header header)
    {
        if (null == election)
        {
            if (state == ConsensusModule.State.ACTIVE ||
                state == ConsensusModule.State.SUSPENDED ||
                state == ConsensusModule.State.SNAPSHOT)
            {
                sessionManager.onBackupQuery(
                    correlationId,
                    responseStreamId,
                    version,
                    logPosition,
                    refineResponseChannel(responseChannel),
                    encodedCredentials,
                    header);
            }
        }
    }

    void onHeartbeatRequest(
        final long correlationId,
        final int responseStreamId,
        final String responseChannel,
        final byte[] encodedCredentials,
        final Header header)
    {
        if (null == election)
        {
            if (state == ConsensusModule.State.ACTIVE ||
                state == ConsensusModule.State.SUSPENDED ||
                state == ConsensusModule.State.SNAPSHOT)
            {
                sessionManager.onHeartbeatRequest(
                    correlationId,
                    responseStreamId,
                    refineResponseChannel(responseChannel),
                    encodedCredentials,
                    header);
            }
        }
    }

    void onClusterMembersQuery(final long correlationId, final boolean isExtendedRequest)
    {
        if (isExtendedRequest)
        {
            serviceProxy.clusterMembersExtendedResponse(
                correlationId, clusterClock.timeNanos(), leaderMember.id(), memberId, activeMembers);
        }
        else
        {
            serviceProxy.clusterMembersResponse(
                correlationId,
                leaderMember.id(),
                ClusterMember.encodeAsString(activeMembers));
        }
    }

    void onStandbySnapshot(
        final long correlationId,
        final int version,
        final List<StandbySnapshotEntry> standbySnapshotEntries,
        final int responseStreamId,
        final String responseChannel,
        final byte[] encodedCredentials,
        final Header header)
    {
        if (null == election)
        {
            if (state == ConsensusModule.State.ACTIVE ||
                state == ConsensusModule.State.SUSPENDED ||
                state == ConsensusModule.State.SNAPSHOT)
            {
                sessionManager.onStandbySnapshot(
                    correlationId,
                    version,
                    standbySnapshotEntries,
                    responseStreamId,
                    refineResponseChannel(responseChannel),
                    encodedCredentials,
                    header);
            }
        }
    }

    void state(final ConsensusModule.State newState, final String reason)
    {
        if (newState != state)
        {
            logStateChange(memberId, state, newState, reason);
            state = newState;
            if (!moduleState.isClosed())
            {
                moduleState.set(newState.code());
            }
        }
    }

    @Override
    public ConsensusModule.State state()
    {
        return state;
    }

    private void logStateChange(
        final int memberId,
        final ConsensusModule.State oldState,
        final ConsensusModule.State newState,
        final String reason)
    {
        // System.out.println("CM State memberId=" + memberId + " " + oldState + " -> " + newState +
        // " reason=" + reason);
    }

    void role(final Cluster.Role newRole)
    {
        if (newRole != role)
        {
            logRoleChange(memberId, role, newRole);
            role = newRole;
            if (!clusterRoleCounter.isClosed())
            {
                clusterRoleCounter.set(newRole.code());
            }
        }
    }

    private void logRoleChange(final int memberId, final Cluster.Role oldRole, final Cluster.Role newRole)
    {
        //System.out.println("CM Role memberId=" + memberId + " " + oldRole + " -> " + newRole);
    }

    Cluster.Role role()
    {
        return role;
    }

    long prepareForNewLeadership(final long logPosition, final long nowNs)
    {
        role(Cluster.Role.FOLLOWER);

        if (state != ConsensusModule.State.QUITTING)
        {
            CloseHelper.close(ctx.countedErrorHandler(), ingressAdapter);
        }

        if (null != catchupLogDestination)
        {
            logAdapter.asyncRemoveDestination(catchupLogDestination);
            catchupLogDestination = null;
        }

        if (null != liveLogDestination)
        {
            logAdapter.asyncRemoveDestination(liveLogDestination);
            liveLogDestination = null;
        }

        lastQuorumBacktrackCommitPosition = NULL_POSITION;

        final long logSubscriptionRegistrationId = logAdapter.disconnect(ctx.countedErrorHandler());
        logPublisher.disconnect(ctx.countedErrorHandler());
        ClusterControl.ToggleState.deactivate(controlToggle);
        final ReadableCounter recPos = appendPosition;
        tryStopLogRecording();

        if (RecordingPos.NULL_RECORDING_ID != logRecordingId)
        {
            lastAppendPosition = getLastAppendedPosition();
            timeOfLastAppendPositionUpdateNs = nowNs;
            recoveryPlan = recordingLog.createRecoveryPlan(archive, serviceCount, logRecordingId);

            sessionManager.clearSessionsAfter(logPosition, leadershipTermId);

            // Preserve valid client publications while the HPM node is inactive. Sessions removed by rollback are
            // still cleared above, and restored sessions without a publication are reconnected for new term.
            if (state != ConsensusModule.State.QUITTING)
            {
                sessionManager.disconnectSessions();
            }

            commitPosition.setRelease(logPosition);
            restoreUncommittedEntries(logPosition);

            final CountersReader counters = ctx.aeron().countersReader();
            if (null != recPos)
            {
                idleStrategy.reset();
                while (CountersReader.RECORD_ALLOCATED == counters.getCounterState(recPos.counterId()) &&
                    recPos.registrationId() == counters.getCounterRegistrationId(recPos.counterId()))
                {
                    idle();
                }
            }
            else
            {
                idleStrategy.reset();
                final long archiveId = archive.archiveId();
                while (CountersReader.NULL_COUNTER_ID !=
                    RecordingPos.findCounterIdByRecording(counters, logRecordingId, archiveId))
                {
                    idle();
                }
            }
        }

        if (NULL_VALUE != logSubscriptionRegistrationId)
        {
            awaitLocalSocketsClosed(logSubscriptionRegistrationId);
        }
        if (null != consensusModuleExtension)
        {
            consensusModuleExtension.onPrepareForNewLeadership();

            CloseHelper.quietClose(extensionLeaderSubscription);
            extensionLeaderSubscription = null;
        }

        return lastAppendPosition;
    }

    void onServiceCloseSession(final long clusterSessionId)
    {
        sessionManager.onServiceCloseSession(
            clusterSessionId,
            Cluster.Role.LEADER == role && ConsensusModule.State.ACTIVE == state,
            leadershipTermId);
    }

    void onServiceMessage(final long clusterSessionId, final DirectBuffer buffer, final int offset, final int length)
    {
        final int serviceId = PendingServiceMessageTracker.serviceIdFromServiceMessage(clusterSessionId);
        pendingServiceMessageTrackers[serviceId].enqueueMessage((MutableDirectBuffer)buffer, offset, length);
    }

    void onScheduleTimer(final long correlationId, final long deadline)
    {
        if (expiredTimerCountByCorrelationIdMap.get(correlationId) == 0)
        {
            timerService.scheduleTimerForCorrelationId(correlationId, deadline);
        }
        else
        {
            expiredTimerCountByCorrelationIdMap.decrementAndGet(correlationId);
        }
    }

    void onCancelTimer(final long correlationId)
    {
        timerService.cancelTimerByCorrelationId(correlationId);
    }

    // 收各服务对某个日志位置的确认(ack)
    void onServiceAck(
        final long logPosition, final long timestamp, final long ackId, final long relevantId, final int serviceId)
    {
        logOnServiceAck(memberId, logPosition, timestamp, clusterTimeUnit, ackId, relevantId, serviceId);
        captureServiceAck(logPosition, ackId, relevantId, serviceId);

        // 快照/关停/停驻都要求**所有服务**在同一位置确认后才能继续, 这就是"全体到齐"的判据.
        // 每服务一个队列, ackId 递增区分轮次, 迟到的旧 ack 不会误判
        if (ServiceAck.hasReached(logPosition, serviceAckId, serviceAckQueues))
        {
            switch (state)
            {
                case SNAPSHOT:
                    ++serviceAckId;
                    final ServiceAck[] serviceAcks = pollServiceAcks(logPosition, serviceId, serviceAckQueues);
                    snapshotOnServiceAck(logPosition, timestamp, serviceAcks);
                    break;

                case QUITTING:
                    if (isNodeDeactivating)
                    {
                        if (!quitServiceAcked && !isReactivating)
                        {
                            ServiceAck.removeHead(serviceAckQueues);
                            ++serviceAckId;
                            completeNodeDeactivation();
                        }
                    }
                    else
                    {
                        closeAndTerminate();
                    }
                    break;

                case TERMINATING:
                    terminateOnServiceAck(logPosition);
                    break;

                default:
                    break;
            }
        }
    }

    void onReplaySessionMessage(final long clusterSessionId, final long timestamp)
    {
        final ClusterSession session = sessionManager.findBySessionId(clusterSessionId);
        if (null != session)
        {
            session.timeOfLastActivityNs(clusterTimeUnit.toNanos(timestamp));
        }
        else if (clusterSessionId < 0)
        {
            final int serviceId = PendingServiceMessageTracker.serviceIdFromLogMessage(clusterSessionId);
            pendingServiceMessageTrackers[serviceId].sweepFollowerMessages(clusterSessionId);
        }
    }

    public ControlledFragmentHandler.Action onReplayExtensionMessage(
        final int actingBlockLength,
        final int templateId,
        final int schemaId,
        final int actingVersion,
        final DirectBuffer buffer,
        final int offset,
        final int length,
        final Header header)
    {
        if (null != consensusModuleExtension)
        {
            final int remainingMessageOffset = offset + MessageHeaderDecoder.ENCODED_LENGTH;
            final int remainingMessageLength = length - MessageHeaderDecoder.ENCODED_LENGTH;

            return consensusModuleExtension.onLogExtensionMessage(
                actingBlockLength,
                templateId,
                schemaId,
                actingVersion,
                buffer,
                remainingMessageOffset,
                remainingMessageLength,
                header);
        }

        throw new ClusterException("expected schemaId=" + MessageHeaderDecoder.SCHEMA_ID + ", actual=" + schemaId);
    }

    void onReplayTimerEvent(final long correlationId)
    {
        if (!timerService.cancelTimerByCorrelationId(correlationId))
        {
            expiredTimerCountByCorrelationIdMap.getAndIncrement(correlationId);
        }
    }

    void onReplaySessionOpen(
        final long logPosition,
        final long correlationId,
        final long clusterSessionId,
        final long timestamp,
        final int responseStreamId,
        final String responseChannel)
    {
        sessionManager.onReplaySessionOpen(
            logPosition, correlationId, clusterSessionId, timestamp, responseStreamId, responseChannel);
    }

    void onReplaySessionClose(final long clusterSessionId, final CloseReason closeReason)
    {
        sessionManager.onReplaySessionClose(clusterSessionId, closeReason);
    }

    void onReplayClusterAction(
        final long leadershipTermId,
        final long logPosition,
        final long timestamp,
        final ClusterAction action,
        final int flags)
    {
        if (leadershipTermId == this.leadershipTermId)
        {
            if (ClusterAction.SUSPEND == action)
            {
                state(ConsensusModule.State.SUSPENDED, "ReplayClusterAction.SUSPENDED");
            }
            else if (ClusterAction.RESUME == action)
            {
                state(ConsensusModule.State.ACTIVE, "ReplayClusterAction.ACTIVE");
            }
            else if (ClusterAction.SNAPSHOT == action && CLUSTER_ACTION_FLAGS_DEFAULT == flags)
            {
                state(ConsensusModule.State.SNAPSHOT, "ReplayClusterAction.SNAPSHOT");
                totalSnapshotDurationTracker.onSnapshotBegin(clusterClock.timeNanos());
                if (0 == serviceCount)
                {
                    snapshotOnServiceAck(logPosition, timestamp, ServiceAck.EMPTY_SERVICE_ACKS);
                }
            }
        }
    }

    void onReplayNewLeadershipTermEvent(
        final long leadershipTermId,
        final long logPosition,
        final long timestamp,
        final long termBaseLogPosition,
        final TimeUnit timeUnit,
        final int appVersion)
    {
        logOnReplayNewLeadershipTermEvent(
            memberId,
            null != election,
            leadershipTermId,
            logPosition,
            timestamp,
            termBaseLogPosition,
            timeUnit,
            appVersion);

        if (timeUnit != clusterTimeUnit)
        {
            final String error = "incompatible timestamp units: " + clusterTimeUnit + " log=" + timeUnit;
            ctx.countedErrorHandler().onError(new ClusterException(error, AeronException.Category.FATAL));
            unexpectedTermination(error);
        }

        if (!ctx.appVersionValidator().isVersionCompatible(ctx.appVersion(), appVersion))
        {
            final String error = "incompatible version: " + SemanticVersion.toString(ctx.appVersion()) +
                " log=" + SemanticVersion.toString(appVersion);
            ctx.countedErrorHandler().onError(new ClusterException(error, AeronException.Category.FATAL));
            unexpectedTermination(error);
        }

        leadershipTermId(leadershipTermId);

        if (null != election)
        {
            election.onReplayNewLeadershipTermEvent(leadershipTermId, logPosition, timestamp, termBaseLogPosition);
        }
        if (null != consensusModuleExtension)
        {
            consensusModuleExtension.onNewLeadershipTerm(
                new ConsensusControlState(null, null, logRecordingId, leadershipTermId));
        }
    }

    // 新 leader 建立日志 Publication —— 集群写路径的源头. 由 Election 转入
    // LEADER_LOG_REPLICATION 时调用, 返回的 sessionId 即 follower 认领日志流的凭据
    int addLogPublication(final long appendPosition)
    {
        final long logPublicationTag = aeron.nextCorrelationId();
        logPublicationChannelTag = aeron.nextCorrelationId();
        final ChannelUri channelUri = ChannelUri.parse(ctx.logChannel());

        channelUri.put(ALIAS_PARAM_NAME, "log");
        channelUri.put(TAGS_PARAM_NAME, logPublicationChannelTag + "," + logPublicationTag);

        if (channelUri.isUdp())
        {
            if (ctx.isLogMdc())
            {
                // MDC 手动模式: 日志一发多收, leader 只 offer 一次由驱动分发给所有 follower,
                // 复杂度 O(1) 而非 O(N); destination 逐个显式增删, 便于成员变更
                channelUri.put(MDC_CONTROL_MODE_PARAM_NAME, MDC_CONTROL_MODE_MANUAL);
                ClusterMember.setControlEndpoint(channelUri, ctx.enableControlOnLogControl(), thisMember.logEndpoint());
            }

            // 单节点集群必须开: 否则没有 follower 订阅时 Publication 会被判定未连接而拒写
            channelUri.put(SPIES_SIMULATE_CONNECTION_PARAM_NAME, Boolean.toString(activeMembers.length == 1));
        }

        final RecordingLog.Log clusterLog = recoveryPlan.log();
        if (null != clusterLog)
        {
            // 用历史日志的 initialTermId/termLength/mtu 把新 Publication 的起点**精确接续**
            // 到 appendPosition, 使跨任期的日志位置连续无缝
            channelUri.initialPosition(appendPosition, clusterLog.initialTermId(), clusterLog.termBufferLength());
            channelUri.put(MTU_LENGTH_PARAM_NAME, Integer.toString(clusterLog.mtuLength()));
        }
        else
        {
            ensureConsistentInitialTermId(channelUri);
        }

        final String channel = channelUri.toString();
        final ExclusivePublication publication = aeron.addExclusivePublication(channel, ctx.logStreamId());
        logPublisher.publication(publication);

        if (ctx.isLogMdc())
        {
            for (final ClusterMember member : activeMembers)
            {
                if (member.id() != memberId)
                {
                    logPublisher.addDestination(member.logEndpoint());
                }
            }
        }

        return publication.sessionId();
    }

    void joinLogAsLeader(
        final long leadershipTermId, final long logPosition, final int logSessionId, final boolean isStartup)
    {
        final boolean isIpc = ctx.logChannel().startsWith(IPC_CHANNEL);
        final String channel = (isIpc ? IPC_CHANNEL : UDP_CHANNEL) +
            "?tags=" + logPublicationChannelTag + "|session-id=" + logSessionId + "|alias=log";

        leadershipTermId(leadershipTermId);
        startLogRecording(channel, ctx.logStreamId(), SourceLocation.LOCAL);

        idleStrategy.reset();
        while (!tryCreateAppendPosition(logSessionId))
        {
            idle();
        }

        localLogChannel = isIpc ? channel : SPY_PREFIX + channel;
        awaitServicesReady(
            localLogChannel,
            ctx.logStreamId(),
            logSessionId,
            logPosition,
            Long.MAX_VALUE,
            isStartup,
            Cluster.Role.LEADER);

        connectLeaderLogSubscriptionForExtension(logPosition);
    }

    private void connectLeaderLogSubscriptionForExtension(final long logPosition)
    {
        if (null != consensusModuleExtension)
        {
            final Subscription subscription = aeron.addSubscription(localLogChannel, ctx.logStreamId());

            idleStrategy.reset();
            while (0 == subscription.imageCount())
            {
                idle();
            }

            final long joinPosition = subscription.imageAtIndex(0).joinPosition();
            if (joinPosition != logPosition)
            {
                throw new ClusterException(
                    "Extension subscription " +
                        "joinPosition (" + joinPosition + ") does not match logPosition (" + logPosition + ")");
            }

            this.extensionLeaderSubscription = subscription;
        }
    }

    void liveLogDestination(final String liveLogDestination)
    {
        this.liveLogDestination = liveLogDestination;
    }

    String liveLogDestination()
    {
        return liveLogDestination;
    }

    void catchupLogDestination(final String catchupLogDestination)
    {
        this.catchupLogDestination = catchupLogDestination;
    }

    String catchupLogDestination()
    {
        return catchupLogDestination;
    }

    long notifiedCommitPosition()
    {
        return notifiedCommitPosition;
    }

    long timeOfLastLogUpdateNs()
    {
        return timeOfLastLogUpdateNs;
    }

    boolean tryJoinLogAsFollower(final Image image, final boolean isLeaderStartup, final long nowNs)
    {
        final Subscription logSubscription = image.subscription();

        if (NULL_VALUE == logSubscriptionId)
        {
            startLogRecording(logSubscription.channel(), logSubscription.streamId(), SourceLocation.REMOTE);
        }

        if (tryCreateAppendPosition(image.sessionId()))
        {
            logAdapter.image(image);
            lastAppendPosition = image.joinPosition();
            timeOfLastAppendPositionUpdateNs = nowNs;

            awaitServicesReady(
                logSubscription.channel(),
                logSubscription.streamId(),
                image.sessionId(),
                image.joinPosition(),
                Long.MAX_VALUE,
                isLeaderStartup,
                Cluster.Role.FOLLOWER);

            return true;
        }

        return false;
    }

    void awaitServicesReady(
        final String logChannel,
        final int streamId,
        final int logSessionId,
        final long logPosition,
        final long maxLogPosition,
        final boolean isStartup,
        final Cluster.Role role)
    {
        if (serviceCount > 0)
        {
            serviceProxy.joinLog(
                logPosition,
                maxLogPosition,
                memberId,
                logSessionId,
                streamId,
                isStartup,
                role,
                logChannel,
                false);

            expectedAckPosition = logPosition;

            idleStrategy.reset();
            while (!ServiceAck.hasReached(logPosition, serviceAckId, serviceAckQueues))
            {
                idle(consensusModuleAdapter.poll());
                if (ConsensusModule.State.CLOSED == state)
                {
                    unexpectedTermination("State.CLOSED == state");
                }
            }

            ServiceAck.removeHead(serviceAckQueues);
            ++serviceAckId;
        }
    }

    LogReplay newLogReplay(final long logPosition, final long appendPosition)
    {
        return new LogReplay(archive, logRecordingId, logPosition, appendPosition, logAdapter, ctx);
    }

    int replayLogPoll(final LogAdapter logAdapter, final long stopPosition)
    {
        int workCount = 0;

        if (isReactivating || ConsensusModule.State.ACTIVE == state || ConsensusModule.State.SUSPENDED == state)
        {
            logAdapter.poll(stopPosition);
            final long position = logAdapter.position();

            if (commitPosition.proposeMaxRelease(position))
            {
                workCount++;
            }
            else if (logAdapter.isImageClosed() && position < stopPosition)
            {
                throw new ClusterEvent("unexpected image close when replaying log: position=" + position);
            }
        }

        workCount += consensusModuleAdapter.poll();

        return workCount;
    }

    long logRecordingId()
    {
        return logRecordingId;
    }

    void logRecordingId(final long recordingId)
    {
        if (NULL_VALUE != recordingId)
        {
            logRecordingId = recordingId;
        }
    }

    void truncateLogEntry(final long leadershipTermId, final long logPosition)
    {
        archive.truncateRecording(logRecordingId, logPosition);
        if (NULL_VALUE != leadershipTermId)
        {
            recordingLog.commitLogPosition(leadershipTermId, logPosition);
        }
        logAdapter.disconnect(ctx.countedErrorHandler(), logPosition);
        logRecordingStopPosition = logPosition;
    }

    boolean appendNewLeadershipTermEvent(final long nowNs)
    {
        return logPublisher.appendNewLeadershipTermEvent(
            leadershipTermId,
            clusterTimeUnit.convert(nowNs, NANOSECONDS),
            election.logPosition(),
            memberId,
            logPublisher.sessionId(),
            clusterTimeUnit,
            ctx.appVersion());
    }

    // 选举收尾, 由 Election 在 LEADER_READY / FOLLOWER_READY 成功时回调.
    // 此后 election 字段被置空, doWork 才恢复跑 consensusWork
    void electionComplete(final long nowNs)
    {
        leadershipTermId(election.leadershipTermId());

        if (Cluster.Role.LEADER == role)
        {
            // 心跳基准往前拨一个间隔, 使其立刻发出第一次心跳, 不让 follower 白等
            timeOfLastLogUpdateNs = nowNs - leaderHeartbeatIntervalNs;
            timerService.currentTime(clusterTimeUnit.convert(nowNs, NANOSECONDS));
            ClusterControl.ToggleState.activate(controlToggle);
            sessionManager.prepareSessionsForNewTerm(election.isLeaderStartup(), !isReactivating);
        }
        else
        {
            timeOfLastLogUpdateNs = nowNs;
            timeOfLastAppendPositionUpdateNs = nowNs;
            timeOfLastAppendPositionSendNs = nowNs;
            localLogChannel = null;
        }
        NodeControl.ToggleState.activate(nodeControlToggle);

        recoveryPlan = recordingLog.createRecoveryPlan(archive, serviceCount, logRecordingId);

        // commit 位置对齐到选举结果 —— 选举期间它可能被截断或推进过
        final long logPosition = election.logPosition();
        notifiedCommitPosition = max(notifiedCommitPosition, logPosition);
        commitPosition.setRelease(logPosition);
        updateMemberDetails(election.leader());

        connectIngress();
        if (null != consensusModuleExtension)
        {
            consensusModuleExtension.onElectionComplete(new ConsensusControlState(
                logPublisher.publication(),
                extensionLeaderSubscription,
                logRecordingId,
                leadershipTermId
            ));
        }

        if (isReactivating)
        {
            state(ConsensusModule.State.ACTIVE, "NodeControl.REACTIVE");
            if (null != consensusModuleExtension)
            {
                consensusModuleExtension.active();
            }
            isNodeDeactivating = false;
            isReactivating = false;
        }

        election = null;
    }

    // 【追赶流程 · leader 侧终点】follower 追平后拆掉为它开的 replay
    void trackCatchupCompletion(
        final ClusterMember follower, final long leadershipTermId, final short appendPositionFlags)
    {
        if (NULL_VALUE != follower.catchupReplaySessionId() || isCatchupAppendPosition(appendPositionFlags))
        {
            // 追平判据: 它上报的位置追上了 leader 自己写到的位置
            if (follower.logPosition() >= logPublisher.position())
            {
                // 拆除第一步: 关掉 Archive 侧的 replay 会话
                if (NULL_VALUE != follower.catchupReplayCorrelationId())
                {
                    if (archive.archiveProxy().stopReplay(
                        follower.catchupReplaySessionId(), aeron.nextCorrelationId(), archive.controlSessionId()))
                    {
                        // 成功才清 id, 失败下轮重试, 因此不会漏拆
                        follower.catchupReplayCorrelationId(NULL_VALUE);
                    }
                }

                // 第二步: 通知 follower 摘掉 catchup destination(它走 onStopCatchup)
                if (consensusPublisher.stopCatchup(follower.publication(), leadershipTermId, follower.id()))
                {
                    follower.catchupReplaySessionId(NULL_VALUE);
                }
            }
        }
    }

    void catchupInitiated(final long nowNs)
    {
        timeOfLastAppendPositionUpdateNs = nowNs;
        timeOfLastAppendPositionSendNs = nowNs;
    }

    // 【追赶流程 · follower 侧主循环】由 Election.FOLLOWER_CATCHUP 每轮调用, 消费 leader 放来的 replay 流
    int catchupPoll(final long limitPosition, final long nowNs)
    {
        int workCount = 0;

        if (isReactivating || ConsensusModule.State.ACTIVE == state || ConsensusModule.State.SUSPENDED == state)
        {
            // 防卡死: 计数器消失说明本地录制意外停止, 再等下去只会静默停滞
            if (null == appendPosition)
            {
                throw new ClusterEvent(
                    "unexpected recording stop during catchup: position=" + logAdapter.position());
            }

            // 两道闸: 不能超过自己已持久化的部分, 也不能超过 leader 告知的可用位置
            final long currentAppendPosition = appendPosition.get();
            final int fragments = logAdapter.poll(min(currentAppendPosition, limitPosition));
            workCount += fragments;
            // 同上: replay 流断了, 抛出去重开选举好过静默停滞
            if (0 == fragments && logAdapter.isImageClosed())
            {
                throw new ClusterEvent(
                    "unexpected image close during catchup: position=" + logAdapter.position());
            }

            // 带 CATCHUP 标志上报, leader 据此走 trackCatchupCompletion 判是否该收尾
            workCount += updateFollowerPosition(
                election.leader().publication(),
                nowNs,
                leadershipTermId,
                currentAppendPosition,
                APPEND_POSITION_FLAG_CATCHUP);
            commitPosition.proposeMaxRelease(logAdapter.position());
        }

        // 追赶必须持续有进展, 长时间原地不动即判失败
        if (nowNs > (timeOfLastAppendPositionUpdateNs + leaderHeartbeatTimeoutNs) &&
            (isReactivating || ConsensusModule.State.ACTIVE == state))
        {
            throw new ClusterEvent(
                "no catchup progress:" +
                    " commitPosition=" + commitPosition.getPlain() +
                    " limitPosition=" + limitPosition +
                    " lastAppendPosition=" + lastAppendPosition +
                    " appendPosition=" + (null != appendPosition ? appendPosition.getPlain() : NULL_POSITION) +
                    " logPosition=" + election.logPosition());
        }

        workCount += consensusModuleAdapter.poll();

        return workCount;
    }

    boolean isCatchupNearLive(final long position)
    {
        final Image image = logAdapter.image();
        if (null != image)
        {
            final long localPosition = image.position();
            final long window = min(image.termBufferLength() >> 2, LIVE_ADD_MAX_WINDOW);

            return localPosition >= (position - window);
        }

        return false;
    }

    void stopAllCatchups()
    {
        for (final ClusterMember member : activeMembers)
        {
            if (member.catchupReplaySessionId() != NULL_VALUE)
            {
                if (member.catchupReplayCorrelationId() != NULL_VALUE)
                {
                    try
                    {
                        archive.stopReplay(member.catchupReplaySessionId());
                    }
                    catch (final Exception ex)
                    {
                        ctx.countedErrorHandler().onError(new ClusterEvent("replay already stopped for catchup"));
                    }
                }

                member.catchupReplaySessionId(NULL_VALUE);
                member.catchupReplayCorrelationId(NULL_VALUE);
            }
        }
    }

    int pollArchiveEvents()
    {
        int workCount = 0;

        if (null != archive)
        {
            final RecordingSignalPoller poller = this.recordingSignalPoller;
            workCount += poller.poll();

            if (poller.isPollComplete())
            {
                final int templateId = poller.templateId();

                if (ControlResponseDecoder.TEMPLATE_ID == templateId && poller.code() == ControlResponseCode.ERROR)
                {
                    for (final ClusterMember member : activeMembers)
                    {
                        if (member.catchupReplayCorrelationId() == poller.correlationId())
                        {
                            member.catchupReplaySessionId(NULL_VALUE);
                            member.catchupReplayCorrelationId(NULL_VALUE);

                            final String message = "catchup replay failed - " + poller.errorMessage();
                            ctx.countedErrorHandler().onError(new ClusterEvent(message));
                            return workCount;
                        }
                    }

                    if (UNKNOWN_REPLAY == poller.relevantId())
                    {
                        final String message = "replay no longer relevant - " + poller.errorMessage();
                        ctx.countedErrorHandler().onError(new ClusterEvent(message));
                        return workCount;
                    }

                    final ArchiveException ex = new ArchiveException(
                        poller.errorMessage(), (int)poller.relevantId(), poller.correlationId());

                    if (ex.errorCode() == ArchiveException.STORAGE_SPACE)
                    {
                        ctx.countedErrorHandler().onError(ex);
                        unexpectedTermination(poller.errorMessage());
                    }

                    if (null != election)
                    {
                        election.handleError(clusterClock.timeNanos(), ex);
                    }
                }
                else if (RecordingSignalEventDecoder.TEMPLATE_ID == templateId)
                {
                    final long recordingId = poller.recordingId();
                    final long position = poller.recordingPosition();
                    final RecordingSignal signal = poller.recordingSignal();

                    if (RecordingSignal.STOP == signal && recordingId == logRecordingId)
                    {
                        logRecordingStopPosition = position;

                        if (null == election && ConsensusModule.State.ACTIVE == state)
                        {
                            final boolean isEos = logAdapter.isLogEndOfStreamAt(position);
                            enterElection(isEos, "log recording stopped: eos=" + isEos);
                            return workCount;
                        }
                    }

                    if (null != election)
                    {
                        election.onRecordingSignal(poller.correlationId(), recordingId, position, signal);
                    }
                }
            }
            else if (0 == workCount && !poller.subscription().isConnected())
            {
                final String error = "local archive is not connected";
                ctx.countedErrorHandler().onError(new ClusterEvent(error, AeronException.Category.ERROR));
                unexpectedTermination(error);
            }
        }

        return workCount;
    }

    void leadershipTermId(final long leadershipTermId)
    {
        this.leadershipTermId = leadershipTermId;
        ctx.leadershipTermIdCounter().setRelease(leadershipTermId);
        for (final PendingServiceMessageTracker tracker : pendingServiceMessageTrackers)
        {
            tracker.leadershipTermId(leadershipTermId);
        }
    }

    private static void logOnNewLeadershipTerm(
        final int memberId,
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
        final int leaderId,
        final int logSessionId,
        final int appVersion,
        final boolean isStartup)
    {
    }

    private static void logOnCommitPosition(
        final int memberId,
        final long leadershipTermId,
        final long logPosition,
        final int leaderMemberId)
    {
    }

    static void logAppendSessionOpen(
        final int memberId,
        final long id,
        final long leadershipTermId,
        final long logPosition,
        final long timestamp,
        final TimeUnit timeUnit)
    {
    }

    static void logAppendSessionClose(
        final int memberId,
        final long id,
        final CloseReason closeReason,
        final long leadershipTermId,
        final long timestamp,
        final TimeUnit timeUnit)
    {
    }

    private static void logOnReplayNewLeadershipTermEvent(
        final int memberId,
        final boolean isInElection,
        final long leadershipTermId,
        final long logPosition,
        final long timestamp,
        final long termBaseLogPosition,
        final TimeUnit timeUnit,
        final int appVersion)
    {
    }

    private static void logOnRequestVote(
        final int memberId,
        final long logLeadershipTermId,
        final long logPosition,
        final long candidateTermId,
        final int candidateId,
        final int protocolVersion)
    {
    }

    private static void logOnVote(
        final int memberId,
        final long logLeadershipTermId,
        final long logPosition,
        final long candidateTermId,
        final int candidateId,
        final int voterId,
        final boolean vote)
    {
    }

    private static void logOnAppendPosition(
        final int memberId,
        final long leadershipTermId,
        final long logPosition,
        final int followerMemberId,
        final short flags)
    {
    }

    private static void logOnCanvassPosition(
        final int memberId,
        final long logLeadershipTermId,
        final long logPosition,
        final long leadershipTermId,
        final int followerMemberId,
        final int protocolVersion)
    {
    }

    static void logStandbySnapshotNotification(
        final int memberId,
        final long recordingId,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long timestamp,
        final TimeUnit timeUnit,
        final int serviceId,
        final String archiveEndpoint)
    {
    }

    private static void logOnStopCatchup(final int memberId, final long leadershipTermId, final int followerMemberId)
    {
    }

    private static void logOnCatchupPosition(
        final int memberId,
        final long leadershipTermId,
        final long logPosition,
        final int followerMemberId,
        final String catchupEndpoint)
    {
    }

    private static void logOnTerminationPosition(
        final int memberId,
        final long logLeadershipTermId,
        final long logPosition)
    {
    }

    private static void logOnTerminationAck(
        final int memberId,
        final long logLeadershipTermId,
        final long logPosition,
        final int senderMemberId)
    {
    }

    private static void logOnServiceAck(
        final int memberId,
        final long logPosition,
        final long timestamp,
        final TimeUnit timeUnit,
        final long ackId,
        final long relevantId,
        final int serviceId)
    {
    }

    private static void logNewElection(
        final int memberId,
        final long logLeadershipTermId,
        final long logPosition,
        final long appendedPosition,
        final String reason)
    {
    }

    static void logReplicationEnded(
        final int memberId,
        final String purpose,
        final String controlUri,
        final long srcRecordingId,
        final long dstRecordingId,
        final long position,
        final boolean hasSynced)
    {
    }

    private void startLogRecording(final String channel, final int streamId, final SourceLocation sourceLocation)
    {
        try
        {
            final long logRecordingId = recordingLog.findLastTermRecordingId();

            logSubscriptionId = RecordingPos.NULL_RECORDING_ID == logRecordingId ?
                archive.startRecording(channel, streamId, sourceLocation, true) :
                archive.extendRecording(logRecordingId, channel, streamId, sourceLocation, true);
        }
        catch (final ArchiveException ex)
        {
            if (ex.errorCode() == ArchiveException.STORAGE_SPACE)
            {
                ctx.countedErrorHandler().onError(ex);
                unexpectedTermination(ex.getMessage());
            }

            throw ex;
        }
    }

    private void updateMemberDetails(final ClusterMember newLeader)
    {
        leaderMember = newLeader;

        for (final ClusterMember clusterMember : activeMembers)
        {
            clusterMember.isLeader(clusterMember.id() == leaderMember.id());
        }

        ingressEndpoints = ClusterMember.ingressEndpoints(activeMembers);
    }

    @SuppressWarnings("methodlength")
    // 慢路径(约 10ms 一次): 放不必每轮做、但必须周期性做的事.
    // 心跳超时这类 10ms 级的粗粒度决策都在这里, 不占用快路径
    private int slowTickWork(final long nowNs)
    {
        int workCount = aeronClientInvoker.invoke();
        if (aeron.isClosed())
        {
            throw new AgentTerminationException("unexpected Aeron close");
        }
        else if (ConsensusModule.State.CLOSED == state)
        {
            unexpectedTermination("State.CLOSED == state");
        }

        // 刷新 mark file 时间戳: 外部监控据此判断本节点是否还活着
        if (nowNs >= markFileUpdateDeadlineNs)
        {
            markFileUpdateDeadlineNs = nowNs + MARK_FILE_UPDATE_INTERVAL_NS;
            markFile.updateActivityTimestamp(clusterClock.timeMillis());
        }

        workCount += pollArchiveEvents();

        workCount += sessionManager.sendRedirects(leadershipTermId, leaderMember.id(), nowNs);
        workCount += sessionManager.sendRejections(leadershipTermId, leaderMember.id(), nowNs);

        if (null == election)
        {
            if (Cluster.Role.LEADER == role)
            {
                workCount += checkClusterControlToggle(nowNs);

                if (ConsensusModule.State.ACTIVE == state)
                {
                    workCount += sessionManager.processAllPendingSessions(nowNs, leaderMember.id(), leadershipTermId);

                    workCount += sessionManager.checkSessions(
                        nowNs, leadershipTermId, leaderMember.id(), ingressEndpoints);

                    // leader 自检: 失去多数派心跳说明自己可能已被隔离在少数派分区,
                    // 必须主动下台重选, 否则会出现两个 leader 同时对外服务(脑裂)
                    if (activeMembers.length > 1 &&
                        !ClusterMember.hasActiveQuorum(activeMembers, nowNs, leaderHeartbeatTimeoutNs))
                    {
                        enterElection(false, "inactive follower quorum");
                        workCount += 1;
                    }
                }
                else if (ConsensusModule.State.TERMINATING == state)
                {
                    if (clusterTermination.canTerminate(activeMembers, nowNs))
                    {
                        recordingLog.commitLogPosition(leadershipTermId, terminationPosition);
                        closeAndTerminate();
                    }
                }
            }
            else
            {
                if (Cluster.Role.FOLLOWER == role && ConsensusModule.State.ACTIVE == state)
                {
                    workCount += sessionManager.processPendingBackupSessions(
                        nowNs, leaderMember.id(), leadershipTermId);
                }

                if (ConsensusModule.State.ACTIVE == state || ConsensusModule.State.SUSPENDED == state)
                {
                    if (nowNs >= (timeOfLastLogUpdateNs + leaderHeartbeatTimeoutNs) &&
                        NULL_POSITION == terminationPosition)
                    {
                        enterElection(false, "leader heartbeat timeout");
                        workCount += 1;
                    }
                }
            }

            if (ConsensusModule.State.ACTIVE == state)
            {
                workCount += checkNodeControlToggle();

                // with no services the INACTIVE toggle completes deactivation inline, closing the log
                // publisher and consensus publications; stop the slow tick here so nothing else runs
                // against a torn-down node after extension.inactive() has been called.
                if (isNodeDeactivating && ConsensusModule.State.QUITTING == state && quitServiceAcked)
                {
                    return workCount;
                }
            }
        }

        workCount += sessionManager.processPendingStandbySnapshotNotifications(commitPosition.getPlain(), nowNs);

        if (null != consensusModuleExtension)
        {
            workCount += consensusModuleExtension.slowTickWork(nowNs);
        }

        if (null != recordingLogValidator)
        {
            workCount += recordingLogValidator.poll();

            if (recordingLogValidator.isComplete())
            {
                recordingLogValidator = null;
            }
        }

        return workCount;
    }

    // 快路径, 每轮都跑, 按角色分两套
    private int consensusWork(final long timestamp, final long nowNs)
    {
        int workCount = 0;

        if (Cluster.Role.LEADER == role)
        {
            if (ConsensusModule.State.ACTIVE == state)
            {
                workCount += timerService.poll(timestamp);
                for (final PendingServiceMessageTracker tracker : pendingServiceMessageTrackers)
                {
                    workCount += tracker.poll();
                }
                workCount += ingressAdapter.poll();
            }

            // 算出多数派位置并广播 commitPosition
            workCount += updateLeaderPosition(nowNs);
        }
        else
        {
            if (ConsensusModule.State.ACTIVE == state || ConsensusModule.State.SUSPENDED == state)
            {
                // 已收到关停位置且日志追到该位置: 转入停机流程
                if (NULL_POSITION != terminationPosition && logAdapter.position() >= terminationPosition)
                {
                    state(ConsensusModule.State.TERMINATING, "terminationPosition=" + terminationPosition);
                    if (serviceCount > 0)
                    {
                        serviceProxy.terminationPosition(terminationPosition, ctx.countedErrorHandler());
                    }
                    else
                    {
                        doTermination(logAdapter.position());
                    }
                }
                else
                {
                    // follower 的核心一行: 消费上限取"leader 说已提交"与"本地已落盘"的**较小者** ——
                    // 前者保证不执行未提交日志, 后者保证不执行尚未持久化的(否则崩溃后无法重放)
                    final long limit = null != appendPosition ? appendPosition.get() : logRecordingStopPosition;
                    final int count = logAdapter.poll(min(notifiedCommitPosition, limit));
                    // 无数据且 Image 已关: 与 leader 断联, 立即发起选举
                    if (0 == count && logAdapter.isImageClosed())
                    {
                        final boolean isEos = logAdapter.isLogEndOfStream();
                        enterElection(isEos, "log disconnected from leader: eos=" + isEos);
                        return 1;
                    }

                    commitPosition.proposeMaxRelease(logAdapter.position());
                    workCount += ingressAdapter.poll();
                    workCount += count;
                }
            }

            workCount += updateFollowerPosition(nowNs);
        }

        workCount += consensusModuleAdapter.poll();
        workCount += pollStandbySnapshotReplication(nowNs);
        if (null != consensusModuleExtension)
        {
            workCount += consensusModuleExtension.consensusWork(nowNs);
        }

        return workCount;
    }

    @SuppressWarnings("MethodLength")
    private int checkClusterControlToggle(final long nowNs)
    {
        if (ConsensusModule.State.ACTIVE == state)
        {
            switch (ClusterControl.ToggleState.get(controlToggle))
            {
                case SUSPEND:
                {
                    final long timestamp = clusterClock.time();
                    if (appendAction(ClusterAction.SUSPEND, timestamp, CLUSTER_ACTION_FLAGS_DEFAULT))
                    {
                        offerPositionAndPreviousState(logPublisher.position(), state);
                        state(ConsensusModule.State.SUSPENDED, "ClusterControl.SUSPEND");
                    }
                    break;
                }

                case SNAPSHOT:
                {
                    final long timestamp = clusterClock.time();
                    if (appendAction(ClusterAction.SNAPSHOT, timestamp, CLUSTER_ACTION_FLAGS_DEFAULT))
                    {
                        offerPositionAndPreviousState(logPublisher.position(), state);
                        state(ConsensusModule.State.SNAPSHOT, "ClusterControl.SNAPSHOT");
                        totalSnapshotDurationTracker.onSnapshotBegin(nowNs);
                    }
                    break;
                }

                case STANDBY_SNAPSHOT:
                {
                    final long timestamp = clusterClock.time();
                    if (appendAction(ClusterAction.SNAPSHOT, timestamp, CLUSTER_ACTION_FLAGS_STANDBY_SNAPSHOT))
                    {
                        ClusterControl.ToggleState.reset(controlToggle);
                    }
                    break;
                }

                case SHUTDOWN:
                {
                    final long timestamp = clusterClock.time();
                    if (appendAction(ClusterAction.SNAPSHOT, timestamp, CLUSTER_ACTION_FLAGS_DEFAULT))
                    {
                        final long position = logPublisher.position();

                        clusterTermination = new ClusterTermination(nowNs + ctx.terminationTimeoutNs());
                        clusterTermination.terminationPosition(
                            ctx.countedErrorHandler(),
                            consensusPublisher,
                            activeMembers,
                            thisMember,
                            leadershipTermId,
                            position);
                        terminationPosition = position;
                        terminationLeadershipTermId = leadershipTermId;

                        offerPositionAndPreviousState(logPublisher.position(), state);
                        state(ConsensusModule.State.SNAPSHOT, "ClusterControl.SHUTDOWN");
                        totalSnapshotDurationTracker.onSnapshotBegin(nowNs);
                    }
                    break;
                }

                case ABORT:
                {
                    final CountedErrorHandler errorHandler = ctx.countedErrorHandler();
                    final long position = logPublisher.position();
                    clusterTermination = new ClusterTermination(nowNs + ctx.terminationTimeoutNs());
                    clusterTermination.terminationPosition(
                        errorHandler, consensusPublisher, activeMembers, thisMember, leadershipTermId, position);
                    terminationPosition = position;
                    terminationLeadershipTermId = leadershipTermId;
                    if (serviceCount > 0)
                    {
                        serviceProxy.terminationPosition(terminationPosition, errorHandler);
                    }
                    else
                    {
                        clusterTermination.onServicesTerminated();
                    }
                    state(ConsensusModule.State.TERMINATING, "ClusterControl.ABORT");
                    break;
                }

                default:
                    return 0;
            }

            return 1;
        }
        else if (ConsensusModule.State.SNAPSHOT == state)
        {
            if (0 == serviceCount && logPublisher.position() <= commitPosition.getWeak())
            {
                final long timestamp = clusterClock.time();
                snapshotOnServiceAck(commitPosition.getWeak(), timestamp, ServiceAck.EMPTY_SERVICE_ACKS);
            }
        }
        else if (ConsensusModule.State.SUSPENDED == state)
        {
            if (ClusterControl.ToggleState.RESUME == ClusterControl.ToggleState.get(controlToggle))
            {
                final long timestamp = clusterClock.time();
                if (appendAction(ClusterAction.RESUME, timestamp, CLUSTER_ACTION_FLAGS_DEFAULT))
                {
                    offerPositionAndPreviousState(logPublisher.position(), state);
                    state(ConsensusModule.State.ACTIVE, "ClusterControl.RESUME");
                    ClusterControl.ToggleState.reset(controlToggle);
                }

                return 1;
            }
        }

        return 0;
    }

    private void offerPositionAndPreviousState(final long logPublisherPosition, final ConsensusModule.State state)
    {
        uncommittedPreviousState.offerLong(logPublisherPosition);
        uncommittedPreviousState.offerLong(state.code());
    }

    private int checkNodeControlToggle()
    {
        final NodeControl.ToggleState toggleState = NodeControl.ToggleState.get(nodeControlToggle);
        if (NodeControl.ToggleState.REPLICATE_STANDBY_SNAPSHOT == toggleState)
        {
            if (null == standbySnapshotReplicator)
            {
                standbySnapshotReplicator = StandbySnapshotReplicator.newInstance(
                    memberId,
                    ctx.archiveContext(),
                    recordingLog,
                    serviceCount,
                    ctx.leaderArchiveControlChannel(),
                    ctx.archiveContext().controlRequestStreamId(),
                    ctx.replicationChannel(),
                    ctx.fileSyncLevel(),
                    ctx.snapshotCounter());
            }

            NodeControl.ToggleState.reset(nodeControlToggle);

            return 1;
        }
        else if (NodeControl.ToggleState.VALIDATE_RECORDING_LOG == NodeControl.ToggleState.get(nodeControlToggle))
        {
            if (null == recordingLogValidator)
            {
                recordingLogValidator = RecordingLogValidator.newInstance(
                    memberId,
                    ctx.archiveContext(),
                    recordingLog);
            }

            NodeControl.ToggleState.reset(nodeControlToggle);

            return 1;
        }
        else if (NodeControl.ToggleState.INACTIVE == toggleState && null != consensusModuleExtension)
        {
            if (state != ConsensusModule.State.QUITTING)
            {
                ctx.appointedLeaderId(Integer.MAX_VALUE);
                consensusModuleExtension.inactive();
                state(ConsensusModule.State.QUITTING, "NodeControl.INACTIVE");
                isNodeDeactivating = true;
                if (serviceCount > 0)
                {
                    final long logPosition = Cluster.Role.LEADER == role ?
                        appendPosition.get() : logAdapter.position();
                    serviceProxy.requestServiceAck(logPosition);
                }
                else
                {
                    completeNodeDeactivation();
                }
            }
            else
            {
                consensusModuleExtension.inactive();
            }
            NodeControl.ToggleState.reset(nodeControlToggle);
            return 1;
        }
        else if (NodeControl.ToggleState.REACTIVE == toggleState && null != consensusModuleExtension)
        {
            return reactivateNode();
        }

        return 0;
    }

    private void completeNodeDeactivation()
    {
        if (!quitServiceAcked)
        {
            quitServiceAcked = true;
            logAdapter.disconnect(ctx.countedErrorHandler());
            logPublisher.disconnect(ctx.countedErrorHandler());
            tryStopLogRecording();
            role(Cluster.Role.FOLLOWER);
            ClusterMember.closeConsensusPublications(ctx.countedErrorHandler(), activeMembers);
        }
    }

    private int reactivateNode()
    {
        if (!isNodeDeactivating || ConsensusModule.State.QUITTING != state || !quitServiceAcked)
        {
            NodeControl.ToggleState.reset(nodeControlToggle);
            return 0;
        }

        NodeControl.ToggleState.reset(nodeControlToggle);
        ctx.appointedLeaderId(Aeron.NULL_VALUE);
        quitServiceAcked = false;
        isReactivating = true;
        ClusterMember.addConsensusPublications(
            activeMembers,
            thisMember,
            ctx.consensusChannel(),
            ctx.consensusStreamId(),
            ctx.enableControlOnConsensusChannel(),
            aeron,
            ctx.countedErrorHandler());
        enterElection(false, "NodeControl.REACTIVE", false);
        return 1;
    }

    private boolean appendAction(final ClusterAction action, final long timestamp, final int flags)
    {
        return logPublisher.appendClusterAction(leadershipTermId, timestamp, action, flags);
    }

    private void captureServiceAck(final long logPosition, final long ackId, final long relevantId, final int serviceId)
    {
        if (0 == ackId && NULL_VALUE != serviceClientIds[serviceId])
        {
            throw new ClusterException(
                "initial ack already received from service: possible duplicate serviceId=" + serviceId);
        }

        serviceAckQueues[serviceId].offerLast(new ServiceAck(ackId, logPosition, relevantId));
    }

    private boolean tryCreateAppendPosition(final int logSessionId)
    {
        final CountersReader counters = aeron.countersReader();
        final int counterId = RecordingPos.findCounterIdBySession(counters, logSessionId, archive.archiveId());
        if (CountersReader.NULL_COUNTER_ID == counterId)
        {
            return false;
        }

        final long registrationId = counters.getCounterRegistrationId(counterId);
        if (0 == registrationId)
        {
            return false;
        }

        final long recordingId = RecordingPos.getRecordingId(counters, counterId);
        if (RecordingPos.NULL_RECORDING_ID == recordingId)
        {
            return false;
        }

        logRecordingId(recordingId);
        appendPosition = new ReadableCounter(counters, registrationId, counterId);

        return true;
    }

    private int updateFollowerPosition(final long nowNs)
    {
        final long recordedPosition = null != appendPosition ? appendPosition.get() : logRecordingStopPosition;
        return updateFollowerPosition(
            leaderMember.publication(), nowNs, leadershipTermId, recordedPosition, APPEND_POSITION_FLAG_NONE);
    }

    private int updateFollowerPosition(
        final ExclusivePublication publication,
        final long nowNs,
        final long leadershipTermId,
        final long appendPosition,
        final short flags)
    {
        final long position = max(appendPosition, lastAppendPosition);
        if (position > lastAppendPosition ||
            nowNs >= (timeOfLastAppendPositionSendNs + leaderHeartbeatIntervalNs))
        {
            if (consensusPublisher.appendPosition(publication, leadershipTermId, position, memberId, flags))
            {
                if (position > lastAppendPosition)
                {
                    lastAppendPosition = position;
                    timeOfLastAppendPositionUpdateNs = nowNs;
                }
                timeOfLastAppendPositionSendNs = nowNs;

                return 1;
            }
        }

        return 0;
    }

    // 从 Archive replay 出快照录制、经 ConsensusModuleSnapshotAdapter 解码回共识模块内部状态(会话/定时器/游标)
    private void loadSnapshot(final RecordingLog.Snapshot snapshot, final AeronArchive archive)
    {
        final String channel = ctx.replayChannel();
        final int streamId = ctx.replayStreamId();
        final int sessionId = (int)archive.startReplay(snapshot.recordingId(), 0, NULL_LENGTH, channel, streamId);
        final String replayChannel = ChannelUri.addSessionId(channel, sessionId);

        try (Subscription subscription = aeron.addSubscription(replayChannel, streamId))
        {
            final Image image = awaitImage(sessionId, subscription);
            final ConsensusModuleSnapshotAdapter adapter = new ConsensusModuleSnapshotAdapter(image, this);

            idleStrategy.reset();
            while (true)
            {
                final int fragments = adapter.poll();
                if (adapter.isDone())
                {
                    break;
                }

                if (0 == fragments)
                {
                    pollArchiveEvents();
                    if (image.isClosed())
                    {
                        throw new ClusterException("snapshot ended unexpectedly: " + image);
                    }
                }

                idle(fragments);
            }

            for (final PendingServiceMessageTracker tracker : pendingServiceMessageTrackers)
            {
                tracker.verify();
                tracker.reset();
            }

            if (null != consensusModuleExtension)
            {
                consensusModuleExtension.onStart(this, image);
            }
        }

        timerService.currentTime(clusterClock.time());
        commitPosition.setRelease(snapshot.logPosition());
        leadershipTermId(snapshot.leadershipTermId());
        expectedAckPosition = snapshot.logPosition();
    }

    private Image awaitImage(final int sessionId, final Subscription subscription)
    {
        idleStrategy.reset();
        Image image;
        while ((image = subscription.imageBySessionId(sessionId)) == null)
        {
            idle();
        }

        return image;
    }

    private Counter addRecoveryStateCounter(final RecordingLog.RecoveryPlan plan)
    {
        final int snapshotsCount = plan.snapshots().size();

        if (snapshotsCount > 0)
        {
            final long[] serviceSnapshotRecordingIds = new long[snapshotsCount - 1];
            final RecordingLog.Snapshot snapshot = plan.snapshots().get(0);

            for (int i = 1; i < snapshotsCount; i++)
            {
                final RecordingLog.Snapshot serviceSnapshot = plan.snapshots().get(i);
                serviceSnapshotRecordingIds[serviceSnapshot.serviceId()] = serviceSnapshot.recordingId();
            }

            return RecoveryState.allocate(
                aeron,
                snapshot.leadershipTermId(),
                snapshot.logPosition(),
                snapshot.timestamp(),
                ctx.clusterId(),
                serviceSnapshotRecordingIds);
        }

        return RecoveryState.allocate(aeron, leadershipTermId, 0, 0, ctx.clusterId());
    }

    private void captureServiceClientIds(final ServiceAck[] serviceAcks)
    {
        for (int i = 0, length = serviceAcks.length; i < length; i++)
        {
            serviceClientIds[i] = serviceAcks[i].relevantId();
        }
    }

    private int updateLeaderPosition(final long nowNs)
    {
        if (null != appendPosition)
        {
            final long leaderAppendPosition = appendPosition.get();
            return updateLeaderPosition(
                nowNs, leaderAppendPosition, quorumPositionBoundedByLeaderLog(leaderAppendPosition, nowNs));
        }

        return 0;
    }

    // 多数派位置, 再取一次"不超过 leader 自身已落盘位置"的上界
    long quorumPositionBoundedByLeaderLog(final long leaderAppendPosition, final long nowNs)
    {
        final long quorumPosition =
            ClusterMember.quorumPosition(activeMembers, rankedPositions, nowNs, leaderHeartbeatTimeoutNs);
        // there are two main cases here:
        // 1) `quorumPosition <= leaderAppendPosition` - followers track leader
        // 2) `quorumPosition > leaderAppendPosition` - leader's Archive is slow so that followers are able to persist
        // log and notify their appendPosition faster
        //
        // 情形 2 必须夹住: 否则 leader 会宣称提交了一段自己都还没持久化的日志,
        // 此刻崩溃便无法重放, 违背 Raft 的持久性前提
        return min(quorumPosition, leaderAppendPosition);
    }

    long timeOfLastLeaderUpdateNs()
    {
        return timeOfLastLeaderUpdateNs;
    }

    // leader 每轮的核心动作: 推进并广播 commit 位置, 即 Raft 的 commitIndex 推进
    int updateLeaderPosition(final long nowNs, final long appendPosition, final long quorumPosition)
    {
        // leader 也是多数派的一员, 顺带刷新自身存活时间戳
        thisMember.logPosition(appendPosition).timeOfLastAppendPositionNs(nowNs);

        final long leaderCommitPosition = commitPosition.getPlain();
        // 位置前进了就广播; 到了心跳间隔也广播 —— 后者保证集群空闲时仍持续发心跳
        if (quorumPosition > leaderCommitPosition ||
            nowNs >= (timeOfLastLogUpdateNs + leaderHeartbeatIntervalNs))
        {
            // 多数派位置理论上不该倒退, 倒退说明有成员失联导致排名变化.
            // 记一条事件但不阻断: proposeMaxRelease 只增不减, 已提交位置不会真的回退
            if (quorumPosition < leaderCommitPosition && leaderCommitPosition > lastQuorumBacktrackCommitPosition)
            {
                lastQuorumBacktrackCommitPosition = leaderCommitPosition;
                ctx.countedErrorHandler().onError(new ClusterEvent("quorum position went backwards: " +
                    "leaderCommitPosition=" + leaderCommitPosition + " quorumPosition=" + quorumPosition));
            }

            publishCommitPosition(quorumPosition, leadershipTermId);

            // 共享内存计数器: 写进去服务容器即可见, 无需消息传递 ——
            // 共识模块与服务零成本同步的关键
            commitPosition.proposeMaxRelease(quorumPosition);
            timeOfLastLogUpdateNs = nowNs;

            // 清掉已提交的推测性记录(定时器、会话关闭等), 它们再无被回滚的可能
            sweepUncommittedEntriesTo(quorumPosition);
            return 1;
        }

        return 0;
    }

    void publishCommitPosition(final long commitPosition, final long leadershipTermId)
    {
        for (final ClusterMember member : activeMembers)
        {
            if (member.id() != memberId)
            {
                consensusPublisher.commitPosition(member.publication(), leadershipTermId, commitPosition, memberId);
            }
        }
    }

    RecordingReplication newLogReplication(
        final String leaderArchiveEndpoint,
        final String responseArchiveEndpoint,
        final long leaderRecordingId,
        final long stopPosition,
        final long nowNs)
    {
        String replicationChannel = ctx.replicationChannel();
        final ReplicationParams replicationParams = new ReplicationParams()
            .dstRecordingId(logRecordingId)
            .stopPosition(stopPosition)
            .replicationSessionId((int)aeron.nextCorrelationId());

        if (null != responseArchiveEndpoint)
        {
            final ChannelUri channelUri = ChannelUri.parse(replicationChannel);
            channelUri.remove(ENDPOINT_PARAM_NAME);
            channelUri.put(MDC_CONTROL_PARAM_NAME, responseArchiveEndpoint);
            channelUri.put(MDC_CONTROL_MODE_PARAM_NAME, CONTROL_MODE_RESPONSE);
            replicationChannel = channelUri.toString();

            replicationParams.srcResponseChannel(replicationChannel);
        }

        replicationParams.replicationChannel(replicationChannel);

        return new RecordingReplication(
            archive,
            leaderRecordingId,
            ChannelUri.createDestinationUri(ctx.leaderArchiveControlChannel(), leaderArchiveEndpoint),
            archive.context().controlRequestStreamId(),
            replicationParams,
            ctx.leaderHeartbeatTimeoutNs(),
            ctx.leaderHeartbeatIntervalNs(),
            nowNs);
    }

    void awaitLocalSocketsClosed(final long registrationId)
    {
        idleStrategy.reset();
        final CountersReader countersReader = aeron.countersReader();
        while (LocalSocketAddressStatus.findNumberOfAddressesByRegistrationId(countersReader, registrationId) > 0)
        {
            idle();
        }
    }

    // commit 位置推进后丢弃已确认的推测性记录 —— 它们再无被截断回滚的可能
    private void sweepUncommittedEntriesTo(final long commitPosition)
    {
        for (final PendingServiceMessageTracker tracker : pendingServiceMessageTrackers)
        {
            tracker.sweepLeaderMessages();
        }

        // 队列按 (日志位置, 数据) 成对存放且天然有序, 从队头弹到超过 commit 为止即可
        while (uncommittedTimers.peekLong() <= commitPosition)
        {
            uncommittedTimers.pollLong();
            uncommittedTimers.pollLong();
        }

        sessionManager.sweepUncommittedSessions(commitPosition);

        while (uncommittedPreviousState.peekLong() <= commitPosition)
        {
            uncommittedPreviousState.pollLong();
            uncommittedPreviousState.pollLong();
        }
    }

    // sweep 的镜像: 换主导致日志截断时, 把超出新 commit 的推测性动作**回滚** ——
    // 那些日志条目已被新 leader 判定为无效分叉, 从未真正发生过
    private void restoreUncommittedEntries(final long commitPosition)
    {
        for (final LongArrayQueue.LongIterator i = uncommittedTimers.iterator(); i.hasNext(); )
        {
            final long appendPosition = i.nextValue();
            final long correlationId = i.nextValue();

            if (appendPosition > commitPosition)
            {
                // 重新装回待触发状态: 这个定时器"还没响过"
                timerService.scheduleTimerForCorrelationId(correlationId, 0);
            }
        }
        uncommittedTimers.clear();

        for (final PendingServiceMessageTracker tracker : pendingServiceMessageTrackers)
        {
            tracker.restoreUncommittedMessages();
        }

        sessionManager.restoreUncommittedSessions(commitPosition);

        while (uncommittedPreviousState.peekLong() <= commitPosition)
        {
            uncommittedPreviousState.pollLong();
            uncommittedPreviousState.pollLong();
        }

        if (!uncommittedPreviousState.isEmpty())
        {
            uncommittedPreviousState.pollLong();
            final ConsensusModule.State committedState = ConsensusModule.State.get(uncommittedPreviousState.pollLong());
            if (ConsensusModule.State.CLOSED != state)
            {
                state(committedState, "rollback");
            }
        }
        uncommittedPreviousState.clear();
    }

    private void enterElection(final boolean isLogEndOfStream, final String reason)
    {
        enterElection(isLogEndOfStream, reason, true);
    }

    // 发起新一轮选举. 触发点: leader 失去多数派心跳、follower 心跳超时、日志流断开、运维手动触发
    private void enterElection(final boolean isLogEndOfStream, final String reason, final boolean reportAsError)
    {
        if (null != election)
        {
            throw new IllegalStateException("election in progress");
        }

        role(Cluster.Role.FOLLOWER);

        // 用当前的三个位置(任期基准 / 已落盘 / 已提交)构造 Election
        final long leadershipTermId = this.leadershipTermId;
        final RecordingLog.Entry termEntry = recordingLog.findTermEntry(leadershipTermId);
        final long termBaseLogPosition = null != termEntry ?
            termEntry.termBaseLogPosition : recoveryPlan.lastTermBaseLogPosition();
        final long appendedPosition = null != appendPosition ?
            appendPosition.get() : max(recoveryPlan.appendedLogPosition(), logRecordingStopPosition);
        final long commitPosition = this.commitPosition.getPlain();

        logNewElection(memberId, leadershipTermId, commitPosition, appendedPosition, reason);
        // 区分异常选举与预期内的选举(如节点重新激活), 后者不该污染错误日志
        if (reportAsError)
        {
            ctx.countedErrorHandler().onError(new ClusterEvent(reason));
        }

        election = new Election(
            false,
            // 上任 leader 优雅关闭(日志流正常结束而非断连)时记下它: 计票时不要求它投票,
            // 从而剩余节点仍能走全票快速路径
            isLogEndOfStream ? leaderMember.id() : NULL_VALUE,
            leadershipTermId,
            termBaseLogPosition,
            commitPosition,
            appendedPosition,
            activeMembers,
            clusterMemberByIdMap,
            thisMember,
            consensusPublisher,
            ctx,
            this);

        election.doWork(clusterClock.timeNanos());
    }

    private static void checkInterruptStatus()
    {
        if (Thread.currentThread().isInterrupted())
        {
            throw new AgentTerminationException("interrupted");
        }
    }

    private void snapshotOnServiceAck(final long logPosition, final long timestamp, final ServiceAck[] serviceAcks)
    {
        if (isSnapshotSetComplete(serviceAcks))
        {
            try
            {
                takeSnapshot(timestamp, logPosition, serviceAcks);
            }
            catch (final RuntimeException ex)
            {
                ctx.countedErrorHandler().onError(new ClusterException("failed to take snapshot", ex));
                if (isTerminalError(ex))
                {
                    unexpectedTermination(ex.getMessage());
                }
            }
        }

        sessionManager.updateTimeOfLastActivity();

        if (null != clusterTermination)
        {
            if (serviceCount > 0)
            {
                serviceProxy.terminationPosition(terminationPosition, ctx.countedErrorHandler());
            }
            else
            {
                clusterTermination.onServicesTerminated();
            }
            clusterTermination.deadlineNs(clusterClock.timeNanos() + ctx.terminationTimeoutNs());
            state(ConsensusModule.State.TERMINATING, "null != clusterTermination");
        }
        else
        {
            state(ConsensusModule.State.ACTIVE, "snapshot complete");
            if (Cluster.Role.LEADER == role)
            {
                ClusterControl.ToggleState.reset(controlToggle);
            }
        }
    }

    private static boolean isTerminalError(final RuntimeException ex)
    {
        return ex instanceof AgentTerminationException ||
            (ex instanceof ArchiveException archiveError && archiveError.errorCode() == ArchiveException.STORAGE_SPACE);
    }

    private boolean isSnapshotSetComplete(final ServiceAck[] serviceAcks)
    {
        return ServiceAck.areAllRelevantIdsNonNull("failed to take snapshot", serviceAcks, ctx.errorLog());
    }

    // 共识模块自身的快照落地. 服务侧快照在此之前已各自完成, recordingId 随 ack 带回来
    // 共识模块侧打快照: 录下自身状态流, 再按服务倒序 + 自己殿后写 RecordingLog 快照条目(写入顺序兼作完整性标记)
    private void takeSnapshot(final long timestamp, final long logPosition, final ServiceAck[] serviceAcks)
    {
        final long recordingId;
        // 开一条快照流并让 Archive 录制它 —— 快照不是文件而是一条被录制的流
        try (ExclusivePublication publication = aeron.addExclusivePublication(
            ctx.snapshotChannel(), ctx.snapshotStreamId()))
        {
            final String channel = ChannelUri.addSessionId(ctx.snapshotChannel(), publication.sessionId());
            archive.startRecording(channel, ctx.snapshotStreamId(), LOCAL, true);
            final CountersReader counters = aeron.countersReader();
            final int counterId = awaitRecordingCounter(counters, publication.sessionId(), archive.archiveId());
            recordingId = RecordingPos.getRecordingId(counters, counterId);

            snapshotState(publication, logPosition, leadershipTermId);

            if (null != consensusModuleExtension)
            {
                consensusModuleExtension.onTakeSnapshot(publication);
            }

            awaitRecordingComplete(recordingId, publication.position(), counters, counterId);
        }

        final long termBaseLogPosition = recordingLog.getTermEntry(leadershipTermId).termBaseLogPosition;

        // **倒序**写各服务条目, 最后才写共识模块自己的(SERVICE_ID = -1).
        // 这恰好构成 RecordingLog 排序规则期望的组内顺序, 使共识模块条目落在整组末尾 ——
        // getLatestSnapshot 的下标定位正依赖这个布局
        for (int serviceId = serviceAcks.length - 1; serviceId >= 0; serviceId--)
        {
            final long snapshotId = serviceAcks[serviceId].relevantId();
            recordingLog.appendSnapshot(
                snapshotId, leadershipTermId, termBaseLogPosition, logPosition, timestamp, serviceId);
        }

        // 顺序还兼作**完整性标记**: 这条最后写, 中途崩溃时它缺失, 整组快照自然被判为不完整而弃用
        recordingLog.appendSnapshot(
            recordingId, leadershipTermId, termBaseLogPosition, logPosition, timestamp, SERVICE_ID);

        recordingLog.force(ctx.fileSyncLevel());
        recoveryPlan = recordingLog.createRecoveryPlan(archive, serviceCount, Aeron.NULL_VALUE);
        totalSnapshotDurationTracker.onSnapshotEnd(clusterClock.timeNanos());
        ctx.snapshotCounter().incrementRelease();
    }

    // 等 Archive 把快照流录到发布位置(计数器 ≥ position)才算落盘; 期间录制会话若消失说明 Archive 出了问题
    private void awaitRecordingComplete(
        final long recordingId, final long position, final CountersReader counters, final int counterId)
    {
        idleStrategy.reset();
        while (counters.getCounterValue(counterId) < position)
        {
            idle();

            if (!RecordingPos.isActive(counters, counterId, recordingId))
            {
                throw new ClusterException("recording has stopped unexpectedly: " + recordingId);
            }
        }
    }

    private int awaitRecordingCounter(final CountersReader counters, final int sessionId, final long archiveId)
    {
        idleStrategy.reset();
        int counterId = RecordingPos.findCounterIdBySession(counters, sessionId, archiveId);
        while (CountersReader.NULL_COUNTER_ID == counterId)
        {
            idle();
            counterId = RecordingPos.findCounterIdBySession(counters, sessionId, archiveId);
        }

        return counterId;
    }

    private void snapshotState(
        final ExclusivePublication publication, final long logPosition, final long leadershipTermId)
    {
        final ConsensusModuleSnapshotTaker snapshotTaker = new ConsensusModuleSnapshotTaker(
            publication, idleStrategy, aeronClientInvoker);

        snapshotTaker.markBegin(SNAPSHOT_TYPE_ID, logPosition, leadershipTermId, 0, clusterTimeUnit, ctx.appVersion());

        if (pendingServiceMessageTrackers.length > 0)
        {
            final PendingServiceMessageTracker trackerOne = pendingServiceMessageTrackers[0];
            snapshotTaker.snapshotConsensusModuleState(
                sessionManager.nextCommittedSessionId(),
                trackerOne.nextServiceSessionId(),
                trackerOne.logServiceSessionId(),
                trackerOne.size());
        }
        else
        {
            snapshotTaker.snapshotConsensusModuleState(sessionManager.nextCommittedSessionId(), 0, 0, 0);
        }

        sessionManager.snapshotSessions(snapshotTaker);

        timerService.snapshot(snapshotTaker);

        for (final PendingServiceMessageTracker tracker : pendingServiceMessageTrackers)
        {
            snapshotTaker.snapshot(tracker, ctx.countedErrorHandler());
        }

        snapshotTaker.markEnd(SNAPSHOT_TYPE_ID, logPosition, leadershipTermId, 0, clusterTimeUnit, ctx.appVersion());
    }

    private void onUnavailableIngressImage(final Image image)
    {
        if (Cluster.Role.LEADER == role && ConsensusModule.State.ACTIVE == state)
        {
            sessionManager.timeoutOnUnavailableImage(image.correlationId(), this);
        }

        final boolean isIpc = image.subscription().channel().startsWith(IPC_CHANNEL);
        ingressAdapter.freeSessionBuffer(image.sessionId(), isIpc);
    }

    private void onUnavailableCounter(final CountersReader counters, final long registrationId, final int counterId)
    {
        if (ConsensusModule.State.TERMINATING != state && ConsensusModule.State.QUITTING != state)
        {
            for (int i = 0; i < serviceClientIds.length; i++)
            {
                final long clientId = serviceClientIds[i];
                if (registrationId == clientId)
                {
                    final String msg = "Aeron client in service closed unexpectedly: serviceId=" + i;
                    ctx.countedErrorHandler().onError(new ClusterEvent(msg));
                    state(ConsensusModule.State.CLOSED, msg);
                    return;
                }
            }

            if (null != appendPosition && appendPosition.registrationId() == registrationId)
            {
                appendPosition = null;
                logSubscriptionId = NULL_VALUE;
            }
        }
    }

    private void closeAndTerminate()
    {
        tryStopLogRecording();
        state(ConsensusModule.State.CLOSED, "expected termination");
        throw new ClusterTerminationException(true);
    }

    private void unexpectedTermination(final String terminationReason)
    {
        aeron.removeUnavailableCounterHandler(unavailableCounterHandlerRegistrationId);
        if (serviceCount > 0)
        {
            serviceProxy.terminationPosition(0, ctx.countedErrorHandler());
        }
        tryStopLogRecording();
        state(ConsensusModule.State.CLOSED, terminationReason);
        throw new ClusterTerminationException(false);
    }

    private void terminateOnServiceAck(final long logPosition)
    {
        if (null != clusterTermination)
        {
            clusterTermination.onServicesTerminated();
        }

        doTermination(logPosition);
    }

    private void doTermination(final long logPosition)
    {
        if (null == clusterTermination)
        {
            if (terminationLeadershipTermId == leadershipTermId)
            {
                consensusPublisher.terminationAck(
                    leaderMember.publication(), leadershipTermId, logPosition, memberId);
            }
            else
            {
                final String message = "termination ack not sent - different leadership term to request";
                ctx.countedErrorHandler().onError(new ClusterEvent(message, AeronException.Category.ERROR));
            }
            recordingLog.commitLogPosition(leadershipTermId, logPosition);
            closeAndTerminate();
        }
        else
        {
            if (clusterTermination.canTerminate(activeMembers, clusterClock.timeNanos()))
            {
                recordingLog.commitLogPosition(leadershipTermId, logPosition);
                closeAndTerminate();
            }
        }
    }

    private void tryStopLogRecording()
    {
        appendPosition = null;

        if (NULL_VALUE != logSubscriptionId && archive.archiveProxy().publication().isConnected())
        {
            try
            {
                archive.tryStopRecording(logSubscriptionId);
            }
            catch (final Exception ex)
            {
                ctx.countedErrorHandler().onError(new ClusterException(ex, WARN));
            }

            logSubscriptionId = NULL_VALUE;
        }
        else if (NULL_VALUE != logRecordingId && archive.archiveProxy().publication().isConnected())
        {
            try
            {
                archive.tryStopRecordingByIdentity(logRecordingId);
            }
            catch (final Exception ex)
            {
                ctx.countedErrorHandler().onError(new ClusterException(ex, WARN));
            }
        }
    }

    private long getLastAppendedPosition()
    {
        idleStrategy.reset();
        while (true)
        {
            final long appendPosition = archive.getStopPosition(logRecordingId);
            if (NULL_POSITION != appendPosition)
            {
                return appendPosition;
            }

            idle();
        }
    }

    private void connectIngress()
    {
        CloseHelper.quietClose(this.ingressAdapter);
        final ChannelUri ingressUri = ChannelUri.parse(ctx.ingressChannel());
        if (!ingressUri.containsKey(ENDPOINT_PARAM_NAME))
        {
            ingressUri.put(ENDPOINT_PARAM_NAME, thisMember.ingressEndpoint());
        }

        if (Cluster.Role.LEADER != role && UdpChannel.isMulticastDestinationAddress(ingressUri))
        {
            return; // don't subscribe to ingress if follower and multicast ingress
        }

        ingressUri.put(REJOIN_PARAM_NAME, "false");
        ingressUri.put(RELIABLE_STREAM_PARAM_NAME, "true");

        final Subscription subscription = aeron.addSubscription(
            ingressUri.toString(), ctx.ingressStreamId(), null, this::onUnavailableIngressImage);

        Subscription ipcSubscription = null;
        if (Cluster.Role.LEADER == role && ctx.isIpcIngressAllowed())
        {
            ipcSubscription = aeron.addSubscription(
                IPC_CHANNEL, ctx.ingressStreamId(), null, this::onUnavailableIngressImage);
        }

        ingressAdapter.connect(subscription, ipcSubscription);
    }

    private void ensureConsistentInitialTermId(final ChannelUri channelUri)
    {
        channelUri.put(INITIAL_TERM_ID_PARAM_NAME, "0");
        channelUri.put(TERM_ID_PARAM_NAME, "0");
        channelUri.put(TERM_OFFSET_PARAM_NAME, "0");
    }

    private void checkFollowerForConsensusPublication(final int followerMemberId)
    {
        final ClusterMember follower = clusterMemberByIdMap.get(followerMemberId);
        if (null != follower && null == follower.publication())
        {
            ClusterMember.addConsensusPublication(
                thisMember,
                follower,
                ctx.consensusChannel(),
                ctx.consensusStreamId(),
                ctx.enableControlOnConsensusChannel(),
                aeron,
                ctx.countedErrorHandler());
        }
    }

    private void runTerminationHook()
    {
        try
        {
            ctx.terminationHook().run();
        }
        catch (final Exception ex)
        {
            ctx.countedErrorHandler().onError(ex);
        }
    }

    private String refineResponseChannel(final String responseChannel)
    {
        if (null == responseChannelTemplate)
        {
            return responseChannel;
        }
        else if (responseChannel.startsWith(IPC_CHANNEL))
        {
            return ctx.isIpcIngressAllowed() ? responseChannel : ctx.egressChannel();
        }
        else
        {
            final ChannelUri channelUri = ChannelUri.parse(responseChannel);
            responseChannelTemplate.forEachParameter(channelUri::put);
            return channelUri.toString();
        }
    }

    private void stopExistingCatchupReplay(final ClusterMember follower)
    {
        if (NULL_VALUE != follower.catchupReplaySessionId())
        {
            if (archive.archiveProxy().stopReplay(
                follower.catchupReplaySessionId(), aeron.nextCorrelationId(), archive.controlSessionId()))
            {
                follower.catchupReplaySessionId(NULL_VALUE);
                follower.catchupReplayCorrelationId(NULL_VALUE);
            }
        }
    }

    private static boolean isCatchupAppendPosition(final short flags)
    {
        return 0 != (APPEND_POSITION_FLAG_CATCHUP & flags);
    }

    @SuppressWarnings("try")
    // 共识模块侧恢复编排: 建恢复计划 → 发布 RecoveryState 计数器 → 加载自身快照 → 等所有服务对齐
    private RecordingLog.RecoveryPlan recoverFromSnapshotAndLog()
    {
        // 恢复计划 = 扫 RecordingLog 得到"最新快照 + 其后未快照的日志尾"(去 Archive 查各段起止位置)
        final RecordingLog.RecoveryPlan recoveryPlan = recordingLog.createRecoveryPlan(
            archive, serviceCount, logRecordingId);
        if (null != recoveryPlan.log())
        {
            logRecordingId(recoveryPlan.log().recordingId());
        }

        // RecoveryState 计数器承载 logPosition/leadershipTermId/各服务快照 recordingId; try-with-resources
        // 保证它只在恢复期存活 —— 服务据它加载各自快照, 恢复一完成即关闭
        try (Counter ignore = addRecoveryStateCounter(recoveryPlan))
        {
            if (!recoveryPlan.snapshots().isEmpty())
            {
                loadSnapshot(recoveryPlan.snapshots().get(0), archive);  // 加载共识模块自身快照
            }
            else if (null != consensusModuleExtension)
            {
                consensusModuleExtension.onStart(this, null);
            }

            // 屏障: 阻塞到所有服务都读完计数器、加载完各自快照并 ack 到位, 才认为整体恢复对齐
            idleStrategy.reset();
            while (!ServiceAck.hasReached(expectedAckPosition, serviceAckId, serviceAckQueues))
            {
                idle(consensusModuleAdapter.poll());
            }

            final ServiceAck[] serviceAcks = ServiceAck.pollServiceAcks(serviceAckQueues);
            if (!ServiceAck.areAllRelevantIdsNonNull("failed to start clustered service", serviceAcks, ctx.errorLog()))
            {
                throw new AgentTerminationException("failed to start clustered service(s)");
            }

            captureServiceClientIds(serviceAcks);
            ++serviceAckId;
        }

        return recoveryPlan;
    }

    private RecordingLog.RecoveryPlan recoverFromBootstrapState()
    {
        final ConsensusModuleStateExport bootstrapState = ctx.bootstrapState();

        logRecordingId(bootstrapState.logRecordingId);
        final RecordingLog.RecoveryPlan recoveryPlan = recordingLog.createRecoveryPlan(
            archive, serviceCount, logRecordingId);

        expectedAckPosition = bootstrapState.expectedAckPosition;
        serviceAckId = bootstrapState.serviceAckId;
        leadershipTermId = bootstrapState.leadershipTermId;
        sessionManager.loadNextSessionId(bootstrapState.nextSessionId);

        for (final ConsensusModuleStateExport.TimerStateExport timer : bootstrapState.timers)
        {
            onLoadTimer(timer.correlationId, timer.deadline, null, 0, 0);
        }

        for (final ConsensusModuleStateExport.ClusterSessionStateExport sessionExport : bootstrapState.sessions)
        {
            onLoadClusterSession(
                sessionExport.id,
                sessionExport.correlationId,
                sessionExport.openedLogPosition,
                sessionExport.timeOfLastActivityNs,
                sessionExport.closeReason,
                sessionExport.responseStreamId,
                sessionExport.responseChannel,
                null,
                0,
                0);
        }

        final MessageHeaderDecoder messageHeaderDecoder = new MessageHeaderDecoder();
        final SessionMessageHeaderDecoder sessionMessageHeaderDecoder = new SessionMessageHeaderDecoder();
        final ExpandableRingBuffer.MessageConsumer consumer =
            (buffer, offset, length, headOffset) ->
            {
                sessionMessageHeaderDecoder.wrap(
                    buffer,
                    offset + MessageHeaderDecoder.ENCODED_LENGTH,
                    messageHeaderDecoder.blockLength(),
                    messageHeaderDecoder.version());
                onLoadPendingMessage(sessionMessageHeaderDecoder.clusterSessionId(), buffer, offset, length);
                return true;
            };

        for (final ConsensusModuleStateExport.PendingServiceMessageTrackerStateExport tracker :
            bootstrapState.pendingMessageTrackers)
        {
            onLoadPendingMessageTracker(
                tracker.nextServiceSessionId,
                tracker.logServiceSessionId,
                tracker.capacity,
                tracker.serviceId,
                null, 0, 0);

            tracker.pendingMessages.forEach(consumer, Integer.MAX_VALUE);
        }

        serviceProxy.requestServiceAck(expectedAckPosition);

        idleStrategy.reset();
        while (!ServiceAck.hasReached(expectedAckPosition, serviceAckId, serviceAckQueues))
        {
            idle(consensusModuleAdapter.poll());
        }

        final ServiceAck[] serviceAcks = ServiceAck.pollServiceAcks(serviceAckQueues);

        captureServiceClientIds(serviceAcks);
        ++serviceAckId;

        return recoveryPlan;
    }

    private void replicateStandbySnapshotsForStartup()
    {
        try (StandbySnapshotReplicator standbySnapshotReplicator = StandbySnapshotReplicator.newInstance(
            memberId,
            ctx.archiveContext(),
            recordingLog,
            serviceCount,
            ctx.leaderArchiveControlChannel(),
            ctx.archiveContext().controlRequestStreamId(),
            ctx.replicationChannel(),
            ctx.fileSyncLevel(),
            ctx.snapshotCounter()))
        {
            idleStrategy.reset();
            while (!standbySnapshotReplicator.isComplete())
            {
                try
                {
                    idleStrategy.idle(standbySnapshotReplicator.poll(ctx.clusterClock().timeNanos()));
                }
                catch (final ClusterException ex)
                {
                    ctx.countedErrorHandler().onError(ex);
                    break;
                }

                checkInterruptStatus();
                aeronClientInvoker.invoke();
                if (aeron.isClosed())
                {
                    throw new AgentTerminationException("unexpected Aeron close");
                }
            }
        }
    }

    private int pollStandbySnapshotReplication(final long nowNs)
    {
        int workCount = 0;

        if (null != standbySnapshotReplicator)
        {
            try
            {
                workCount += standbySnapshotReplicator.poll(nowNs);

                if (standbySnapshotReplicator.isComplete())
                {
                    recoveryPlan = recordingLog.createRecoveryPlan(archive, ctx.serviceCount(), Aeron.NULL_VALUE);
                    CloseHelper.quietClose(standbySnapshotReplicator);
                    standbySnapshotReplicator = null;
                }
            }
            catch (final ClusterException ex)
            {
                ctx.countedErrorHandler().onError(ex);
                CloseHelper.quietClose(standbySnapshotReplicator);
                standbySnapshotReplicator = null;
            }
        }

        return workCount;
    }

    public String toString()
    {
        return "ConsensusModuleAgent{" +
            "memberId=" + memberId +
            ", election=" + election +
            '}';
    }
}
