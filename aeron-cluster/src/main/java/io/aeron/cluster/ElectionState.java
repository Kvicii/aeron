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

import io.aeron.cluster.client.ClusterException;
import org.agrona.concurrent.status.AtomicCounter;

/**
 * Election states for a {@link ConsensusModule} which get represented by a {@link #code()} stored in a
 * {@link io.aeron.Counter} of the type {@link ConsensusModule.Configuration#ELECTION_STATE_TYPE_ID}.
 * <p>
 * Raft 选举状态机的状态集（完整转移图见 {@link Election} 类注释）. 18 个状态分三段: 
 * 共识段（INIT..FOLLOWER_BALLOT, 对应 Raft 的 RequestVote 投票回合）、日志对齐段
 * （LEADER_* / FOLLOWER_*, Raft 论文里隐含在 AppendEntries 里的日志修复在这里被展开成显式状态）、
 * 收尾段（*_READY → CLOSED）. 状态码实时写入 election-state 计数器（共享内存即监控）, 
 * 构造器强制 code == ordinal 以保证外部工具按码解读不漂移. 
 */
public enum ElectionState
{
    /**
     * Consolidate local state and prepare for new leadership.
     * <p>
     * 整理本地状态准备参选. 单节点集群在 Election 构造时便直接跳到 LEADER_LOG_REPLICATION. 
     */
    INIT(0),

    /**
     * Canvass members for current state and to assess if a successful leadership attempt can be mounted.
     * <p>
     * 摸底阶段（Raft pre-vote 的变体）: 定期广播自己的 (logLeadershipTermId, appendPosition), 
     * 同时收集其他成员的位置; 只有日志不落后于人（全体一致候选资格, 或超时后达 quorum 资格）
     * 才进入提名: 避免日志落后节点发起注定失败的选举、白白抬高 term 扰动集群. 
     */
    CANVASS(1),

    /**
     * Nominate member for new leadership by requesting votes.
     * <p>
     * 提名前的随机等待（0 ~ electionTimeout/2）, 即 Raft 的 randomized election timeout: 
     * 打散各节点的提名时刻以避免选票分裂; 到点后自增 candidateTermId（经 NodeStateFile 持久化, 
     * 防重启后 term 回退）并转 CANDIDATE_BALLOT. 
     */
    NOMINATE(2),

    /**
     * Await ballot outcome from members on candidacy for leadership.
     * <p>
     * 候选人计票: 向所有成员发 RequestVote 并等票. 全票立即当选（快速路径, 不等超时）; 
     * 超时时够 quorum 也当选; 不够则回 CANVASS 重来（对应 Raft split-vote 后的随机重试）. 
     */
    CANDIDATE_BALLOT(3),

    /**
     * Await ballot outcome after voting for a candidate.
     * <p>
     * 已把票投给某候选人, 等其 NewLeadershipTerm 宣告; 超时未等到则回 CANVASS. 
     */
    FOLLOWER_BALLOT(4),

    /**
     * Wait for followers to replicate any missing log entries to track commit position.
     * <p>
     * 已当选但未掌权: 等多数派 follower 把日志复制追平到本任期基准位置. Raft 论文里当选即服务, 
     * 这里当选只是日志对齐的开始: leader 的 appendPosition 在选举中胜出, 它的日志就是真理. 
     */
    LEADER_LOG_REPLICATION(5),

    /**
     * Replay local log in preparation for new leadership term.
     * <p>
     * 把本地已追加未执行的日志尾巴（logPosition 到 appendPosition）重放给服务, 状态机先追平日志. 
     */
    LEADER_REPLAY(6),

    /**
     * Initialise state for new leadership term.
     * <p>
     * 开新任期: 建日志 MDC Publication、登记 RecordingLog、向全体宣告 NewLeadershipTerm
     * （携带 logSessionId 供 follower 精确订阅）. 
     */
    LEADER_INIT(7),

    /**
     * Publish new leadership term and commit position, while awaiting followers ready.
     * <p>
     * 广播 commitPosition 并等多数 follower 上报 ready（appendPosition）, 随后选举关闭, 
     * 角色正式切为 LEADER. 
     */
    LEADER_READY(8),

    /**
     * Replicate missing log entries from the leader.
     * <p>
     * follower 侧日志修复: 用 Archive Replication 从 leader 的录制里主动拉缺失段
     * （替代 Raft 的 leader 推式 AppendEntries 回退探测）, 与本地分叉的尾巴被截断. 
     */
    FOLLOWER_LOG_REPLICATION(9),

    /**
     * Replay local log in preparation for following new leader.
     * <p>
     * 与 LEADER_REPLAY 对称: 本地状态机重放日志尾巴, 追平到已知位置. 
     */
    FOLLOWER_REPLAY(10),

    /**
     * Initialise catch-up in preparation of receiving a replay from the leader to catch up in current term.
     * <p>
     * 落后于当前任期 live 日志时（catchupJoinPosition 有值）走追赶三部曲之一: 
     * 请求 leader 从自己的位置开始定向 replay（追赶通道）. 
     */
    FOLLOWER_CATCHUP_INIT(11),

    /**
     * Await joining a replay from leader to catch-up.
     * <p>
     * 追赶三部曲之二: 等追赶 replay 的 Image 到达. 
     */
    FOLLOWER_CATCHUP_AWAIT(12),

    /**
     * Catch-up to leader until live log can be added and merged.
     * <p>
     * 追赶三部曲之三: 消费追赶流直至追平 live 日志, 随后无缝并入实时流（ReplayMerge 思路）. 
     */
    FOLLOWER_CATCHUP(13),

    /**
     * Initialise follower in preparation for joining the live log.
     * <p>
     * 准备接入 leader 的 live 日志（MDC 流）. 
     */
    FOLLOWER_LOG_INIT(14),

    /**
     * Await joining the live log from the leader.
     * <p>
     * 等 live 日志 Image 到达（按 leader 宣告的 logSessionId 匹配）. 
     */
    FOLLOWER_LOG_AWAIT(15),

    /**
     * Publish append position to leader to signify ready for new term.
     * <p>
     * 向 leader 上报 appendPosition 表示就绪; leader 凭多数派的该上报推进 commitPosition. 
     */
    FOLLOWER_READY(16),

    /**
     * Election is closed after new leader is established.
     * <p>
     * 终态: 新 leader 已确立, 角色切换完成（LEADER / FOLLOWER）, 选举对象随之废弃. 
     */
    CLOSED(17);

    static final ElectionState[] STATES = values();

    private final int code;

    ElectionState(final int code)
    {
        if (code != ordinal())
        {
            throw new IllegalArgumentException(name() + " - code must equal ordinal value: code=" + code);
        }

        this.code = code;
    }

    /**
     * Code stored in a {@link io.aeron.Counter} to represent the election state.
     *
     * @return code stored in a {@link io.aeron.Counter} to represent the election state.
     */
    public int code()
    {
        return code;
    }

    /**
     * Get the enum value for a given code stored in a counter.
     *
     * @param code representing election state.
     * @return the enum value for a given code stored in a counter.
     */
    public static ElectionState get(final long code)
    {
        if (code < 0 || code > (STATES.length - 1))
        {
            throw new ClusterException("invalid election state counter code: " + code);
        }

        return STATES[(int)code];
    }

    /**
     * Get the {@link ElectionState} value based on the value stored in an {@link AtomicCounter}.
     *
     * @param counter to read the value for matching against {@link #code()}.
     * @return the {@link ElectionState} value based on the value stored in an {@link AtomicCounter}.
     */
    public static ElectionState get(final AtomicCounter counter)
    {
        if (counter.isClosed())
        {
            return CLOSED;
        }

        return get(counter.get());
    }
}
