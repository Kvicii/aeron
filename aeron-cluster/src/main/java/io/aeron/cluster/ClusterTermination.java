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

import io.aeron.cluster.client.ClusterEvent;
import io.aeron.exceptions.AeronException;
import org.agrona.ErrorHandler;

/**
 * leader 侧的<b>有序关停协调器</b>: 关停不是各节点各自退出, 而是全体在<b>同一日志位置</b>停下,
 * 从而保证停机时各节点状态完全一致, 重启后能从同一点接着跑.
 * <p>
 * 流程分两个等待阶段, 缺一不可:
 * <ol>
 *     <li>先把关停位置广播给所有 follower（{@link #terminationPosition}）,
 *     并等<b>本地各服务</b>确认已消费到该位置（{@link #onServicesTerminated}）;</li>
 *     <li>再等<b>其他成员</b>逐个上报已终止（TerminationAck 置位 hasTerminated）.</li>
 * </ol>
 * 两者都满足才可停机（{@link #canTerminate}）——leader 若先于 follower 退出,
 * follower 会因失去心跳而发起一轮毫无意义的选举.
 * <p>
 * 但等待有<b>超时兜底</b>: 到了 deadline 即便还有成员没回应也照样停机.
 * 否则一个已经宕掉的 follower 会让整个集群永远关不掉.
 */
class ClusterTermination
{
    private long deadlineNs;
    // 第一阶段的门闩: 本地服务未全部确认到位前, 一律不能停.
    private boolean isAwaitingServices = true;

    ClusterTermination(final long deadlineNs)
    {
        this.deadlineNs = deadlineNs;
    }

    void deadlineNs(final long deadlineNs)
    {
        this.deadlineNs = deadlineNs;
    }

    boolean canTerminate(final ClusterMember[] members, final long nowNs)
    {
        if (isAwaitingServices)
        {
            return false;
        }

        boolean result = true;

        for (final ClusterMember member : members)
        {
            if (!member.isLeader() && !member.hasTerminated())
            {
                result = false;
                break;
            }
        }

        return result || nowNs >= deadlineNs;
    }

    void onServicesTerminated()
    {
        isAwaitingServices = false;
    }

    // 广播关停位置
    void terminationPosition(
        final ErrorHandler errorHandler,
        final ConsensusPublisher consensusPublisher,
        final ClusterMember[] members,
        final ClusterMember thisMember,
        final long leadershipTermId,
        final long position)
    {
        for (final ClusterMember member : members)
        {
            // 先清零: 这轮关停的确认必须重新收集, 不能让上一轮遗留的标志使 canTerminate 提前放行
            member.hasTerminated(false);

            if (member != thisMember)
            {
                // 发送失败只记事件不中止: 该成员可能已经宕了, 超时兜底会保证关停仍能推进
                if (!consensusPublisher.terminationPosition(member.publication(), leadershipTermId, position))
                {
                    errorHandler.onError(new ClusterEvent(
                        "failed to send termination position to member=" + member.id(), AeronException.Category.WARN));
                }
            }
        }
    }
}
