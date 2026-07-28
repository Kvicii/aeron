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

import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ReplicationParams;
import io.aeron.archive.codecs.RecordingSignal;
import io.aeron.archive.status.RecordingPos;
import io.aeron.cluster.client.ClusterException;
import io.aeron.exceptions.AeronException;
import org.agrona.concurrent.status.CountersReader;

import static io.aeron.Aeron.NULL_VALUE;
import static io.aeron.archive.client.AeronArchive.NULL_POSITION;
import static org.agrona.concurrent.status.CountersReader.NULL_COUNTER_ID;

/**
 * 一次 <b>Archive 录制复制</b>的过程对象: 把源 Archive（通常是 leader）上的某段录制拉到本地 Archive.
 * <p>
 * 这是 Aeron Cluster 与 Raft 论文最大的实现差异所在. 论文里 leader 用 AppendEntries 逐条<b>推</b>日志,
 * 冲突时反复回退探测直到找到共同前缀; Aeron 则让落后的 follower <b>主动拉</b>——
 * 日志本来就是 Archive 里的一段录制, 复制它就是 Archive 现成的能力, 共识层几乎不用写代码.
 * 由 {@link Election} 在 {@link ElectionState#FOLLOWER_LOG_REPLICATION} 状态创建与驱动.
 * <p>
 * 复制在 Archive 侧<b>异步</b>进行, 本类只是它的观察者与看门狗, 两条信息来源:
 * <ul>
 *     <li><b>信号</b>（{@link #onSignal}）: Archive 推来的状态变迁, 由此得知 recordingId、
 *     最终位置与是否结束;</li>
 *     <li><b>位置计数器</b>（{@link #pollDstRecordingPosition}）: 本地录制进度的共享内存计数器,
 *     用于在两次信号之间观察"还在不在动".</li>
 * </ul>
 * <p>
 * 三个完成标志含义不同, 别混: {@code hasSynced} 表示源与目标已完全同步,
 * {@code hasReplicationEnded} 表示复制会话结束, {@code hasStopped} 表示目标录制已停止并给出最终位置.
 * 调用方要的是"拉完且落定", 故 {@link Election} 判完成时用的是
 * {@code hasReplicationEnded() && hasStopped()} 二者并且.
 */
final class RecordingReplication implements AutoCloseable
{
    private final long replicationId;
    private final long stopPosition;
    private final long progressCheckTimeoutNs;
    private final long progressCheckIntervalNs;
    private final String srcArchiveChannel;

    private int recordingPositionCounterId = NULL_COUNTER_ID;
    private long recordingId = NULL_VALUE;
    private long position = NULL_POSITION;

    // 两条独立的时限, 别混: progressDeadlineNs 是"多久没进展就判失败"(超时),
    // progressCheckDeadlineNs 是"多久查一次进展"(采样间隔). 每次观察到进展就把前者往后推,
    // 于是只要还在拉数据就永不超时, 真卡住了才在一个 timeout 后失败.
    private long progressDeadlineNs;
    private long progressCheckDeadlineNs;
    private final AeronArchive archive;
    private RecordingSignal lastRecordingSignal = RecordingSignal.NULL_VAL;

    // 三个标志对应三个不同的 Archive 信号, 语义不重合, 见类注释.
    private boolean hasReplicationEnded = false;
    private boolean hasSynced = false;
    private boolean hasStopped = false;

    RecordingReplication(
        final AeronArchive archive,
        final long srcRecordingId,
        final String srcArchiveChannel,
        final int srcControlStreamId,
        final ReplicationParams replicationParams,
        final long progressCheckTimeoutNs,
        final long progressCheckIntervalNs,
        final long nowNs)
    {
        this.archive = archive;
        this.stopPosition = replicationParams.stopPosition();
        this.progressCheckTimeoutNs = progressCheckTimeoutNs;
        this.progressCheckIntervalNs = progressCheckIntervalNs;
        this.progressDeadlineNs = nowNs + progressCheckTimeoutNs;
        this.progressCheckDeadlineNs = nowNs + progressCheckIntervalNs;
        this.srcArchiveChannel = srcArchiveChannel;

        replicationId = archive.replicate(
            srcRecordingId,
            srcControlStreamId,
            srcArchiveChannel,
            replicationParams);
    }

    // 看门狗轮询: 本身不搬运数据(那是 Archive 的事), 只负责发现"卡住了"
    int poll(final long nowNs)
    {
        int workCount = 0;

        if (hasReplicationEnded)
        {
            return workCount;
        }

        try
        {
            // 到采样点读一次目标录制位置, 有前进就续期超时 —— 于是只要还在拉就永不超时
            if (nowNs >= progressCheckDeadlineNs)
            {
                progressCheckDeadlineNs = nowNs + progressCheckIntervalNs;
                if (pollDstRecordingPosition())
                {
                    progressDeadlineNs = nowNs + progressCheckTimeoutNs;
                }
                workCount++;
            }

            if (nowNs >= progressDeadlineNs)
            {
                // "拉不动": 源不可达或网络问题, 可重试故降为 WARN
                if (NULL_POSITION == stopPosition || position < stopPosition)
                {
                    throw new ClusterException("log replication has not progressed", AeronException.Category.WARN);
                }
                else
                {
                    // "停不下来": 位置已到却迟迟不结束, Archive 状态异常, 更严重
                    throw new ClusterException("log replication failed to stop");
                }
            }

            return workCount;
        }
        catch (final ClusterException ex)
        {
            // 任何异常都先停掉 Archive 侧的复制会话再上抛, 否则会残留一个无人认领的复制任务
            try
            {
                close();
            }
            catch (final ClusterException ex1)
            {
                ex.addSuppressed(ex1);
            }

            throw ex;
        }
    }

    long replicationId()
    {
        return replicationId;
    }

    long position()
    {
        return position;
    }

    long recordingId()
    {
        return recordingId;
    }

    boolean hasReplicationEnded()
    {
        return hasReplicationEnded;
    }

    boolean hasSynced()
    {
        return hasSynced;
    }

    boolean hasStopped()
    {
        return hasStopped;
    }

    /**
     * {@inheritDoc}
     */
    // 幂等关闭
    public void close()
    {
        if (!hasReplicationEnded)
        {
            try
            {
                // 先置标志再停: 否则"停止失败抛异常"会让本对象停在可重入状态, 反复 close 反复失败.
                // 用 try 版是因为复制可能已自行结束, 那不算错误
                hasReplicationEnded = true;
                archive.tryStopReplication(replicationId);
            }
            catch (final Exception ex)
            {
                throw new ClusterException("failed to stop log replication", ex, AeronException.Category.WARN);
            }
        }
    }

    // Archive 复制状态机的信号回调, 由 ConsensusModuleAgent 轮询 Archive 事件后转发
    void onSignal(final long correlationId, final long recordingId, final long position, final RecordingSignal signal)
    {
        // 先认领: 同一 Archive 上可能并存多个复制任务, 不是自己的一律不理
        if (correlationId == replicationId)
        {
            // 目标录制已建立/续写, 此时才拿得到 recordingId 去查位置计数器 ——
            // 这也是 pollDstRecordingPosition 在此之前无从下手的原因
            if (RecordingSignal.EXTEND == signal)
            {
                final CountersReader counters = archive.context().aeron().countersReader();
                recordingPositionCounterId =
                    RecordingPos.findCounterIdByRecording(counters, recordingId, archive.archiveId());
            }
            else if (RecordingSignal.SYNC == signal)
            {
                hasSynced = true;  // 源与目标已完全同步
            }
            else if (RecordingSignal.REPLICATE_END == signal)
            {
                hasReplicationEnded = true;  // 复制会话结束(不代表成功)
            }
            else if (RecordingSignal.STOP == signal)
            {
                // 目标录制停止, 带来**最终位置**, 故单独再取一次
                if (NULL_POSITION != position)
                {
                    this.position = position;
                }
                hasStopped = true;
            }
            else if (RecordingSignal.DELETE == signal)
            {
                // 源录制在复制途中被删, 无法恢复
                throw new ClusterException("recording was deleted during replication: " + this);
            }

            this.lastRecordingSignal = signal;

            // 多数信号都捎带这两个值, 集中更新省去逐分支重复
            if (NULL_VALUE != recordingId)
            {
                this.recordingId = recordingId;
            }

            if (NULL_POSITION != position)
            {
                this.position = position;
            }
        }
    }

    // 读本地录制进度的共享内存计数器, 有前进则返回 true(供 poll 续期超时).
    // 计数器 id 要等 EXTEND 才知道, 故此前恒返回 false —— 建连慢也算"无进展", 由同一 timeout 覆盖
    private boolean pollDstRecordingPosition()
    {
        if (NULL_COUNTER_ID != recordingPositionCounterId)
        {
            final CountersReader counters = archive.context().aeron().countersReader();
            final long recordingPosition = counters.getCounterValue(recordingPositionCounterId);

            // isActive 校验不可省: 计数器 id 会被 Archive 回收复用,
            // 不校验就可能读到另一份录制的位置而误判有进展
            if (RecordingPos.isActive(counters, recordingPositionCounterId, recordingId) &&
                recordingPosition > position)
            {
                position = recordingPosition;
                return true;
            }
        }

        return false;
    }

    String srcArchiveChannel()
    {
        return srcArchiveChannel;
    }

    public String toString()
    {
        return "RecordingReplication{" +
            "replicationId=" + replicationId +
            ", stopPosition=" + stopPosition +
            ", progressCheckTimeoutNs=" + progressCheckTimeoutNs +
            ", progressCheckIntervalNs=" + progressCheckIntervalNs +
            ", recordingPositionCounterId=" + recordingPositionCounterId +
            ", recordingId=" + recordingId +
            ", position=" + position +
            ", progressDeadlineNs=" + progressDeadlineNs +
            ", progressCheckDeadlineNs=" + progressCheckDeadlineNs +
            ", lastRecordingSignal=" + lastRecordingSignal +
            ", hasReplicationEnded=" + hasReplicationEnded +
            ", hasSynced=" + hasSynced +
            ", hasStopped=" + hasStopped +
            '}';
    }
}
