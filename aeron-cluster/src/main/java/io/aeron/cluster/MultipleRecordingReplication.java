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
import io.aeron.archive.client.ReplicationParams;
import io.aeron.archive.codecs.RecordingSignal;
import org.agrona.CloseHelper;
import org.agrona.collections.Long2LongHashMap;

import java.util.ArrayList;

/**
 * 把多份 recording <b>逐个串行</b>复制过来, 是 {@link RecordingReplication}（单份复制）之上的编排层.
 * <p>
 * 串行而非并行是刻意的: 复制走的是 Archive 之间的网络传输, 并发拉多份只会互相抢带宽,
 * 总时长不变却让每一份都变慢, 且失败重试的粒度更难控制.
 * {@code recordingCursor} 就是这个串行队列的游标, 每完成一份加一.
 * <p>
 * 完成的判据是 {@code hasSynced} 而非 {@code hasReplicationEnded}: 后者只表示复制会话结束,
 * 可能是超时或出错; <b>只有 synced 才说明源与目标真正一致</b>. 未 synced 时不推进游标,
 * 而是就地重建 {@link RecordingReplication} 重试同一份 —— 这是本类的重试机制.
 * <p>
 * {@code recordingsCompleted} 记 srcRecordingId 到 dstRecordingId 的映射: 复制到本地后
 * recordingId 会变（本地 Archive 自行分配）, 调用方要靠这张表把"源那边的第几份"
 * 换算成"我本地的第几份".
 * <p>
 * 两个使用方: {@link SnapshotReplication}（备份节点拉快照）与
 * {@link StandbySnapshotReplicator}（standby 节点拉快照）.
 */
final class MultipleRecordingReplication implements AutoCloseable
{
    private final AeronArchive archive;
    private final int srcControlStreamId;
    private final String srcControlChannel;
    private final String replicationChannel;
    private final String srcResponseChannel;
    private final ArrayList<RecordingInfo> recordingsPending = new ArrayList<>();
    private final Long2LongHashMap recordingsCompleted = new Long2LongHashMap(Aeron.NULL_VALUE);
    private final long progressTimeoutNs;
    private final long progressIntervalNs;
    private int recordingCursor = 0;
    private RecordingReplication recordingReplication = null;
    private EventListener eventListener = null;

    private MultipleRecordingReplication(
        final AeronArchive archive,
        final int srcControlStreamId,
        final String srcControlChannel,
        final String replicationChannel,
        final String srcResponseChannel,
        final long replicationProgressTimeoutNs,
        final long replicationProgressIntervalNs)
    {
        this.archive = archive;
        this.srcControlStreamId = srcControlStreamId;
        this.srcControlChannel = srcControlChannel;
        this.replicationChannel = replicationChannel;
        this.srcResponseChannel = srcResponseChannel;
        this.progressTimeoutNs = replicationProgressTimeoutNs;
        this.progressIntervalNs = replicationProgressIntervalNs;
    }

    static MultipleRecordingReplication newInstance(
        final AeronArchive archive,
        final int srcControlStreamId,
        final String srcControlChannel,
        final String replicationChannel,
        final long replicationProgressTimeoutNs,
        final long replicationProgressIntervalNs)
    {
        return new MultipleRecordingReplication(
            archive,
            srcControlStreamId,
            srcControlChannel,
            replicationChannel,
            null,
            replicationProgressTimeoutNs,
            replicationProgressIntervalNs);
    }

    static MultipleRecordingReplication newInstance(
        final AeronArchive archive,
        final int srcControlStreamId,
        final String srcControlChannel,
        final String replicationChannel,
        final String srcResponseChannel,
        final long replicationProgressTimeoutNs,
        final long replicationProgressIntervalNs)
    {
        return new MultipleRecordingReplication(
            archive,
            srcControlStreamId,
            srcControlChannel,
            replicationChannel,
            srcResponseChannel,
            replicationProgressTimeoutNs,
            replicationProgressIntervalNs);
    }

    void addRecording(final long srcRecordingId, final long dstRecordingId, final long stopPosition)
    {
        recordingsPending.add(new RecordingInfo(srcRecordingId, dstRecordingId, stopPosition));
    }

    // 串行推进: 无在途复制则起一个, 有则 poll 它
    int poll(final long nowNs)
    {
        if (isComplete())
        {
            return 0;
        }

        int workDone = 0;

        if (null == recordingReplication)
        {
            replicateCurrentSnapshot(nowNs);
            workDone++;
        }
        else
        {
            recordingReplication.poll(nowNs);
            if (recordingReplication.hasReplicationEnded())
            {
                final RecordingInfo pending = recordingsPending.get(recordingCursor);

                onReplicationEnded(
                    srcControlChannel,
                    pending.srcRecordingId,
                    recordingReplication.recordingId(),
                    recordingReplication.position(),
                    recordingReplication.hasSynced());

                // 判据是 synced 而非 ended: 后者只表示会话结束, 可能是超时或出错
                if (recordingReplication.hasSynced())
                {
                    // 记下 src -> dst 的 id 映射(本地 Archive 会另行分配 id)并推进游标
                    recordingsCompleted.put(pending.srcRecordingId, recordingReplication.recordingId());
                    recordingCursor++;

                    final RecordingReplication replication = recordingReplication;
                    recordingReplication = null;
                    CloseHelper.close(replication);
                }
                else
                {
                    // 这一份没拉完整: **原地重建重试同一份**, 游标不动
                    final RecordingReplication replication = recordingReplication;
                    recordingReplication = null;
                    CloseHelper.close(replication);

                    replicateCurrentSnapshot(nowNs);
                }

                workDone++;
            }
        }

        return workDone;
    }

    long completedDstRecordingId(final long srcRecordingId)
    {
        return recordingsCompleted.get(srcRecordingId);
    }

    void onSignal(final long correlationId, final long recordingId, final long position, final RecordingSignal signal)
    {
        if (null != recordingReplication)
        {
            recordingReplication.onSignal(correlationId, recordingId, position, signal);
        }
    }

    long currentReplicationId()
    {
        return null != recordingReplication ? recordingReplication.replicationId() : Aeron.NULL_VALUE;
    }

    long currentSrcRecordingId()
    {
        if (0 <= recordingCursor && recordingCursor < recordingsPending.size())
        {
            final RecordingInfo recordingInfo = recordingsPending.get(recordingCursor);
            return recordingInfo.srcRecordingId;
        }

        return Aeron.NULL_VALUE;
    }

    boolean isComplete()
    {
        return recordingCursor >= recordingsPending.size();
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        CloseHelper.close(recordingReplication);
        recordingReplication = null;
    }

    private void replicateCurrentSnapshot(final long nowNs)
    {
        final RecordingInfo recordingInfo = recordingsPending.get(recordingCursor);
        final ReplicationParams replicationParams = new ReplicationParams()
            .dstRecordingId(recordingInfo.dstRecordingId)
            .stopPosition(recordingInfo.stopPosition)
            .replicationChannel(replicationChannel)
            .srcResponseChannel(srcResponseChannel)
            .replicationSessionId((int)archive.context().aeron().nextCorrelationId());

        recordingReplication = new RecordingReplication(
            archive,
            recordingInfo.srcRecordingId,
            srcControlChannel,
            srcControlStreamId,
            replicationParams,
            progressTimeoutNs,
            progressIntervalNs,
            nowNs);
    }

    static final class RecordingInfo
    {
        private final long srcRecordingId;
        private final long dstRecordingId;
        private final long stopPosition;

        private RecordingInfo(final long srcRecordingId, final long dstRecordingId, final long stopPosition)
        {
            this.srcRecordingId = srcRecordingId;
            this.dstRecordingId = dstRecordingId;
            this.stopPosition = stopPosition;
        }
    }

    private void onReplicationEnded(
        final String srcArchiveControlChannel,
        final long srcRecordingId,
        final long dstRecordingId,
        final long position,
        final boolean hasSynced)
    {
        if (null != eventListener)
        {
            eventListener.onReplicationEnded(
                srcArchiveControlChannel, srcRecordingId, dstRecordingId, position, hasSynced);
        }
    }

    void setEventListener(final EventListener eventListener)
    {
        this.eventListener = eventListener;
    }

    interface EventListener
    {
        void onReplicationEnded(
            String controlUri,
            long srcRecordingId,
            long dstRecordingId,
            long position,
            boolean hasSynced);
    }
}
