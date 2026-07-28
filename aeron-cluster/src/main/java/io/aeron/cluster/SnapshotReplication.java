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
import io.aeron.archive.codecs.RecordingSignal;
import org.agrona.CloseHelper;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 在 {@link MultipleRecordingReplication} 之上包一层<b>快照语义</b>: 把一组
 * {@link RecordingLog.Snapshot} 从源集群的 Archive 拉到本地. 由 {@code ClusterBackupAgent} 使用,
 * 是备份节点建立初始状态的手段.
 * <p>
 * 本类自己不做复制, 全部委托给内部的 MultipleRecordingReplication; 它增加的是<b>元数据的换算</b>:
 * 复制只搬录制内容, 而 Snapshot 条目里除 recordingId 外还有 leadershipTermId、logPosition、
 * serviceId 等——这些必须原样保留, 只把 recordingId 换成本地新分配的那个
 * （见 {@link #retrievedSnapshot}）. 否则本地 recording log 里的条目会指向源集群的 id, 恢复时必然错位.
 * <p>
 * 一次快照是<b>一组</b>录制（共识模块 + 每个服务各一份, 见 {@link RecordingLog} 类注释）,
 * 因此这里天然是多份复制, 也就用得上 MultipleRecordingReplication 的串行队列.
 */
class SnapshotReplication implements AutoCloseable
{
    private final ArrayList<RecordingLog.Snapshot> snapshotsPending = new ArrayList<>();
    private final MultipleRecordingReplication multipleRecordingReplication;

    SnapshotReplication(
        final AeronArchive archive,
        final int srcControlStreamId,
        final String srcControlChannel,
        final String replicationChannel)
    {
        this(
            archive,
            srcControlStreamId,
            srcControlChannel,
            replicationChannel,
            TimeUnit.SECONDS.toNanos(10),
            TimeUnit.SECONDS.toNanos(1));
    }

    SnapshotReplication(
        final AeronArchive archive,
        final int srcControlStreamId,
        final String srcControlChannel,
        final String replicationChannel,
        final long replicationProgressTimeoutNs,
        final long replicationProgressIntervalNs)
    {
        multipleRecordingReplication = MultipleRecordingReplication.newInstance(
            archive,
            srcControlStreamId,
            srcControlChannel,
            replicationChannel,
            replicationProgressTimeoutNs,
            replicationProgressIntervalNs);
    }

    void addSnapshot(final RecordingLog.Snapshot snapshot)
    {
        snapshotsPending.add(snapshot);
        multipleRecordingReplication.addRecording(snapshot.recordingId(), Aeron.NULL_VALUE, Aeron.NULL_VALUE);
    }

    int poll(final long nowNs)
    {
        return multipleRecordingReplication.poll(nowNs);
    }

    void onSignal(final long correlationId, final long recordingId, final long position, final RecordingSignal signal)
    {
        multipleRecordingReplication.onSignal(correlationId, recordingId, position, signal);
    }

    long currentReplicationId()
    {
        return multipleRecordingReplication.currentReplicationId();
    }

    boolean isComplete()
    {
        return multipleRecordingReplication.isComplete();
    }

    List<RecordingLog.Snapshot> snapshotsRetrieved()
    {
        final ArrayList<RecordingLog.Snapshot> snapshots = new ArrayList<>();
        for (int i = 0, n = snapshotsPending.size(); i < n; i++)
        {
            final RecordingLog.Snapshot pendingSnapshot = snapshotsPending.get(i);
            final long dstRecordingId = multipleRecordingReplication.completedDstRecordingId(
                pendingSnapshot.recordingId());
            snapshots.add(retrievedSnapshot(pendingSnapshot, dstRecordingId));
        }

        return snapshots;
    }

    RecordingLog.Snapshot currentSnapshot()
    {
        final long currentSrcRecordingId = multipleRecordingReplication.currentSrcRecordingId();
        if (Aeron.NULL_VALUE == currentSrcRecordingId)
        {
            return null;
        }

        for (int i = 0, n = snapshotsPending.size(); i < n; i++)
        {
            final RecordingLog.Snapshot snapshot = snapshotsPending.get(i);
            if (snapshot.recordingId() == currentSrcRecordingId)
            {
                return snapshot;
            }
        }

        return null;
    }

    static RecordingLog.Snapshot retrievedSnapshot(final RecordingLog.Snapshot pending, final long recordingId)
    {
        return new RecordingLog.Snapshot(
            recordingId,
            pending.leadershipTermId(),
            pending.termBaseLogPosition(),
            pending.logPosition(),
            pending.timestamp(),
            pending.serviceId());
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        CloseHelper.close(multipleRecordingReplication);
    }
}
