/*
 * Copyright 2026 Adaptive Financial Consulting Limited.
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
import io.aeron.archive.client.ArchiveException;
import org.agrona.CloseHelper;
import org.agrona.collections.LongArrayList;
import org.agrona.collections.LongHashSet;

/**
 * Cross-checks the recording log's snapshot entries against what the archive actually holds.
 * <p>
 * recording.log 与 Archive 的<b>一致性校验器</b>,由 {@code validate-recording-log} 命令(NodeControl toggle)
 * 触发运行中节点执行。排障场景:recording.log 里登记了某份快照的 recordingId,但 Archive 里那份录制
 * 已被删除/损坏——这种"账实不符"会让恢复时找不到快照而失败。
 * <p>
 * 做法:逐个拿 recording.log 里有效快照条目的 recordingId 去问 Archive(`getStartPosition`),
 * 报 {@code UNKNOWN_RECORDING} 的收进 {@code unknownRecordingIds};扫完后把这些条目
 * <b>就地作废</b>({@code invalidateEntry}),使恢复时自动回退到更早的可用快照。
 * <p>
 * 分多次 {@link #poll()} 完成,每轮只查一份,避免长时间占住共识线程(它跑在节点的慢路径上)。
 */
class RecordingLogValidator implements AutoCloseable
{
    private final int memberId;
    private final AeronArchive archive;
    private final RecordingLog recordingLog;
    private final LongHashSet unknownRecordingIds;

    private boolean isComplete = false;
    private LongArrayList recordingIds;

    RecordingLogValidator(
        final int memberId,
        final AeronArchive archive,
        final RecordingLog recordingLog)
    {
        this.memberId = memberId;
        this.archive = archive;
        this.recordingLog = recordingLog;
        this.unknownRecordingIds = new LongHashSet();
    }

    static RecordingLogValidator newInstance(
        final int memberId,
        final AeronArchive.Context archiveCtx,
        final RecordingLog recordingLog)
    {
        final AeronArchive archive = AeronArchive.connect(archiveCtx.clone().errorHandler(null));
        return new RecordingLogValidator(
            memberId,
            archive,
            recordingLog);
    }

    int poll()
    {
        if (null == recordingIds)
        {
            recordingIds = new LongArrayList();

            for (final RecordingLog.Entry entry : recordingLog.entries())
            {
                if (RecordingLog.ENTRY_TYPE_SNAPSHOT == entry.type && entry.isValid)
                {
                    recordingIds.addLong(entry.recordingId);
                }
            }
        }

        // 第一阶段: 每轮取一份, 问 Archive 它在不在. getStartPosition 抛 UNKNOWN_RECORDING 即"账实不符"
        if (!recordingIds.isEmpty())
        {
            final long recordingId = recordingIds.removeAt(recordingIds.size() - 1);

            try
            {
                archive.getStartPosition(recordingId);
            }
            catch (final ArchiveException archiveException)
            {
                if (archiveException.errorCode() == ArchiveException.UNKNOWN_RECORDING)
                {
                    unknownRecordingIds.add(recordingId);
                }
            }
        }
        // 第二阶段(全部查完后一次性): 把 Archive 里查无此录的快照条目作废, 恢复时自动退回上一份
        else
        {
            for (final RecordingLog.Entry entry : recordingLog.entries())
            {
                if (RecordingLog.ENTRY_TYPE_SNAPSHOT == entry.type &&
                    entry.isValid &&
                    unknownRecordingIds.contains(entry.recordingId))
                {
                    recordingLog.invalidateEntry(entry.entryIndex);

                    logSnapshotEntryInvalidation(
                        memberId, entry.entryIndex, entry.recordingId, entry.logPosition, entry.serviceId);
                }
            }

            isComplete = true;
        }

        return 1;
    }

    boolean isComplete()
    {
        return isComplete;
    }

    public void close()
    {
        CloseHelper.quietClose(archive);
    }

    private static void logSnapshotEntryInvalidation(
        final int memberId,
        final int entryIndex,
        final long recordingId,
        final long logPosition,
        final int serviceId)
    {
    }
}
