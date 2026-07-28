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
import io.aeron.archive.status.RecordingPos;
import io.aeron.cluster.client.ClusterException;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.LangUtil;
import org.agrona.Strings;
import org.agrona.collections.IntArrayList;
import org.agrona.collections.Long2LongHashMap;
import org.agrona.collections.MutableReference;
import org.agrona.collections.Object2ObjectHashMap;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.*;

import static io.aeron.Aeron.NULL_VALUE;
import static io.aeron.archive.client.AeronArchive.NULL_POSITION;
import static io.aeron.cluster.ConsensusModule.Configuration.SERVICE_ID;
import static java.lang.Math.max;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.nio.file.StandardOpenOption.*;
import static org.agrona.BitUtil.*;

/**
 * A log of recordings which make up the history of a Raft log across leadership terms. Entries are in order.
 * <p>
 * The log is made up of entries of leadership terms or snapshots to roll up state as of a log position within a
 * leadership term.
 * <p>
 * The latest state is made up of the latest snapshot followed by any leadership log which follows. It is possible
 * that a snapshot is taken midterm and therefore the latest state is the snapshot plus the log of messages which
 * got appended to the log after the snapshot was taken.
 * <p>
 * Record layout as follows:
 * <pre>
 *   0                   1                   2                   3
 *   0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
 *  +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 *  |                        Recording ID                           |
 *  |                                                               |
 *  +---------------------------------------------------------------+
 *  |                     Leadership Term ID                        |
 *  |                                                               |
 *  +---------------------------------------------------------------+
 *  |              Log Position at beginning of term                |
 *  |                                                               |
 *  +---------------------------------------------------------------+
 *  |        Log Position when entry was created or committed       |
 *  |                                                               |
 *  +---------------------------------------------------------------+
 *  |               Timestamp when entry was created                |
 *  |                                                               |
 *  +---------------------------------------------------------------+
 *  |                  Service ID when a Snapshot                   |
 *  +---------------------------------------------------------------+
 *  |R|               Entry Type (Log or Snapshot)                  |
 *  +---------------------------------------------------------------+
 *  |                 Archive Endpoint (length)                     |
 *  +---------------------------------------------------------------+
 *  |                 Archive Endpoint (length)                     |
 *  |                    Archive Endpoint                         ...
 *  ...                     (variable)                              |
 *  +---------------------------------------------------------------+
 *  |                                                               |
 *  |                                                              ...
 * ...                Repeats to the end of the log                 |
 *  |                                                               |
 *  +---------------------------------------------------------------+
 * </pre>
 * <p>The reserved bit on the entry type indicates whether the entry was marked invalid.</p>
 * <p>
 * 集群的<b>持久化元数据目录</b>, 落地为集群目录下的 {@code recording.log} 文件.
 * 它本身<em>不存日志内容</em>——真正的 Raft 日志条目由 Archive 录制成 recording,
 * 这里只记"第 N 个任期的日志录在哪个 recordingId 上"和"某个位置上打过快照".
 * 这就是 Aeron Cluster 复用 Archive 做日志持久化、自身几乎不写存储代码的关键.
 * <p>
 * 两类条目:
 * <ul>
 *     <li>{@link #ENTRY_TYPE_TERM}: 一个任期的日志录制. 关键是区分两个位置——
 *     {@code termBaseLogPosition} 是该任期<b>起点</b>的全局日志位置（上一任期结束处）,
 *     {@code logPosition} 是该任期<b>终点</b>的位置; 任期还在进行时终点为
 *     {@link Aeron#NULL_VALUE}, 直到下一任期开始才由 {@link #commitLogPosition} 补写.
 *     因此"最后一条 TERM 条目的 logPosition 为 NULL"是正常状态, 表示该任期未封口.</li>
 *     <li>{@link #ENTRY_TYPE_SNAPSHOT}: 某个日志位置上的状态快照. 一次快照会写
 *     <b>一组</b>条目: 共识模块自己一条（serviceId = {@link ConsensusModule.Configuration#SERVICE_ID}, 即 -1）,
 *     外加每个服务各一条; 整组共享同一 leadershipTermId 与 logPosition, 缺一不可用
 *     （{@link #addSnapshots} 会校验完整性）. 另有 {@link #ENTRY_TYPE_STANDBY_SNAPSHOT}
 *     表示快照存在<em>别的机器</em>的 Archive 上, 故额外带 archiveEndpoint.</li>
 * </ul>
 * <p>
 * 恢复时的"最新状态" = 最近一份完整快照 + 快照之后追加的日志尾巴, 由
 * {@link #createRecoveryPlan} 组装成 {@link RecoveryPlan}.
 * <p>
 * 条目<b>只追加不删除</b>: 需要作废时把类型字段的最高位（{@link #ENTRY_TYPE_INVALID_FLAG}）置 1
 * 原地改写 4 字节即可（见 {@link #invalidateEntry}）, 既保留了审计痕迹, 又避免了重写整个文件.
 * 每条记录按 64 字节对齐, 保证原地改写落在单个缓存行内且不跨扇区.
 */
public final class RecordingLog implements AutoCloseable
{
    /**
     * Representation of the entry in the {@link RecordingLog}.
     */
    public static final class Entry
    {
        /**
         * Identity of the recording in the archive.
         */
        public final long recordingId;

        /**
         * Identity of the leadership term.
         */
        public final long leadershipTermId;

        /**
         * The log position at the base of the leadership term.
         * <p>
         * 任期起点的全局日志位置, 等于上一任期的终点. 注意是全局位置而非任期内偏移.
         */
        public final long termBaseLogPosition;

        /**
         * Position the log has reached for the entry.
         * <p>
         * TERM 条目为任期终点位置, 任期尚未结束时为 {@link Aeron#NULL_VALUE}（待 commitLogPosition 补写）;
         * SNAPSHOT 条目为打快照时刻的日志位置, 一次快照的整组条目此值相同, 是分组的依据.
         */
        public final long logPosition;

        /**
         * Timestamp for the cluster clock in the time units configured for the cluster.
         */
        public final long timestamp;

        /**
         * Identity of the service associated with the entry.
         */
        public final int serviceId;

        /**
         * Type, or classification, of the entry, e.g. {@link #ENTRY_TYPE_TERM} or {@link #ENTRY_TYPE_SNAPSHOT}.
         */
        public final int type;

        /**
         * Index of the entry in the recording log.
         */
        public final int entryIndex;

        /**
         * Flag to indicate if the entry is invalid and thus should be ignored.
         */
        public final boolean isValid;

        /**
         * Endpoint for an archive where a remote snapshot is located.
         */
        public final String archiveEndpoint;

        private long position;

        /**
         * A new entry in the recording log.
         *
         * @param recordingId         of the entry in an archive.
         * @param leadershipTermId    of this entry.
         * @param termBaseLogPosition position of the log over leadership terms at the beginning of this term.
         * @param logPosition         position reached when the entry was created
         * @param timestamp           of this entry.
         * @param serviceId           service id for snapshot.
         * @param type                of the entry as a log of a term or a snapshot.
         * @param archiveEndpoint     archive where the snapshot is located, if
         *                            <code>entryType == ENTRY_TYPE_STANDBY_SNAPSHOT</code>.
         * @param isValid             indicates if the entry is valid, {@link RecordingLog#invalidateEntry(int)}
         *                            marks it invalid.
         * @param position            of the entry on disk.
         * @param entryIndex          of the entry on disk.
         * @throws ClusterException if <code>entryType == ENTRY_TYPE_STANDBY_SNAPSHOT</code> and <code>endpoint</code>
         *                          is null or empty.
         */
        public Entry(
            final long recordingId,
            final long leadershipTermId,
            final long termBaseLogPosition,
            final long logPosition,
            final long timestamp,
            final int serviceId,
            final int type,
            final String archiveEndpoint,
            final boolean isValid,
            final long position,
            final int entryIndex)
        {
            this.recordingId = recordingId;
            this.leadershipTermId = leadershipTermId;
            this.termBaseLogPosition = termBaseLogPosition;
            this.logPosition = logPosition;
            this.timestamp = timestamp;
            this.serviceId = serviceId;
            this.type = type;
            this.archiveEndpoint = archiveEndpoint;
            this.position = position;
            this.entryIndex = entryIndex;
            this.isValid = isValid;

            if (ENTRY_TYPE_STANDBY_SNAPSHOT == type && Strings.isEmpty(archiveEndpoint))
            {
                throw new ClusterException("Remote snapshots must has a valid endpoint");
            }
        }

        Entry(
            final long recordingId,
            final long leadershipTermId,
            final long termBaseLogPosition,
            final long logPosition,
            final long timestamp,
            final int serviceId,
            final int type,
            final String archiveEndpoint,
            final boolean isValid,
            final int entryIndex)
        {
            this(
                recordingId,
                leadershipTermId,
                termBaseLogPosition,
                logPosition,
                timestamp,
                serviceId,
                type,
                archiveEndpoint,
                isValid,
                NULL_VALUE,
                entryIndex);
        }

        /**
         * Binary length of the serialised entry including alignment.
         *
         * @return length of this entry.
         */
        public int length()
        {
            final int unalignedLength = ENTRY_TYPE_STANDBY_SNAPSHOT == type ?
                (ENDPOINT_OFFSET + SIZE_OF_INT + archiveEndpoint.length()) : ENDPOINT_OFFSET;

            return align(unalignedLength, RECORD_ALIGNMENT);
        }

        private void position(final long position)
        {
            this.position = position;
        }

        Entry invalidate()
        {
            return new Entry(
                recordingId,
                leadershipTermId,
                termBaseLogPosition,
                logPosition,
                timestamp,
                serviceId,
                type,
                archiveEndpoint,
                false,
                position,
                entryIndex);
        }

        Entry logPosition(final long logPosition)
        {
            return new Entry(
                recordingId,
                leadershipTermId,
                termBaseLogPosition,
                logPosition,
                timestamp,
                serviceId,
                type,
                archiveEndpoint,
                isValid,
                position,
                entryIndex);
        }

        long serviceId()
        {
            return serviceId;
        }

        /**
         * {@inheritDoc}
         */
        public boolean equals(final Object o)
        {
            if (this == o)
            {
                return true;
            }

            if (o == null || getClass() != o.getClass())
            {
                return false;
            }

            final Entry entry = (Entry)o;

            return recordingId == entry.recordingId &&
                leadershipTermId == entry.leadershipTermId &&
                termBaseLogPosition == entry.termBaseLogPosition &&
                logPosition == entry.logPosition &&
                timestamp == entry.timestamp &&
                serviceId == entry.serviceId &&
                type == entry.type &&
                entryIndex == entry.entryIndex &&
                isValid == entry.isValid;
        }

        /**
         * {@inheritDoc}
         */
        public int hashCode()
        {
            int result = Long.hashCode(recordingId);
            result = 31 * result + Long.hashCode(leadershipTermId);
            result = 31 * result + Long.hashCode(termBaseLogPosition);
            result = 31 * result + Long.hashCode(logPosition);
            result = 31 * result + Long.hashCode(timestamp);
            result = 31 * result + serviceId;
            result = 31 * result + type;
            result = 31 * result + entryIndex;
            result = 31 * result + (isValid ? 1 : 0);

            return result;
        }

        /**
         * {@inheritDoc}
         */
        public String toString()
        {
            final String archiveEndpointEntry = ENTRY_TYPE_STANDBY_SNAPSHOT == type ?
                ", archiveEndpoint=" + archiveEndpoint : "";

            return "Entry{" +
                "recordingId=" + recordingId +
                ", leadershipTermId=" + leadershipTermId +
                ", termBaseLogPosition=" + termBaseLogPosition +
                ", logPosition=" + logPosition +
                ", timestamp=" + timestamp +
                ", serviceId=" + serviceId +
                ", type=" + typeAsString(type) +
                ", isValid=" + isValid +
                ", entryIndex=" + entryIndex +
                archiveEndpointEntry +
                '}';
        }
    }

    /**
     * Representation of a snapshot entry in the {@link RecordingLog}.
     *
     * @param recordingId           identity of the recording in the archive for the snapshot.
     * @param leadershipTermId      identity of the leadership term.
     * @param termBaseLogPosition   the log position as the base of the leadership term.
     * @param logPosition           that the log has reached for the snapshot.
     * @param timestamp             that the cluster clock was as at the point of the snapshot (in configured units).
     * @param serviceId             identity of the service taking the snapshot
     *                              ({@link ConsensusModule.Configuration#SERVICE_ID} is used for the consensus module's
     *                              entry.
     */
    public record Snapshot(
        long recordingId,
        long leadershipTermId,
        long termBaseLogPosition,
        long logPosition,
        long timestamp,
        int serviceId)
    {
    }

    /**
     * Representation of a log entry in the {@link RecordingLog}.
     *
     * @param recordingId           identity of the recording in the archive for the snapshot.
     * @param leadershipTermId      identity of the leadership term.
     * @param termBaseLogPosition   the log position as the base of the leadership term.
     * @param logPosition           that the log has reached for the snapshot.
     * @param startPosition         of the recording captured in the archive.
     * @param stopPosition          of the recording captured in the archive.
     * @param initialTermId         of the stream captured for the recording.
     * @param termBufferLength      of the stream captured for the recording.
     * @param mtuLength             of the stream captured for the recording.
     * @param sessionId             of the stream captured for the recording.
     */
    public record Log(
        long recordingId,
        long leadershipTermId,
        long termBaseLogPosition,
        long logPosition,
        long startPosition,
        long stopPosition,
        int initialTermId,
        int termBufferLength,
        int mtuLength,
        int sessionId)
    {
    }

    /**
     * The snapshots and steps to recover the state of a cluster.
     *
     * @param lastLeadershipTermId      the last, i.e. most recent, leadership term identity for the log.
     * @param lastTermBaseLogPosition   the last, i.e. most recent, leadership term base log position.
     * @param appendedLogPosition       the position reached for local appended log.
     * @param committedLogPosition      the position reached for the local appended log for which the commit position
     *                                  is known.
     * @param snapshots                 the most recent snapshots for the consensus module and services to accelerate
     *                                  recovery.
     * @param log                       the appended local log details.
     */
    public record RecoveryPlan(
        long lastLeadershipTermId,
        long lastTermBaseLogPosition,
        long appendedLogPosition,
        long committedLogPosition,
        ArrayList<Snapshot> snapshots,
        Log log)
    {
    }

    /**
     * Filename for the history of leadership log terms and snapshot recordings.
     */
    public static final String RECORDING_LOG_FILE_NAME = "recording.log";

    /**
     * The log entry is for a recording of messages within a leadership term to the log.
     */
    public static final int ENTRY_TYPE_TERM = 0;

    /**
     * The log entry is for a recording of a snapshot of state taken as of a position in the log.
     */
    public static final int ENTRY_TYPE_SNAPSHOT = 1;

    /**
     * The log entry is for a recording of a snapshot of state taken as of a position in the log on another machine.
     * Entries of this time should have an endpoint for an archive associated with them.
     */
    public static final int ENTRY_TYPE_STANDBY_SNAPSHOT = 2;

    /**
     * The flag used to determine if the entry has been marked with invalid.
     * <p>
     * 作废标记占类型字段的符号位: 置 1 即整个 int 变负, 因此读取时用
     * {@code type = entryType & ~ENTRY_TYPE_INVALID_FLAG} 还原真实类型,
     * 用 {@code (entryType & ENTRY_TYPE_INVALID_FLAG) == 0} 判有效（见 captureEntriesFromBuffer）.
     */
    public static final int ENTRY_TYPE_INVALID_FLAG = 1 << 31;

    /**
     * The offset at which the recording id for the entry is stored.
     */
    public static final int RECORDING_ID_OFFSET = 0;

    /**
     * The offset at which the leadership term id for the entry is stored.
     */
    public static final int LEADERSHIP_TERM_ID_OFFSET = RECORDING_ID_OFFSET + SIZE_OF_LONG;

    /**
     * The offset at which the log position as of the beginning of the term for the entry is stored.
     */
    public static final int TERM_BASE_LOG_POSITION_OFFSET = LEADERSHIP_TERM_ID_OFFSET + SIZE_OF_LONG;

    /**
     * The offset at which the log position is stored.
     */
    public static final int LOG_POSITION_OFFSET = TERM_BASE_LOG_POSITION_OFFSET + SIZE_OF_LONG;

    /**
     * The offset at which the timestamp for the entry is stored.
     */
    public static final int TIMESTAMP_OFFSET = LOG_POSITION_OFFSET + SIZE_OF_LONG;

    /**
     * The offset at which the service id is recorded.
     */
    public static final int SERVICE_ID_OFFSET = TIMESTAMP_OFFSET + SIZE_OF_LONG;

    /**
     * The offset at which the type of the entry is stored.
     */
    public static final int ENTRY_TYPE_OFFSET = SERVICE_ID_OFFSET + SIZE_OF_INT;

    /**
     * The offset at which the endpoint of the remote snapshot is held.
     */
    public static final int ENDPOINT_OFFSET = ENTRY_TYPE_OFFSET + SIZE_OF_INT;

    /**
     * Maximum possible entry length. Include the entry plus a variable length endpoint string.
     */
    public static final int MAX_ENTRY_LENGTH = 4096;

    static final int MAX_ENDPOINT_LENGTH = MAX_ENTRY_LENGTH - ENDPOINT_OFFSET - SIZE_OF_INT;

    private static final int RECORD_ALIGNMENT = 64;

    // 条目排序规则(决定了后续所有"倒着扫"的查找逻辑能否成立), 依次比较:
    //   1) leadershipTermId  2) termBaseLogPosition
    //   3) 类型: 同一任期内 TERM 排在 SNAPSHOT 之前(快照总是发生在任期开始之后)
    //   4) TERM 之间按写入顺序 entryIndex; SNAPSHOT 之间先按 logPosition
    //   5) 同一次快照的一组条目按 serviceId **倒序** —— serviceId 大的在前,
    //      共识模块(-1)最小故排在整组最后.
    // 第 5 条是关键: 正因为共识模块条目落在组尾, getLatestSnapshot 倒扫先遇到它,
    // 再用 i-(serviceId+1) 就能直接定位同组内任一服务的条目, 无需二次扫描.
    private static final Comparator<Entry> ENTRY_COMPARATOR =
        (Entry e1, Entry e2) ->
        {
            int result = Long.compare(e1.leadershipTermId, e2.leadershipTermId);
            if (0 != result)
            {
                return result;
            }

            result = Long.compare(e1.termBaseLogPosition, e2.termBaseLogPosition);
            if (0 != result)
            {
                return result;
            }

            result = Integer.compare(e1.type, e2.type);
            if (0 != result)
            {
                if (ENTRY_TYPE_SNAPSHOT == e1.type)
                {
                    return 1;
                }
                else if (ENTRY_TYPE_SNAPSHOT == e2.type)
                {
                    return -1;
                }
                return result;
            }

            if (ENTRY_TYPE_TERM == e1.type)
            {
                return Integer.compare(e1.entryIndex, e2.entryIndex);
            }
            else
            {
                result = Long.compare(e1.logPosition, e2.logPosition);
                if (0 != result)
                {
                    return result;
                }

                return Integer.compare(e2.serviceId, e1.serviceId); // reverse serviceId order
            }
        };

    private long termRecordingId = NULL_VALUE;
    private int nextEntryIndex;
    private final FileChannel fileChannel;
    private final ByteBuffer byteBuffer = ByteBuffer.allocateDirect(MAX_ENTRY_LENGTH).order(LITTLE_ENDIAN);
    private final UnsafeBuffer buffer = new UnsafeBuffer(byteBuffer);
    // 全量条目的内存镜像, 始终按 ENTRY_COMPARATOR 有序; 文件是真相, 这里是查询用的缓存.
    private final ArrayList<Entry> entriesCache = new ArrayList<>();
    // 任期 id -> 该任期 TERM 条目在 entriesCache 中的下标, 把按任期查找降到 O(1);
    // 条目被作废时同步移除该键, 所以"在 map 里"等价于"是有效任期".
    private final Long2LongHashMap cacheIndexByLeadershipTermIdMap = new Long2LongHashMap(NULL_VALUE);
    // 已作废快照的下标集合, 供后续判断能否恢复(restoreInvalidSnapshot)时使用.
    private final IntArrayList invalidSnapshots = new IntArrayList();

    /**
     * Create a log that appends to an existing log or creates a new one.
     *
     * @param parentDir in which the log will be created.
     * @param createNew create a new recording log if one does not exist.
     */
    public RecordingLog(final File parentDir, final boolean createNew)
    {
        final File logFile = new File(parentDir, RECORDING_LOG_FILE_NAME);
        final boolean isNewFile = !logFile.exists();
        final EnumSet<StandardOpenOption> openOptions = EnumSet.of(READ, WRITE);

        if (createNew)
        {
            openOptions.add(CREATE);
        }

        try
        {
            fileChannel = FileChannel.open(logFile.toPath(), openOptions);

            if (isNewFile)
            {
                syncDirectory(parentDir);
            }
            else
            {
                reload();
            }
        }
        catch (final IOException ex)
        {
            throw new ClusterException(ex);
        }
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        CloseHelper.close(fileChannel);
    }

    /**
     * Force the file to durable storage. Same as calling {@link FileChannel#force(boolean)} with true.
     *
     * @param fileSyncLevel as defined by {@link ConsensusModule.Configuration#FILE_SYNC_LEVEL_PROP_NAME}.
     */
    public void force(final int fileSyncLevel)
    {
        if (fileSyncLevel > 0)
        {
            try
            {
                fileChannel.force(fileSyncLevel > 1);
            }
            catch (final IOException ex)
            {
                LangUtil.rethrowUnchecked(ex);
            }
        }
    }

    /**
     * List of currently loaded entries.
     *
     * @return the list of currently loaded entries.
     */
    public List<Entry> entries()
    {
        return entriesCache;
    }

    /**
     * Get the next index to be used when appending an entry to the log.
     *
     * @return the next index to be used when appending an entry to the log.
     */
    public int nextEntryIndex()
    {
        return nextEntryIndex;
    }

    /**
     * Reload the recording log from disk.
     */
    public void reload()
    {
        // 从文件重建全部内存索引: 顺序读满 4KB 缓冲 -> 切出完整条目 -> 排序 -> 重建两张索引.
        // 之所以读完再排序, 是因为文件里的物理顺序是"追加顺序", 而查询需要的是
        // ENTRY_COMPARATOR 定义的逻辑顺序(任期/位置/服务), 两者并不一致.
        entriesCache.clear();
        cacheIndexByLeadershipTermIdMap.clear();
        invalidSnapshots.clear();
        cacheIndexByLeadershipTermIdMap.compact();

        nextEntryIndex = 0;
        byteBuffer.clear();

        try
        {
            long filePosition = 0;
            long consumePosition = 0;

            while (true)
            {
                final int bytesRead = fileChannel.read(byteBuffer, filePosition);
                filePosition += bytesRead;

                if (0 < bytesRead)
                {
                    byteBuffer.flip();
                    consumePosition += captureEntriesFromBuffer(consumePosition, byteBuffer, buffer, entriesCache);
                    byteBuffer.compact();
                }
                else
                {
                    break;
                }
            }
        }
        catch (final IOException ex)
        {
            LangUtil.rethrowUnchecked(ex);
        }

        entriesCache.sort(ENTRY_COMPARATOR);
        for (int i = 0, size = entriesCache.size(); i < size; i++)
        {
            final Entry entry = entriesCache.get(i);

            if (isValidTerm(entry))
            {
                cacheIndexByLeadershipTermIdMap.put(entry.leadershipTermId, i);
            }

            if (!entry.isValid && (ENTRY_TYPE_SNAPSHOT == entry.type || ENTRY_TYPE_STANDBY_SNAPSHOT == entry.type))
            {
                invalidSnapshots.add(i);
            }
        }
    }

    /**
     * Find the last recording id used for a leadership term. If not found then {@link RecordingPos#NULL_RECORDING_ID}.
     *
     * @return the last leadership term recording id or {@link RecordingPos#NULL_RECORDING_ID} if not found.
     */
    public long findLastTermRecordingId()
    {
        final Entry lastTerm = findLastTerm();
        return null != lastTerm ? lastTerm.recordingId : RecordingPos.NULL_RECORDING_ID;
    }

    /**
     * Find the last leadership term in the recording log.
     *
     * @return the last leadership term in the recording log.
     */
    public Entry findLastTerm()
    {
        for (int i = entriesCache.size() - 1; i >= 0; i--)
        {
            final Entry entry = entriesCache.get(i);
            if (isValidTerm(entry))
            {
                return entry;
            }
        }

        return null;
    }

    /**
     * Get the term {@link Entry} for a given leadership term id.
     *
     * @param leadershipTermId to get {@link Entry} for.
     * @return the {@link Entry} if found or throw {@link IllegalArgumentException} if no entry exists for term.
     */
    public Entry getTermEntry(final long leadershipTermId)
    {
        final int index = (int)cacheIndexByLeadershipTermIdMap.get(leadershipTermId);
        if (NULL_VALUE != index)
        {
            return entriesCache.get(index);
        }

        throw new ClusterException("unknown leadershipTermId=" + leadershipTermId);
    }

    /**
     * Find the term {@link Entry} for a given leadership term id.
     *
     * @param leadershipTermId to get {@link Entry} for.
     * @return the {@link Entry} if found or null if not found.
     */
    public Entry findTermEntry(final long leadershipTermId)
    {
        final int index = (int)cacheIndexByLeadershipTermIdMap.get(leadershipTermId);
        if (NULL_VALUE != index)
        {
            return entriesCache.get(index);
        }

        return null;
    }

    /**
     * Get the latest snapshot {@link Entry} in the log.
     * <p>
     * 倒着扫直到遇见最近一次快照的<b>共识模块条目</b>（serviceId = -1, 按排序规则它位于整组末尾）.
     * 若要的就是共识模块的, 直接返回; 否则同组内服务 k 的条目固定在其前方第 {@code k + 1} 个位置,
     * 即 {@code i - (serviceId + 1)}, 一次下标运算就能取到, 无需再扫.
     * 若该位置上的条目不是期望的服务或已作废（说明这组快照不完整）, 则继续往前找更早的一组.
     *
     * @param serviceId for the snapshot.
     * @return the latest snapshot {@link Entry} in the log or null if no snapshot exists.
     */
    public Entry getLatestSnapshot(final int serviceId)
    {
        for (int i = entriesCache.size() - 1; i >= 0; i--)
        {
            final Entry entry = entriesCache.get(i);
            if (isValidSnapshot(entry) && SERVICE_ID == entry.serviceId)
            {
                if (SERVICE_ID == serviceId)
                {
                    return entry;
                }

                final int serviceSnapshotIndex = i - (serviceId + 1);
                if (serviceSnapshotIndex >= 0)
                {
                    final Entry snapshot = entriesCache.get(serviceSnapshotIndex);
                    if (isValidSnapshot(snapshot) && serviceId == snapshot.serviceId)
                    {
                        return snapshot;
                    }
                }
            }
        }

        return null;
    }

    /**
     * Invalidate the last snapshot taken by the cluster so that on restart it can revert to the previous one.
     * <p>
     * 运维手段: 当最新快照被怀疑损坏或需要回退时, 把它整组标为无效, 重启后自动退回上一份快照
     * 并重放其后的日志（对应 {@code ClusterTool} 的 snapshot 回退操作）.
     * <p>
     * 分两步: 先倒扫找出 logPosition 最大的那些共识模块快照条目（同一位置可能因重复打快照有多条,
     * 故用 indices 收集而非只记一个）; 再从每个起点向前逐个作废, 按 serviceId 从 -1 递增匹配,
     * 一旦断链就停——这样恰好覆盖"共识模块 + 全部服务"这一整组, 不会误伤更早的快照.
     * 作废前校验快照对应的任期仍存在, 否则重启将无从重放, 直接抛异常拒绝.
     *
     * @return true if the latest snapshot was found and marked as invalid, so it will not be reloaded.
     */
    public boolean invalidateLatestSnapshot()
    {
        final IntArrayList indices = new IntArrayList();
        long highLogPosition = NULL_POSITION;

        for (int idx = entriesCache.size() - 1; idx >= 0; idx--)
        {
            final Entry entry = entriesCache.get(idx);
            if (isValidAnySnapshot(entry) && SERVICE_ID == entry.serviceId)
            {
                if (entry.logPosition >= highLogPosition)
                {
                    if (!cacheIndexByLeadershipTermIdMap.containsKey(entry.leadershipTermId))
                    {
                        throw new ClusterException(
                            "no matching term for snapshot: leadershipTermId=" + entry.leadershipTermId);
                    }

                    if (entry.logPosition > highLogPosition)
                    {
                        indices.clear();
                        highLogPosition = entry.logPosition;
                    }

                    indices.pushInt(idx);
                }
                else
                {
                    // found an earlier snapshot, so stop searching through the cache
                    break;
                }
            }
        }

        final boolean found = !indices.isEmpty();

        while (!indices.isEmpty())
        {
            final int startingIndex = indices.popInt();

            int serviceId = SERVICE_ID;

            for (int idx = startingIndex; idx >= 0; idx--)
            {
                final Entry entry = entriesCache.get(idx);
                if (isValidAnySnapshot(entry) && entry.serviceId == serviceId)
                {
                    invalidateEntry(idx);
                    serviceId++;
                }
                else
                {
                    break;
                }
            }
        }

        return found;
    }

    /**
     * Get the {@link Entry#timestamp} for a term.
     *
     * @param leadershipTermId to get {@link Entry#timestamp} for.
     * @return the timestamp or {@link io.aeron.Aeron#NULL_VALUE} if not found.
     */
    public long getTermTimestamp(final long leadershipTermId)
    {
        final int index = (int)cacheIndexByLeadershipTermIdMap.get(leadershipTermId);
        if (NULL_VALUE != index)
        {
            return entriesCache.get(index).timestamp;
        }

        return NULL_VALUE;
    }

    /**
     * Create a recovery plan for the cluster so that when the steps are replayed the plan will bring the cluster
     * back to the latest stable state.
     * <p>
     * 节点启动时的第一件事: 算出"从哪份快照起、再重放哪段日志"才能回到最新状态.
     * 结果里四个位置的来源要分清——先由快照给出基线（appended 与 committed 都等于快照位置）,
     * 若还存在可用的日志录制, 再用日志覆盖: appendedLogPosition 取<b>录制的 stopPosition</b>
     * （本地实际落盘到哪）, committedLogPosition 取<b>条目的 logPosition</b>
     * （已知被多数派确认到哪）; 后者可能为 NULL（末任期未封口）, 此时沿用快照位置.
     * 二者之差就是"已持久化但未确认提交"的尾巴, 选举时可能被截断.
     *
     * @param archive               to lookup recording descriptors.
     * @param serviceCount          of services that may have snapshots.
     * @param replicatedRecordingId leader's recordingId used for replicating
     * @return a new {@link RecoveryPlan} for the cluster.
     */
    public RecoveryPlan createRecoveryPlan(
        final AeronArchive archive, final int serviceCount, final long replicatedRecordingId)
    {
        final ArrayList<Snapshot> snapshots = new ArrayList<>();
        final MutableReference<Log> logRef = new MutableReference<>();
        planRecovery(snapshots, logRef, entriesCache, archive, serviceCount, replicatedRecordingId);

        long lastLeadershipTermId = NULL_VALUE;
        long lastTermBaseLogPosition = 0;
        long committedLogPosition = 0;
        long appendedLogPosition = 0;

        final int snapshotStepsSize = snapshots.size();
        if (snapshotStepsSize > 0)
        {
            final Snapshot snapshot = snapshots.get(0);

            lastLeadershipTermId = snapshot.leadershipTermId;
            lastTermBaseLogPosition = snapshot.termBaseLogPosition;
            appendedLogPosition = snapshot.logPosition;
            committedLogPosition = snapshot.logPosition;
        }

        final Log log = logRef.get();
        if (null != log)
        {
            lastLeadershipTermId = log.leadershipTermId;
            lastTermBaseLogPosition = log.termBaseLogPosition;
            appendedLogPosition = log.stopPosition;
            committedLogPosition = NULL_POSITION != log.logPosition ? log.logPosition : committedLogPosition;
        }

        return new RecoveryPlan(
            lastLeadershipTermId,
            lastTermBaseLogPosition,
            appendedLogPosition,
            committedLogPosition,
            snapshots,
            log);
    }

    /**
     * Is the given leadershipTermId unknown for the log?
     *
     * @param leadershipTermId to check.
     * @return true if term has not yet been appended otherwise false.
     */
    public boolean isUnknown(final long leadershipTermId)
    {
        return NULL_VALUE == cacheIndexByLeadershipTermIdMap.get(leadershipTermId);
    }

    /**
     * Append a log entry for a leadership term. Terms must be appended in ascending order.
     * <p>
     * 开新任期时调用, 顺带做三件收尾与补洞的事:
     * <ul>
     *     <li>拒绝重复任期——同一 leadershipTermId 只能有一条 TERM 条目;</li>
     *     <li>给上一任期<b>封口</b>: 把它的 logPosition 补写为本任期的起点位置, 于是
     *     "上一任期终点 == 本任期起点", 全局日志位置在任期间连续无缝;</li>
     *     <li>若后一任期的条目已存在（回填历史空洞的场景, 见 {@code ensureCoherent}）,
     *     则本条的终点直接取后一任期的起点, 一次写入即封口.</li>
     * </ul>
     *
     * @param recordingId         of the log in the archive.
     * @param leadershipTermId    for the appended term.
     * @param termBaseLogPosition for the beginning of the term.
     * @param timestamp           at the beginning of the appended term.
     */
    public void appendTerm(
        final long recordingId, final long leadershipTermId, final long termBaseLogPosition, final long timestamp)
    {
        validateTermRecordingId(recordingId);

        long logPosition = NULL_POSITION;

        if (!entriesCache.isEmpty())
        {
            if (cacheIndexByLeadershipTermIdMap.containsKey(leadershipTermId))
            {
                throw new ClusterException("duplicate TERM entry for leadershipTermId=" + leadershipTermId);
            }

            final long previousLeadershipTermId = leadershipTermId - 1;
            if (cacheIndexByLeadershipTermIdMap.containsKey(previousLeadershipTermId))
            {
                commitLogPosition(previousLeadershipTermId, termBaseLogPosition);
            }

            final Entry nextTermEntry = findTermEntry(leadershipTermId + 1);
            if (null != nextTermEntry)
            {
                logPosition = nextTermEntry.termBaseLogPosition;
            }
        }

        final int index = append(
            ENTRY_TYPE_TERM,
            recordingId,
            leadershipTermId,
            termBaseLogPosition,
            logPosition,
            timestamp,
            NULL_VALUE,
            null);

        cacheIndexByLeadershipTermIdMap.put(leadershipTermId, index);
    }

    /**
     * Append a log entry for a snapshot. Snapshots must be for the current term.
     *
     * @param recordingId         in the archive for the snapshot.
     * @param leadershipTermId    for the current term
     * @param termBaseLogPosition at the beginning of the leadership term.
     * @param logPosition         within the current term or accumulated length for the log.
     * @param timestamp           at which the snapshot was taken.
     * @param serviceId           for which the snapshot is recorded.
     */
    public void appendSnapshot(
        final long recordingId,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long timestamp,
        final int serviceId)
    {
        validateRecordingId(recordingId);

        if (!restoreInvalidSnapshot(
            ENTRY_TYPE_SNAPSHOT, recordingId, leadershipTermId, termBaseLogPosition, logPosition, timestamp, serviceId))
        {
            append(
                ENTRY_TYPE_SNAPSHOT,
                recordingId,
                leadershipTermId,
                termBaseLogPosition,
                logPosition,
                timestamp,
                serviceId,
                null);
        }
    }

    /**
     * Append a log entry for a snapshot. Snapshots must be for the current term.
     *
     * @param recordingId         in the archive for the snapshot.
     * @param leadershipTermId    for the current term
     * @param termBaseLogPosition at the beginning of the leadership term.
     * @param logPosition         within the current term or accumulated length for the log.
     * @param timestamp           at which the snapshot was taken.
     * @param serviceId           for which the snapshot is recorded.
     * @param archiveEndpoint     endpoint for the archive where
     */
    public void appendStandbySnapshot(
        final long recordingId,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long timestamp,
        final int serviceId,
        final String archiveEndpoint)
    {
        validateRecordingId(recordingId);

        if (Strings.isEmpty(archiveEndpoint))
        {
            throw new ClusterException("Remote snapshots must have a valid endpoint");
        }

        if (archiveEndpoint.length() > MAX_ENDPOINT_LENGTH)
        {
            throw new ClusterException(
                "Endpoint is too long: " + archiveEndpoint.length() + " vs " + MAX_ENDPOINT_LENGTH);
        }

        if (!restoreInvalidSnapshot(
            ENTRY_TYPE_STANDBY_SNAPSHOT,
            recordingId,
            leadershipTermId,
            termBaseLogPosition,
            logPosition,
            timestamp,
            serviceId))
        {
            append(
                ENTRY_TYPE_STANDBY_SNAPSHOT,
                recordingId,
                leadershipTermId,
                termBaseLogPosition,
                logPosition,
                timestamp,
                serviceId,
                archiveEndpoint);
        }
    }

    /**
     * Commit the log position reached in a leadership term.
     * <p>
     * 给任期"封口": 原地改写该 TERM 条目的 8 字节 logPosition 字段. 值相同则跳过写盘.
     * 这是本类中除作废位以外唯一的原地修改, 同样不动条目长度与位置, 因此可安全并发于追加.
     *
     * @param leadershipTermId for committing the term position reached.
     * @param logPosition      reached in the leadership term.
     */
    public void commitLogPosition(final long leadershipTermId, final long logPosition)
    {
        final int index = (int)cacheIndexByLeadershipTermIdMap.get(leadershipTermId);
        if (NULL_VALUE == index)
        {
            throw new ClusterException("unknown leadershipTermId=" + leadershipTermId);
        }

        final Entry entry = entriesCache.get(index);
        if (entry.logPosition != logPosition)
        {
            buffer.putLong(0, logPosition, LITTLE_ENDIAN);
            persistToStorage(entry.position, LOG_POSITION_OFFSET, SIZE_OF_LONG);
            entriesCache.set(index, entry.logPosition(logPosition));
        }
    }

    // 作废单条
    void invalidateEntry(final int index)
    {
        // Entry 不可变, "改"即换成 invalidate() 的新副本
        final Entry invalidEntry = entriesCache.get(index).invalidate();
        entriesCache.set(index, invalidEntry);

        if (ENTRY_TYPE_TERM == invalidEntry.type)
        {
            cacheIndexByLeadershipTermIdMap.remove(invalidEntry.leadershipTermId);
        }
        else if (ENTRY_TYPE_SNAPSHOT == invalidEntry.type || ENTRY_TYPE_STANDBY_SNAPSHOT == invalidEntry.type)
        {
            invalidSnapshots.add(index);
        }

        // 落盘只改类型字段那 4 字节: 不移动也不重写其他字节, 因此是崩溃安全的原地更新
        final int invalidEntryType = ENTRY_TYPE_INVALID_FLAG | invalidEntry.type;
        buffer.putInt(0, invalidEntryType, LITTLE_ENDIAN);
        persistToStorage(invalidEntry.position, ENTRY_TYPE_OFFSET, SIZE_OF_INT);
    }

    /**
     * Remove an entry in the log and reload the caches.
     *
     * @param leadershipTermId to match for validation.
     * @param entryIndex       reached in the leadership term.
     */
    void removeEntry(final long leadershipTermId, final int entryIndex)
    {
        Entry entryToRemove = null;

        for (int i = entriesCache.size() - 1; i >= 0; i--)
        {
            final Entry entry = entriesCache.get(i);
            if (entry.leadershipTermId == leadershipTermId && entry.entryIndex == entryIndex)
            {
                entryToRemove = entry;
                break;
            }
        }

        if (null == entryToRemove)
        {
            throw new ClusterException("unknown entry index: " + entryIndex);
        }

        buffer.putInt(0, NULL_VALUE, LITTLE_ENDIAN);
        persistToStorage(entryToRemove.position, ENTRY_TYPE_OFFSET, SIZE_OF_INT);

        reload();
    }

    /**
     * Return a collection of the most recent remote snapshots grouped by the archiveEndpoint where the snapshot is
     * stored.
     * <p>
     * 供 standby（热备/灾备）节点使用: 按存放快照的 archiveEndpoint 分组, 每组挑出<b>最新且完整</b>的一份.
     * 完整的判据是该 logPosition 上恰好有 {@code serviceCount + 1} 条（各服务 + 共识模块）;
     * 不足则丢弃这一位置继续往前找, 避免拿到只传了一半的快照.
     *
     * @param serviceCount to ensure that we have a complete set of snapshots.
     * @return collection of snapshots.
     */
    public Map<String, List<Entry>> latestStandbySnapshots(final int serviceCount)
    {
        final Map<String, List<Entry>> latestStandbySnapshots = new Object2ObjectHashMap<>();
        final Map<String, NavigableMap<Long, List<Entry>>> standbySnapshots = new Object2ObjectHashMap<>();

        for (int i = entriesCache.size() - 1; i >= 0; i--)
        {
            final Entry entry = entriesCache.get(i);
            if (ENTRY_TYPE_STANDBY_SNAPSHOT == entry.type && entry.isValid)
            {
                standbySnapshots.computeIfAbsent(entry.archiveEndpoint, (s) -> new TreeMap<>())
                    .computeIfAbsent(entry.logPosition, (l) -> new ArrayList<>())
                    .add(entry);
            }
        }

        standbySnapshots.forEach(
            (k, v) ->
            {
                while (!v.isEmpty())
                {
                    final Map.Entry<Long, List<Entry>> lastEntry = v.lastEntry();
                    final int snapshotCount = serviceCount + 1;
                    if (lastEntry.getValue().size() == snapshotCount)
                    {
                        latestStandbySnapshots.put(k, lastEntry.getValue());
                        break;
                    }
                    else
                    {
                        v.remove(lastEntry.getKey());
                    }
                }
            });

        return latestStandbySnapshots;
    }

    List<Snapshot> findSnapshotAtOrBeforeOrLowest(final long logPosition, final int serviceCount)
    {
        entriesCache.sort(ENTRY_COMPARATOR);

        for (int i = entriesCache.size() - 1; i >= 0; i--)
        {
            final Entry entry = entriesCache.get(i);
            if (isValidSnapshot(entry) && SERVICE_ID == entry.serviceId)
            {
                if (entry.logPosition > logPosition)
                {
                    continue;
                }

                if (validateSnapshotEntries(entriesCache, serviceCount, i, entry))
                {
                    return convertEntryListToSnapshotList(entriesCache.subList(i - serviceCount, i + 1));
                }
            }
        }

        for (int i = 0; i < entriesCache.size(); i++)
        {
            final Entry entry = entriesCache.get(i);
            if (isValidSnapshot(entry) && SERVICE_ID == entry.serviceId)
            {
                if (validateSnapshotEntries(entriesCache, serviceCount, i, entry))
                {
                    return convertEntryListToSnapshotList(entriesCache.subList(i - serviceCount, i + 1));
                }
            }
        }

        return null;
    }

    static List<Snapshot> convertEntryListToSnapshotList(final List<Entry> entries)
    {
        final List<Snapshot> snapshots = new ArrayList<>(entries.size());

        for (int i = 0; i < entries.size(); i++)
        {
            final Entry entry = entries.get(i);
            snapshots.add(new Snapshot(
                entry.recordingId,
                entry.leadershipTermId,
                entry.termBaseLogPosition,
                entry.logPosition,
                entry.timestamp,
                entry.serviceId));
        }

        return snapshots;
    }

    static boolean validateSnapshotEntries(
        final ArrayList<Entry> entries,
        final int serviceCount,
        final int snapshotIndex,
        final Entry consensusModuleEntry)
    {
        for (int i = 1; i <= serviceCount; i++)
        {
            final Entry entry = entries.get(snapshotIndex - i);

            if (ENTRY_TYPE_SNAPSHOT != entry.type ||
                entry.leadershipTermId != consensusModuleEntry.leadershipTermId ||
                entry.logPosition != consensusModuleEntry.logPosition)
            {
                return false;
            }
        }

        return true;
    }

    /**
     * {@inheritDoc}
     */
    public String toString()
    {
        return "RecordingLog{" +
            "entries=" + entriesCache +
            ", cacheIndex=" + cacheIndexByLeadershipTermIdMap +
            '}';
    }

    static String typeAsString(final int type)
    {
        switch (type)
        {
            case ENTRY_TYPE_TERM:
                return "TERM";
            case ENTRY_TYPE_SNAPSHOT:
                return "SNAPSHOT";
            case ENTRY_TYPE_STANDBY_SNAPSHOT:
                return "STANDBY_SNAPSHOT";
            default:
                return "UNKNOWN";
        }
    }

    // 从 snapshotIndex(共识模块条目)出发, 向前收齐同组的 serviceCount 份服务快照
    static void addSnapshots(
        final ArrayList<Snapshot> snapshots,
        final ArrayList<Entry> entries,
        final int serviceCount,
        final int snapshotIndex)
    {
        final Entry snapshot = entries.get(snapshotIndex);
        snapshots.add(new Snapshot(
            snapshot.recordingId,
            snapshot.leadershipTermId,
            snapshot.termBaseLogPosition,
            snapshot.logPosition,
            snapshot.timestamp,
            snapshot.serviceId));

        for (int i = 1; i <= serviceCount; i++)
        {
            // 组内任一份缺失即抛: 快照必须整组可用, 否则各服务恢复到的位置会不一致
            if ((snapshotIndex - i) < 0)
            {
                throw new ClusterException("snapshot missing for service at index " + i + " in " + entries);
            }

            final Entry entry = entries.get(snapshotIndex - i);

            if (ENTRY_TYPE_SNAPSHOT == entry.type &&
                entry.leadershipTermId == snapshot.leadershipTermId &&
                entry.logPosition == snapshot.logPosition)
            {
                // 用 serviceId + 1 作下标, 使结果列表恒为 [共识模块, 服务0, 服务1, ...]
                snapshots.add(entry.serviceId + 1, new Snapshot(
                    entry.recordingId,
                    entry.leadershipTermId,
                    entry.termBaseLogPosition,
                    entry.logPosition,
                    entry.timestamp,
                    entry.serviceId));
            }
        }
    }

    static void writeEntryToBuffer(final Entry entry, final UnsafeBuffer buffer)
    {
        buffer.putLong(RECORDING_ID_OFFSET, entry.recordingId, LITTLE_ENDIAN);
        buffer.putLong(LEADERSHIP_TERM_ID_OFFSET, entry.leadershipTermId, LITTLE_ENDIAN);
        buffer.putLong(TERM_BASE_LOG_POSITION_OFFSET, entry.termBaseLogPosition, LITTLE_ENDIAN);
        buffer.putLong(LOG_POSITION_OFFSET, entry.logPosition, LITTLE_ENDIAN);
        buffer.putLong(TIMESTAMP_OFFSET, entry.timestamp, LITTLE_ENDIAN);
        buffer.putInt(SERVICE_ID_OFFSET, entry.serviceId, LITTLE_ENDIAN);
        buffer.putInt(ENTRY_TYPE_OFFSET, entry.type, LITTLE_ENDIAN);
        if (!Strings.isEmpty(entry.archiveEndpoint))
        {
            buffer.putStringAscii(ENDPOINT_OFFSET, entry.archiveEndpoint);
        }
    }

    static boolean isValidSnapshot(final Entry entry)
    {
        return entry.isValid && ENTRY_TYPE_SNAPSHOT == entry.type;
    }

    static boolean isInvalidSnapshot(final Entry entry)
    {
        return !entry.isValid && ENTRY_TYPE_SNAPSHOT == entry.type;
    }

    static boolean isValidAnySnapshot(final Entry entry)
    {
        return entry.isValid && (ENTRY_TYPE_SNAPSHOT == entry.type || ENTRY_TYPE_STANDBY_SNAPSHOT == entry.type);
    }

    // 补齐 recording log 使其与给定的任期/位置一致 —— 节点加入或追赶后的"对账"入口
    void ensureCoherent(
        final long recordingId,
        final long initialLogLeadershipTermId,
        final long initialTermBaseLogPosition,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long nowNs,
        final long timestamp,
        final int fileSyncLevel)
    {
        Entry lastTerm = findLastTerm();

        if (null == lastTerm)
        {
            // 本地全空: 把中间任期逐个补成空条目. 补"空洞任期"是因为条目要求任期连续 ——
            // 落后期间集群可能已换过多次 leader, 那些任期本地没有任何日志但目录里必须留位,
            // 否则后续按任期查找会断链
            for (long termId = max(0, initialLogLeadershipTermId); termId < leadershipTermId; termId++)
            {
                appendTerm(recordingId, termId, initialTermBaseLogPosition, timestamp);
            }

            appendTerm(recordingId, leadershipTermId, termBaseLogPosition, timestamp);
            if (NULL_VALUE != logPosition)
            {
                commitLogPosition(leadershipTermId, logPosition);
            }
        }
        // 本地落后
        else if (lastTerm.leadershipTermId < leadershipTermId)
        {
            // 最后一个任期还没封口, 先给它补上终点
            if (NULL_VALUE == lastTerm.logPosition)
            {
                if (NULL_VALUE == termBaseLogPosition)
                {
                    throw new ClusterException(
                        "Prior term was not committed: " + lastTerm +
                        " and logTermBasePosition was not specified: leadershipTermId = " + leadershipTermId +
                        ", logTermBasePosition = " + termBaseLogPosition + ", logPosition = " + logPosition +
                        ", nowNs = " + nowNs);
                }
                else
                {
                    commitLogPosition(lastTerm.leadershipTermId, termBaseLogPosition);
                    lastTerm = Objects.requireNonNull(findLastTerm());
                }
            }

            // 同上: 补中间的空洞任期以保持任期连续
            for (long termId = lastTerm.leadershipTermId + 1; termId < leadershipTermId; termId++)
            {
                appendTerm(recordingId, termId, lastTerm.logPosition, timestamp);
            }

            appendTerm(recordingId, leadershipTermId, lastTerm.logPosition, timestamp);
            if (NULL_VALUE != logPosition)
            {
                commitLogPosition(leadershipTermId, logPosition);
            }
        }
        else
        {
            // 本地已到位, 仅更新 logPosition
            if (NULL_VALUE != logPosition)
            {
                commitLogPosition(leadershipTermId, logPosition);
            }
        }

        force(fileSyncLevel);
    }

    private static void validateRecordingId(final long recordingId)
    {
        if (NULL_VALUE == recordingId)
        {
            throw new ClusterException("invalid recordingId=" + recordingId);
        }
    }

    private void validateTermRecordingId(final long recordingId)
    {
        validateRecordingId(recordingId);

        if (recordingId != termRecordingId)
        {
            if (NULL_VALUE == termRecordingId)
            {
                termRecordingId = recordingId;
            }
            else
            {
                throw new ClusterException(
                    "invalid TERM recordingId=" + recordingId + ", expected recordingId=" + termRecordingId);
            }
        }
    }

    private boolean restoreInvalidSnapshot(
        final int snapshotEntryType,
        final long recordingId,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long timestamp,
        final int serviceId)
    {
        for (int i = invalidSnapshots.size() - 1; i >= 0; i--)
        {
            final int entryCacheIndex = invalidSnapshots.getInt(i);
            final Entry entry = entriesCache.get(entryCacheIndex);

            if (snapshotEntryType == entry.type &&
                matchesEntry(entry, leadershipTermId, termBaseLogPosition, logPosition, serviceId))
            {
                final Entry validatedEntry = new Entry(
                    recordingId,
                    leadershipTermId,
                    termBaseLogPosition,
                    logPosition,
                    timestamp,
                    serviceId,
                    snapshotEntryType,
                    null,
                    true,
                    entry.position,
                    entry.entryIndex);

                writeEntryToBuffer(validatedEntry, buffer);
                persistToStorage(entry, buffer);

                entriesCache.set(entryCacheIndex, validatedEntry);
                invalidSnapshots.fastUnorderedRemove(i);

                return true;
            }
        }

        return false;
    }

    int append(
        final int entryType,
        final long recordingId,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final long timestamp,
        final int serviceId,
        final String endpoint)
    {
        final Entry entry = new Entry(
            recordingId,
            leadershipTermId,
            termBaseLogPosition,
            logPosition,
            timestamp,
            serviceId,
            entryType,
            endpoint,
            true,
            NULL_VALUE,
            nextEntryIndex);

        writeEntryToBuffer(entry, buffer);
        persistToStorage(entry, buffer);

        nextEntryIndex++;

        final ArrayList<Entry> entries = this.entriesCache;
        final int size = entries.size();
        int index = size;

        for (int i = size - 1; i >= 0; i--)
        {
            final Entry e = entries.get(i);
            if (ENTRY_COMPARATOR.compare(entry, e) < 0)
            {
                index--;
            }
            else
            {
                break;
            }
        }

        if (index < size)
        {
            entries.add(null);
            for (int i = size - 1; i >= index; i--)
            {
                entries.set(i + 1, entries.get(i));
            }
            entries.set(index, entry);

            final Long2LongHashMap.EntryIterator entryIterator = cacheIndexByLeadershipTermIdMap.entrySet().iterator();
            while (entryIterator.hasNext())
            {
                entryIterator.next();
                if (entryIterator.getLongKey() > leadershipTermId)
                {
                    entryIterator.setValue(entryIterator.getLongValue() + 1);
                }
            }

            for (int i = invalidSnapshots.size() - 1; i >= 0; i--)
            {
                final int snapshotIndex = invalidSnapshots.getInt(i);
                if (snapshotIndex >= index)
                {
                    invalidSnapshots.set(i, snapshotIndex + 1);
                }
                else
                {
                    break;
                }
            }
        }
        else
        {
            entries.add(entry);
        }

        return index;
    }

    private void persistToStorage(final long entryPosition, final int offset, final int length)
    {
        byteBuffer.limit(length).position(0);
        final long position = entryPosition + offset;

        try
        {
            if (length != fileChannel.write(byteBuffer, position))
            {
                throw new ClusterException("failed to write field atomically");
            }
        }
        catch (final Exception ex)
        {
            LangUtil.rethrowUnchecked(ex);
        }
    }

    private void persistToStorage(final Entry entry, final DirectBuffer directBuffer)
    {
        final ByteBuffer byteBuffer = directBuffer.byteBuffer();
        byteBuffer.limit(entry.length()).position(0);

        try
        {
            if (NULL_VALUE == entry.position)
            {
                final long nextPosition = align(fileChannel.size(), RECORD_ALIGNMENT);
                entry.position(nextPosition);
            }

            if (entry.length() != fileChannel.write(byteBuffer, entry.position))
            {
                throw new ClusterException("failed to write field atomically");
            }
        }
        catch (final Exception ex)
        {
            LangUtil.rethrowUnchecked(ex);
        }
    }

    private int captureEntriesFromBuffer(
        final long filePosition, final ByteBuffer byteBuffer, final UnsafeBuffer buffer, final ArrayList<Entry> entries)
    {
        int consumed = 0; // This is assuming that we have filled the byte buffer from the beginning.

        for (int length = byteBuffer.limit(); consumed + ENDPOINT_OFFSET < length; )
        {
            final long position = filePosition + consumed;
            final int entryType = buffer.getInt(consumed + ENTRY_TYPE_OFFSET, LITTLE_ENDIAN);
            final int type = entryType & ~ENTRY_TYPE_INVALID_FLAG;
            final boolean isValid = (entryType & ENTRY_TYPE_INVALID_FLAG) == 0;
            final int endPointOffset = consumed + ENDPOINT_OFFSET;

            if (ENTRY_TYPE_STANDBY_SNAPSHOT == type &&
                (endPointOffset + SIZE_OF_INT > length ||
                endPointOffset + SIZE_OF_INT + buffer.getInt(endPointOffset, LITTLE_ENDIAN) > length))
            {
                break;
            }

            final Entry entry = new Entry(
                buffer.getLong(consumed + RECORDING_ID_OFFSET, LITTLE_ENDIAN),
                buffer.getLong(consumed + LEADERSHIP_TERM_ID_OFFSET, LITTLE_ENDIAN),
                buffer.getLong(consumed + TERM_BASE_LOG_POSITION_OFFSET, LITTLE_ENDIAN),
                buffer.getLong(consumed + LOG_POSITION_OFFSET, LITTLE_ENDIAN),
                buffer.getLong(consumed + TIMESTAMP_OFFSET, LITTLE_ENDIAN),
                buffer.getInt(consumed + SERVICE_ID_OFFSET, LITTLE_ENDIAN),
                type,
                ENTRY_TYPE_STANDBY_SNAPSHOT == type ? buffer.getStringAscii(endPointOffset) : null,
                isValid,
                position,
                nextEntryIndex);

            if (NULL_VALUE != entryType)
            {
                if (ENTRY_TYPE_TERM == type)
                {
                    validateTermRecordingId(entry.recordingId);
                }

                entries.add(entry);
            }

            consumed += entry.length();
            ++nextEntryIndex;
        }

        byteBuffer.position(consumed);
        return consumed;
    }

    private static void syncDirectory(final File dir)
    {
        try (FileChannel fileChannel = FileChannel.open(dir.toPath()))
        {
            fileChannel.force(true);
        }
        catch (final IOException ignore)
        {
        }
    }

    private static void planRecovery(
        final ArrayList<Snapshot> snapshots,
        final MutableReference<Log> logRef,
        final ArrayList<Entry> entries,
        final AeronArchive archive,
        final int serviceCount,
        final long replicatedRecordingId)
    {
        if (entries.isEmpty())
        {
            // 特例: 条目全空但给了从 leader 复制来的录制, 直接以它建 Log
            if (Aeron.NULL_VALUE != replicatedRecordingId)
            {
                final RecordingExtent recordingExtent = new RecordingExtent();
                if (archive.listRecording(replicatedRecordingId, recordingExtent) == 0)
                {
                    throw new ClusterException("unknown recording id: " + replicatedRecordingId);
                }

                logRef.set(new Log(
                    replicatedRecordingId,
                    NULL_VALUE,
                    0,
                    0,
                    recordingExtent.startPosition,
                    recordingExtent.stopPosition,
                    recordingExtent.initialTermId,
                    recordingExtent.termBufferLength,
                    recordingExtent.mtuLength,
                    recordingExtent.sessionId));
            }

            return;
        }

        int logIndex = -1;
        int snapshotIndex = -1;

        // 倒扫一遍同时找两样: 最近一份有效的共识模块快照, 与最近一条带 recordingId 的有效任期.
        // 两者都到手即可提前退出
        for (int i = entries.size() - 1; i >= 0; i--)
        {
            final Entry entry = entries.get(i);
            if (-1 == snapshotIndex && isValidSnapshot(entry) &&
                entry.serviceId == SERVICE_ID)
            {
                snapshotIndex = i;
            }
            else if (-1 == logIndex && isValidTerm(entry) && NULL_VALUE != entry.recordingId)
            {
                logIndex = i;
            }
            else if (-1 != snapshotIndex && -1 != logIndex)
            {
                break;
            }
        }

        if (-1 != snapshotIndex)
        {
            addSnapshots(snapshots, entries, serviceCount, snapshotIndex);
        }

        if (-1 != logIndex)
        {
            // 去 Archive 查该 recording 的实际范围: 起止位置、term 长度、mtu、sessionId —— replay 要这些
            final Entry entry = entries.get(logIndex);
            final RecordingExtent recordingExtent = new RecordingExtent();
            if (archive.listRecording(entry.recordingId, recordingExtent) == 0)
            {
                throw new ClusterException("unknown recording id: " + entry.recordingId);
            }

            // 重放起点: 有快照就从快照位置起(只有"快照之后的那截日志"需要重放), 否则从录制起点
            final long startPosition = -1 == snapshotIndex ?
                recordingExtent.startPosition : snapshots.get(0).logPosition;

            logRef.set(new Log(
                entry.recordingId,
                entry.leadershipTermId,
                entry.termBaseLogPosition,
                entry.logPosition,
                startPosition,
                recordingExtent.stopPosition,
                recordingExtent.initialTermId,
                recordingExtent.termBufferLength,
                recordingExtent.mtuLength,
                recordingExtent.sessionId));
        }
    }

    private static boolean isValidTerm(final Entry entry)
    {
        return ENTRY_TYPE_TERM == entry.type && entry.isValid;
    }

    private static boolean matchesEntry(
        final Entry entry,
        final long leadershipTermId,
        final long termBaseLogPosition,
        final long logPosition,
        final int serviceId)
    {
        return entry.leadershipTermId == leadershipTermId &&
            entry.termBaseLogPosition == termBaseLogPosition &&
            entry.logPosition == logPosition &&
            entry.serviceId == serviceId;
    }
}
