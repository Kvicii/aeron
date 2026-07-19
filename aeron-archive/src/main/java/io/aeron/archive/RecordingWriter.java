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
package io.aeron.archive;

import io.aeron.Image;
import io.aeron.archive.checksum.Checksum;
import io.aeron.archive.client.ArchiveException;
import io.aeron.exceptions.StorageSpaceException;
import io.aeron.logbuffer.BlockHandler;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.LangUtil;
import org.agrona.concurrent.CountedErrorHandler;
import org.agrona.concurrent.NanoClock;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;

import static io.aeron.archive.client.AeronArchive.segmentFileBasePosition;
import static io.aeron.logbuffer.FrameDescriptor.*;
import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;
import static org.agrona.BitUtil.align;

/**
 * Responsible for writing out a recording into the file system. A recording has descriptor file and a set of data files
 * written into the archive folder.
 * <p>
 * <b>Design note:</b> While this class is notionally closely related to the {@link RecordingSession} it is separated
 * from it for the following reasons:
 * <ul>
 * <li>Easier testing and in particular simplified re-use in testing.</li>
 * <li>Isolation of an external relationship, namely the file system.</li>
 * </ul>
 *
 * <p><b>【RecordingWriter 磁盘写入原理】</b>
 * <ul>
 *   <li>实现 {@link io.aeron.logbuffer.BlockHandler}, 作为 {@link io.aeron.Image#blockPoll} 的回调接收方. </li>
 *   <li>录制数据按 segment 分段存储: 每个 segment 文件固定大小(segmentLength, 默认 = termLength × 8),
 *       文件名格式: {recordingId}-{segmentBasePosition}.rec. </li>
 *   <li>写入时直接使用 LogBuffer 的 ByteBuffer(零拷贝: 共享内存 → FileChannel),
 *       若启用 checksum 则先拷贝到 checksumBuffer 计算校验和再写入. </li>
 *   <li>segment 写满后自动滚动到下一个文件(onFileRollOver). </li>
 *   <li>forceWrites / forceMetadata 控制 fsync 级别: 0=不刷、1=数据刷、2=数据+元数据刷. </li>
 * </ul>
 *
 * <p>Segment 文件位置计算:
 * <pre>
 *   segmentBasePosition = floor(startPosition / segmentLength) * segmentLength
 *   segmentOffset       = joinPosition - segmentBasePosition
 *   文件内偏移           = segmentOffset(不断累加, 满 segmentLength 滚动)
 * </pre>
 */
final class RecordingWriter implements BlockHandler, AutoCloseable
{
    private final long recordingId;
    private final int segmentLength;          // 每个 segment 文件的字节大小(= termLength × N)
    private final boolean forceWrites;        // fileSyncLevel > 0: 每次写后 force 数据
    private final boolean forceMetadata;      // fileSyncLevel > 1: 每次写后 force 数据+元数据
    private final UnsafeBuffer checksumBuffer; // checksum 计算用缓冲区(仅启用 checksum 时使用)
    private final Checksum checksum;           // 可选的帧级别校验和(CRC32C 等)
    private final FileChannel archiveDirChannel; // 目录 channel, 用于 fsync 目录(确保新文件可见)
    private final File archiveDir;
    private final CountedErrorHandler countedErrorHandler;
    private final NanoClock nanoClock;
    private final Archive.Context ctx;

    private final ArchiveConductor.Recorder recorder; // 写入统计(bytesWritten、writeTimeNs)

    private long segmentBasePosition; // 当前 segment 文件对应的流起始绝对位置
    private int segmentOffset;        // 当前 segment 文件内的写入字节偏移
    private FileChannel recordingFileChannel; // 当前打开的 segment 文件 channel

    private boolean isClosed = false;

    RecordingWriter(
        final long recordingId,
        final long startPosition,
        final int segmentLength,
        final Image image,
        final Archive.Context ctx,
        final ArchiveConductor.Recorder recorder)
    {
        this.recordingId = recordingId;
        this.archiveDirChannel = ctx.archiveDirChannel();
        this.segmentLength = segmentLength;

        archiveDir = ctx.archiveDir();
        forceWrites = ctx.fileSyncLevel() > 0;
        forceMetadata = ctx.fileSyncLevel() > 1;

        countedErrorHandler = ctx.countedErrorHandler();
        checksumBuffer = ctx.recordChecksumBuffer();
        checksum = ctx.recordChecksum();
        nanoClock = ctx.nanoClock();
        this.ctx = ctx;
        this.recorder = recorder;

        final int termLength = image.termBufferLength();
        final long joinPosition = image.joinPosition();
        segmentBasePosition = segmentFileBasePosition(startPosition, joinPosition, termLength, segmentLength);
        segmentOffset = (int)(joinPosition - segmentBasePosition);
    }

    /**
     * {@inheritDoc}
     * <p>
     * {@link io.aeron.Image#blockPoll} 的回调, 每次收到一批连续帧数据时触发.
     *
     * <p>写入步骤:
     * <ol>
     *   <li>判断是否为 Padding 帧: Padding 帧只写帧头(HEADER_LENGTH), 跳过 payload. </li>
     *   <li>无 checksum: 直接使用 LogBuffer 的底层 ByteBuffer 写入 FileChannel(零拷贝). </li>
     *   <li>有 checksum: 先拷贝到 checksumBuffer, 计算校验和(写入帧的 sessionId 字段), 再写文件. </li>
     *   <li>循环写直到 ByteBuffer 耗尽(FileChannel.write 可能部分写入). </li>
     *   <li>按配置执行 fsync(forceWrites). </li>
     *   <li>更新 segmentOffset; 若超出 segmentLength, 触发文件滚动(onFileRollOver). </li>
     * </ol>
     *
     * @param termBuffer 包含帧数据的 Term 缓冲区
     * @param termOffset 本次块在 termBuffer 中的起始偏移
     * @param length     本次块的字节数(含所有帧, 已对齐)
     * @param sessionId  本次块所属 Image 的 session id
     * @param termId     本次块所属的 term id
     */
    public void onBlock(
        final DirectBuffer termBuffer, final int termOffset, final int length, final int sessionId, final int termId)
    {
        try
        {
            // Padding 帧只保存帧头(32B), payload 无意义, 不写入
            final boolean isPaddingFrame = termBuffer.getShort(typeOffset(termOffset)) == PADDING_FRAME_TYPE;
            final int dataLength = isPaddingFrame ? HEADER_LENGTH : length;
            final ByteBuffer byteBuffer;

            final long startNs = nanoClock.nanoTime();
            if (null == checksum || isPaddingFrame)
            {
                // 零拷贝: 直接使用 LogBuffer(共享内存)的 ByteBuffer, 设置 position/limit 后写 FileChannel
                byteBuffer = termBuffer.byteBuffer();
                byteBuffer.limit(termOffset + dataLength).position(termOffset);
            }
            else
            {
                // 有 checksum: 先复制到 checksumBuffer, 计算并写入校验和(存于 sessionId 字段), 再写文件
                checksumBuffer.putBytes(0, termBuffer, termOffset, dataLength);
                computeChecksum(checksum, checksumBuffer, dataLength);
                byteBuffer = checksumBuffer.byteBuffer();
                byteBuffer.limit(dataLength).position(0);
            }

            // 循环写入 FileChannel(防止部分写入)
            int fileOffset = segmentOffset;
            do
            {
                fileOffset += recordingFileChannel.write(byteBuffer, fileOffset);
            }
            while (byteBuffer.remaining() > 0);

            if (forceWrites)
            {
                // fileSyncLevel > 0: 每次写后刷盘, 保证崩溃可恢复
                recordingFileChannel.force(forceMetadata);
            }

            final long writeTimeNs = nanoClock.nanoTime() - startNs;
            recorder.bytesWritten(dataLength);
            recorder.writeTimeNs(writeTimeNs);

            // 注意: segmentOffset 按原始 length 推进(含 padding), 保持与流位置对齐
            segmentOffset += length;
            if (segmentOffset >= segmentLength)
            {
                // 当前 segment 文件已满, 滚动到下一个文件
                onFileRollOver();
            }
        }
        catch (final ClosedByInterruptException ex)
        {
            close();
            throw new ArchiveException("file closed by interrupt, recording aborted", ex, ArchiveException.GENERIC);
        }
        catch (final IOException ex)
        {
            close();
            checkErrorType(ex, length);
        }
        catch (final Exception ex)
        {
            close();
            LangUtil.rethrowUnchecked(ex);
        }
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        if (!isClosed)
        {
            isClosed = true;
            CloseHelper.close(countedErrorHandler, recordingFileChannel);
        }
    }

    long position()
    {
        return segmentBasePosition + segmentOffset;
    }

    void init() throws IOException
    {
        openRecordingSegmentFile(new File(archiveDir, Archive.segmentFileName(recordingId, segmentBasePosition)));

        if (segmentOffset != 0)
        {
            recordingFileChannel.position(segmentOffset);
        }
    }

    private void computeChecksum(final Checksum checksum, final UnsafeBuffer buffer, final int length)
    {
        final long address = buffer.addressOffset();
        int frameOffset = 0;

        while (frameOffset < length)
        {
            final int alignedLength = align(frameLength(buffer, frameOffset), FRAME_ALIGNMENT);
            final int computedChecksum = checksum.compute(
                address, frameOffset + HEADER_LENGTH, alignedLength - HEADER_LENGTH);
            frameSessionId(buffer, frameOffset, computedChecksum);
            frameOffset += alignedLength;
        }
    }

    private void openRecordingSegmentFile(final File segmentFile)
    {
        RandomAccessFile recordingFile = null;
        try
        {
            recordingFile = new RandomAccessFile(segmentFile, "rw");
            recordingFile.setLength(segmentLength);
            recordingFileChannel = recordingFile.getChannel();
            if (forceWrites && null != archiveDirChannel)
            {
                archiveDirChannel.force(forceMetadata);
            }
        }
        catch (final IOException ex)
        {
            CloseHelper.close(recordingFile);
            close();
            LangUtil.rethrowUnchecked(ex);
        }
    }

    private void onFileRollOver()
    {
        CloseHelper.close(recordingFileChannel);
        segmentOffset = 0;
        segmentBasePosition += segmentLength;

        final File file = new File(archiveDir, Archive.segmentFileName(recordingId, segmentBasePosition));
        if (file.exists())
        {
            throw new ArchiveException("segment file already exists: " + file);
        }

        openRecordingSegmentFile(file);
    }

    private void checkErrorType(final IOException ex, final int writeLength)
    {
        boolean isLowStorageSpace = false;
        IOException suppressed = null;

        try
        {
            isLowStorageSpace = StorageSpaceException.isStorageSpaceError(ex) ||
                ctx.archiveFileStore().getUsableSpace() < writeLength;
        }
        catch (final IOException ex2)
        {
            suppressed = ex2;
        }

        final int errorCode = isLowStorageSpace ? ArchiveException.STORAGE_SPACE : ArchiveException.GENERIC;
        final ArchiveException error = new ArchiveException("java.io.IOException - " + ex.getMessage(), ex, errorCode);

        if (null != suppressed)
        {
            error.addSuppressed(suppressed);
        }

        throw error;
    }
}
