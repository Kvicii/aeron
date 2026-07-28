/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *  https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.aeron.archive;

import io.aeron.Counter;
import io.aeron.ExclusivePublication;
import io.aeron.Publication;
import io.aeron.archive.checksum.Checksum;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.logbuffer.LogBufferDescriptor;
import org.agrona.CloseHelper;
import org.agrona.concurrent.CachedEpochClock;
import org.agrona.concurrent.CountedErrorHandler;
import org.agrona.concurrent.NanoClock;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersReader;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.EnumSet;

import static io.aeron.archive.Archive.segmentFileName;
import static io.aeron.logbuffer.FrameDescriptor.FRAME_ALIGNMENT;
import static io.aeron.logbuffer.FrameDescriptor.frameLength;
import static io.aeron.logbuffer.FrameDescriptor.frameSessionId;
import static io.aeron.logbuffer.FrameDescriptor.frameType;
import static io.aeron.protocol.DataHeaderFlyweight.HDR_TYPE_DATA;
import static io.aeron.protocol.DataHeaderFlyweight.HDR_TYPE_PAD;
import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;
import static io.aeron.protocol.DataHeaderFlyweight.SESSION_ID_FIELD_OFFSET;
import static io.aeron.protocol.DataHeaderFlyweight.STREAM_ID_FIELD_OFFSET;
import static io.aeron.protocol.DataHeaderFlyweight.streamId;
import static io.aeron.protocol.DataHeaderFlyweight.termId;
import static io.aeron.protocol.DataHeaderFlyweight.termOffset;
import static java.lang.Math.min;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.nio.file.StandardOpenOption.READ;
import static org.agrona.BitUtil.align;

/**
 * A replay session with a client which works through the required request response flow and streaming of recorded data.
 * The {@link ArchiveConductor} will initiate a session on receiving a ReplayRequest
 * (see {@link io.aeron.archive.codecs.ReplayRequestDecoder}).
 * <p>
 * The session will:
 * <ul>
 * <li>Validate request parameters and respond with appropriate error if unable to replay.</li>
 * <li>Wait for replay publication to connect to the subscriber. If no subscriber appears within
 * {@link Archive.Configuration#CONNECT_TIMEOUT_PROP_NAME} the session will terminate and respond with an error.</li>
 * <li>Once the replay publication is connected an OK response to control client will be sent.</li>
 * <li>Stream recorded data into the publication {@link ExclusivePublication}.</li>
 * <li>If the replay is aborted part way through, send a ReplayAborted message and terminate.</li>
 * </ul>
 * <p>
 * 一次<b>回放</b>的过程对象: 从 segment 文件里读出录制内容, 重新发布成一条 Aeron 流.
 * 与 {@link RecordingSession} 互为逆操作.
 * <p>
 * 它是 Aeron Cluster 三条同步流程的共同落点:
 * <ul>
 *     <li>{@code LogReplay}（本地重放日志尾巴给状态机）;</li>
 *     <li>leader 给落后 follower 开的<b>定向 catchup replay</b>
 *     （见 {@code ConsensusModuleAgent.onCatchupPosition}）;</li>
 *     <li>快照加载（把快照录制放出来给 SnapshotAdapter 解码）.</li>
 * </ul>
 * <p>
 * <b>最需要注意的一点: 回放会改写帧头.</b> 录下来的帧里带着<b>原始</b>的 sessionId/streamId,
 * 而回放要走一条<b>新建的</b> publication（另一个 session、另一个 stream）.
 * 因此 {@link #replay()} 在发送前逐帧把这两个字段就地改写成新 publication 的值.
 * 其余字段（termId、termOffset、帧长、flags）原样保留 —— 这正是"重放与实时经由完全相同的
 * 消费代码路径"得以成立的原因: 接收端看到的是一条格式完全正常的流.
 * <p>
 * 传输用 {@code publication.offerBlock} 整块推送而非逐条 offer: 文件里读出的本就是
 * 连续的完整帧, 无需拆开再组装, 全程零拷贝.
 * <p>
 * <b>live replay（追随中的录制）</b>: {@code limitPosition} 非空时表示源录制仍在增长,
 * 回放会跟着它一直放下去, 而不是到 stopPosition 就停 —— cluster 的 catchup 正是靠这个
 * 从历史无缝过渡到实时.
 * <p>
 * 起始阶段有连接超时保护: publication 上迟迟没有订阅者出现（{@code connectDeadlineMs}）
 * 就放弃并回错误, 避免为一个不存在的消费者空耗资源.
 */
class ReplaySession implements Session, AutoCloseable
{
    @SuppressWarnings("JavadocVariable")
    enum State
    {
        INIT, REPLAY, INACTIVE, DONE
    }

    private static final EnumSet<StandardOpenOption> FILE_OPTIONS = EnumSet.of(READ);

    private final long connectDeadlineMs;
    private final long correlationId;
    private final long sessionId;
    private final long recordingId;
    private final long startPosition;
    private long replayPosition;
    private long stopPosition;
    private long replayLimit;
    private long segmentFileBasePosition;
    private int termBaseSegmentOffset;
    private int termOffset;
    private final int streamId;
    private final int termLength;
    private final int segmentLength;

    private final long replayBufferAddress;
    private final Checksum checksum;

    private final ExclusivePublication publication;
    private final ControlSession controlSession;
    private final CachedEpochClock epochClock;

    private final NanoClock nanoClock;
    final ArchiveConductor.Replayer replayer;
    private final File archiveDir;
    private final CountersReader countersReader;
    private final Counter limitPosition;
    private final UnsafeBuffer replayBuffer;
    private FileChannel fileChannel;
    private File segmentFile;
    private State state = State.INIT;
    private String errorMessage = null;
    private int errorCode;
    private boolean revokePublication;
    private volatile boolean isAborted;

    ReplaySession(
        final long correlationId,
        final long recordingId,
        final long replayPosition,
        final long replayLength,
        final long startPosition,
        final long stopPosition,
        final int segmentFileLength,
        final int termBufferLength,
        final int streamId,
        final long replaySessionId,
        final long connectTimeoutMs,
        final ControlSession controlSession,
        final UnsafeBuffer replayBuffer,
        final File archiveDir,
        final CachedEpochClock epochClock,
        final NanoClock nanoClock,
        final ExclusivePublication publication,
        final CountersReader countersReader,
        final Counter replayLimitPosition,
        final Checksum checksum,
        final ArchiveConductor.Replayer replayer)
    {
        this.controlSession = controlSession;
        this.sessionId = replaySessionId;
        this.correlationId = correlationId;
        this.recordingId = recordingId;
        this.segmentLength = segmentFileLength;
        this.termLength = termBufferLength;
        this.streamId = streamId;
        this.epochClock = epochClock;
        this.nanoClock = nanoClock;
        this.archiveDir = archiveDir;
        this.publication = publication;
        this.countersReader = countersReader;
        this.limitPosition = replayLimitPosition;
        this.replayBuffer = replayBuffer;
        this.replayBufferAddress = replayBuffer.addressOffset();
        this.checksum = checksum;
        this.startPosition = startPosition;
        this.stopPosition = stopPosition;
        this.replayer = replayer;

        segmentFileBasePosition = AeronArchive.segmentFileBasePosition(
            startPosition, replayPosition, termLength, segmentLength);
        this.replayPosition = replayPosition;
        replayLimit = replayPosition + replayLength;

        segmentFile = new File(archiveDir, segmentFileName(recordingId, segmentFileBasePosition));
        connectDeadlineMs = epochClock.time() + connectTimeoutMs;
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        final CountedErrorHandler errorHandler = controlSession.archiveConductor().context().countedErrorHandler();
        if (revokePublication)
        {
            try
            {
                publication.revoke();
            }
            catch (final Exception ex)
            {
                errorHandler.onError(ex);
            }
        }
        else
        {
            CloseHelper.close(errorHandler, publication);
        }
        CloseHelper.close(errorHandler, fileChannel);
    }

    /**
     * {@inheritDoc}
     */
    public long sessionId()
    {
        return sessionId;
    }

    /**
     * {@inheritDoc}
     */
    public int doWork()
    {
        int workCount = 0;

        if (isAborted)
        {
            revokePublication = true;
            state(State.INACTIVE, "replay aborted");
        }

        try
        {
            if (State.INIT == state)
            {
                workCount += init();
            }

            if (State.REPLAY == state)
            {
                workCount += replay();
            }
        }
        catch (final IOException ex)
        {
            raiseError(ex.toString(), ArchiveException.GENERIC, ex);
        }

        if (State.INACTIVE == state)
        {
            closeRecordingSegment();
            state(State.DONE, "");
        }

        return workCount;
    }

    /**
     * {@inheritDoc}
     */
    public void abort(final String reason)
    {
        isAborted = true;
    }

    /**
     * {@inheritDoc}
     */
    public boolean isDone()
    {
        return state == State.DONE;
    }

    long recordingId()
    {
        return recordingId;
    }

    State state()
    {
        return state;
    }

    String replayChannel()
    {
        return publication.channel();
    }

    int replayStreamId()
    {
        return publication.streamId();
    }

    long segmentFileBasePosition()
    {
        return segmentFileBasePosition;
    }

    void sendPendingError()
    {
        if (null != errorMessage)
        {
            onPendingError(sessionId, recordingId, errorMessage);
            controlSession.sendErrorResponse(correlationId, errorCode, errorMessage);
        }
    }

    @SuppressWarnings("unused")
    void onPendingError(final long sessionId, final long recordingId, final String errorMessage)
    {
        // Hook for Agent logging
    }

    // 定位到起始位置并打开对应的 segment 文件
    private int init() throws IOException
    {
        if (null == fileChannel)
        {
            if (!segmentFile.exists())
            {
                // 文件尚不存在是**正常情形**(录制刚开始, 文件还没建好), 等待即可;
                // 只有超时才判错 —— 这与"回放一个正在进行的录制"直接相关
                if (epochClock.time() > connectDeadlineMs)
                {
                    raiseError("recording segment file not created", ArchiveException.GENERIC, null);
                }

                return 0;
            }
            else
            {
                // 位置换算: 录制按 segment 分文件、按 term 分段, 而请求给的是流的绝对 position,
                // 需算出"在哪个 segment 的哪个偏移、属于哪个 term".
                // 因 segmentLength 与 termLength 都是 2 的幂, 除法与取模全折成位运算
                final long startTermBasePosition = startPosition - (startPosition & (termLength - 1));
                final int segmentOffset = (int)((replayPosition - startTermBasePosition) & (segmentLength - 1));
                final int termId = LogBufferDescriptor.computeTermIdFromPosition(
                    replayPosition, publication.positionBitsToShift(), publication.initialTermId());

                openRecordingSegment();

                termOffset = (int)(replayPosition & (termLength - 1));
                termBaseSegmentOffset = segmentOffset - termOffset;

                if (replayPosition > startPosition && replayPosition != stopPosition)
                {
                    // 从流中间起放时, 该位置必须正好落在帧边界上. 不对齐说明请求的 position
                    // 不合法(或文件损坏), 继续放出去只会是一堆乱码
                    if (notHeaderAligned(fileChannel, replayBuffer, segmentOffset, termOffset, termId, streamId))
                    {
                        raiseError("replayPosition=" + framePosition(0) +
                            " does not point to a valid frame", ArchiveException.INVALID_POSITION, null);
                        return 0;
                    }
                }

                controlSession.asyncSendOkResponse(correlationId, sessionId);
            }
        }

        if (!publication.isConnected())
        {
            if (epochClock.time() > connectDeadlineMs)
            {
                raiseError("no connection established for replayChannel=" + publication.channel() +
                    ", replayStreamId=" + publication.streamId(), ArchiveException.GENERIC, null);
            }

            return 0;
        }

        state(State.REPLAY, "");

        return 1;
    }

    @SuppressWarnings("methodlength")
    private int replay() throws IOException
    {
        if (!publication.isConnected())
        {
            // 订阅者掉线: 回放无处可送, 撤销 publication 并结束(不是错误, 客户端可能已放弃)
            revokePublication = true;
            state(State.INACTIVE, "publication is not connected");
            return 0;
        }

        if (startPosition == stopPosition && 0 == replayLimit)
        {
            state(State.INACTIVE, "empty replay");
            return 0;
        }

        // live replay(limitPosition 非空)已追到当前 stopPosition: 本轮源无新增(notExtended 返回 true)则返回 0 等待;
        // 若源又增长, notExtended 会抬高 stopPosition 并返回 false 继续读新数据 —— catchup 从历史无缝续到实时的前提
        if (null != limitPosition && replayPosition >= stopPosition && notExtended(replayPosition, stopPosition))
        {
            return 0;
        }

        if (termOffset == termLength)
        {
            nextTerm();  // 走完一个 term, 切到下一个(可能跨 segment 文件)
        }

        int workCount = 0;
        // 先查窗口再读文件: 订阅端消费不动时干脆不读盘, 让背压一路传导到磁盘 IO,
        // 而不是把数据读进内存干等
        if (publication.availableWindow() > 0)
        {
            final long startNs = nanoClock.nanoTime();
            final int bytesRead = readRecording(stopPosition - replayPosition);
            if (bytesRead > 0)
            {
                final int sessionId = publication.sessionId();
                final int streamId = publication.streamId();
                final int remaining = (int)Math.min(replayLimit - replayPosition, LogBufferDescriptor.TERM_MAX_LENGTH);
                int batchOffset = 0;
                int paddingFrameLength = 0;

                // 扫描这批字节, 逐帧改写头部; batchOffset 停在最后一个**完整**帧的末尾
                while (batchOffset < bytesRead && batchOffset < remaining)
                {
                    final int frameLength = frameLength(replayBuffer, batchOffset);
                    if (frameLength <= 0)
                    {
                        // 录制文件里不该出现空帧长, 出现即文件损坏或位置算错
                        raiseError("unexpected end of recording at position=" + framePosition(batchOffset),
                            ArchiveException.GENERIC, null);
                    }

                    final int frameType = frameType(replayBuffer, batchOffset);
                    final int alignedLength = align(frameLength, FRAME_ALIGNMENT);

                    if (HDR_TYPE_DATA == frameType)
                    {
                        if (batchOffset + alignedLength > bytesRead)
                        {
                            break;  // 帧被这批字节截断了, 留到下轮连着后续字节再发, 绝不发半个帧
                        }

                        if (null != checksum)
                        {
                            verifyChecksum(checksum, batchOffset, alignedLength);
                        }

                        // 关键: 录制时的 session/stream 是**源流**的, 而这里要走一条新建的
                        // replay publication, 故就地改写这两个字段; termId/termOffset/帧长/flags
                        // 全部原样保留, 于是接收端看到的是一条格式完全正常的流
                        replayBuffer.putInt(batchOffset + SESSION_ID_FIELD_OFFSET, sessionId, LITTLE_ENDIAN);
                        replayBuffer.putInt(batchOffset + STREAM_ID_FIELD_OFFSET, streamId, LITTLE_ENDIAN);
                        batchOffset += alignedLength;
                    }
                    else if (HDR_TYPE_PAD == frameType)
                    {
                        // padding 标志 term 结束, 不能混进数据块一起发, 记下来单独处理
                        paddingFrameLength = frameLength;
                        break;
                    }
                }

                final long readTimeNs = nanoClock.nanoTime() - startNs;
                replayer.bytesRead(bytesRead);
                replayer.readTimeNs(readTimeNs);

                if (batchOffset > 0)
                {
                    // 整块推送: 文件里读出的本就是连续完整帧, 无需拆开重组, 全程零拷贝
                    final long position = publication.offerBlock(replayBuffer, 0, batchOffset);
                    if (hasPublicationAdvanced(position, batchOffset))
                    {
                        workCount++;
                    }
                    else
                    {
                        // 数据块没发出去(背压), 那么 padding 也不能发 —— 否则下轮重发数据块时
                        // padding 会被发第二遍, 接收端位置就错位了
                        paddingFrameLength = 0;
                    }
                }

                if (paddingFrameLength > 0)
                {
                    // 用 appendPadding 而非发送真实字节: 接收端只需把位置跨过这段
                    final long position = publication.appendPadding(paddingFrameLength - HEADER_LENGTH);
                    if (hasPublicationAdvanced(position, align(paddingFrameLength, FRAME_ALIGNMENT)))
                    {
                        workCount++;
                    }
                }
            }
        }

        return workCount;
    }

    private String framePosition(final int frameOffset)
    {
        final long pos = segmentFileBasePosition + termBaseSegmentOffset + termOffset + frameOffset;
        return pos +
            " (segmentFilePosition=" + segmentFileBasePosition +
            ", segmentOffset=" + termBaseSegmentOffset +
            ", termOffset=" + termOffset +
            ", frameOffset=" + frameOffset + ")";
    }

    private boolean hasPublicationAdvanced(final long position, final int alignedLength)
    {
        if (position > 0)
        {
            termOffset += alignedLength;
            replayPosition += alignedLength;

            if (replayPosition >= replayLimit)
            {
                state(State.INACTIVE, "position (" + replayPosition + ") past limit (" + replayLimit + ")");
            }

            return true;
        }
        else if (Publication.CLOSED == position || Publication.NOT_CONNECTED == position)
        {
            revokePublication = true;
            state(State.INACTIVE, "stream closed before replay complete");
        }

        return false;
    }

    private void verifyChecksum(final Checksum checksum, final int frameOffset, final int alignedLength)
    {
        final int computedChecksum = checksum.compute(
            replayBufferAddress, frameOffset + HEADER_LENGTH, alignedLength - HEADER_LENGTH);
        final int recordedChecksum = frameSessionId(replayBuffer, frameOffset);

        if (computedChecksum != recordedChecksum)
        {
            final String message = "CRC checksum mismatch at position=" + framePosition(frameOffset) +
                ": recorded checksum=" + recordedChecksum + ", computed checksum=" + computedChecksum;
            raiseError(message, ArchiveException.GENERIC, null);
        }
    }

    private int readRecording(final long availableReplay) throws IOException
    {
        final int limit = min((int)min(availableReplay, replayBuffer.capacity()), termLength - termOffset);
        final ByteBuffer byteBuffer = replayBuffer.byteBuffer();
        byteBuffer.clear().limit(limit);

        int position = termBaseSegmentOffset + termOffset;
        do
        {
            final int bytesRead = fileChannel.read(byteBuffer, position);
            if (bytesRead <= 0)
            {
                break;
            }

            position += bytesRead;
        }
        while (byteBuffer.remaining() > 0);

        return limit;
    }

    private void raiseError(final String errorMessage, final int errorCode, final Throwable cause)
    {
        revokePublication = true;
        this.errorCode = errorCode;
        this.errorMessage = errorMessage +
            ", recordingId=" + recordingId +
            ", replaySessionId=" + sessionId +
            ", segmentFile=" + segmentFileName(recordingId, segmentFileBasePosition);
        state(State.INACTIVE, errorMessage);
        throw new ArchiveException(this.errorMessage, cause, errorCode);
    }

    private boolean notExtended(final long replayPosition, final long oldStopPosition)
    {
        final Counter limitPosition = this.limitPosition;
        final long currentLimitPosition = limitPosition.get();
        long newStopPosition = oldStopPosition;

        if (limitPosition.isClosed())
        {
            if (countersReader.getCounterRegistrationId(limitPosition.id()) == limitPosition.registrationId())
            {
                replayLimit = currentLimitPosition;
                newStopPosition = Math.max(oldStopPosition, currentLimitPosition);
            }
            else if (replayLimit >= oldStopPosition)
            {
                replayLimit = oldStopPosition;
            }
        }
        else
        {
            newStopPosition = currentLimitPosition;
        }

        if (replayPosition >= replayLimit)
        {
            state(State.INACTIVE, "position (" + replayPosition + ") past limit (" + replayLimit + ") (notExtended)");
        }
        else if (newStopPosition > oldStopPosition)
        {
            stopPosition = newStopPosition;
            return false;
        }

        return true;
    }

    private void nextTerm() throws IOException
    {
        termOffset = 0;
        termBaseSegmentOffset += termLength;

        if (termBaseSegmentOffset == segmentLength)
        {
            closeRecordingSegment();
            segmentFileBasePosition += segmentLength;
            openRecordingSegment();
            termBaseSegmentOffset = 0;
        }
    }

    private void closeRecordingSegment()
    {
        CloseHelper.close(fileChannel);
        fileChannel = null;
        segmentFile = null;
    }

    private void openRecordingSegment() throws IOException
    {
        if (null == segmentFile)
        {
            final String segmentFileName = segmentFileName(recordingId, segmentFileBasePosition);
            segmentFile = new File(archiveDir, segmentFileName);

            if (!segmentFile.exists())
            {
                raiseError("recording segment not found", ArchiveException.GENERIC, null);
                return;
            }
        }

        fileChannel = FileChannel.open(segmentFile.toPath(), FILE_OPTIONS);
    }

    static boolean notHeaderAligned(
        final FileChannel channel,
        final UnsafeBuffer buffer,
        final int segmentOffset,
        final int termOffset,
        final int termId,
        final int streamId) throws IOException
    {
        final ByteBuffer byteBuffer = buffer.byteBuffer();
        byteBuffer.clear().limit(HEADER_LENGTH);
        if (HEADER_LENGTH != channel.read(byteBuffer, segmentOffset))
        {
            throw new IOException("failed to read fragment header");
        }

        return isInvalidHeader(buffer, streamId, termId, termOffset);
    }

    private void state(final State newState, final String reason)
    {
        logStateChange(state, newState, sessionId, recordingId, replayPosition, null == reason ? "" : reason);
        state = newState;
    }

    @SuppressWarnings("unused")
    private void logStateChange(
        final State oldState,
        final State newState,
        final long sessionId,
        final long recordingId,
        final long position,
        final String reason)
    {
        //System.out.println("ReplaySession: " + state + " -> " + newState);
    }

    static boolean isInvalidHeader(
        final UnsafeBuffer buffer, final int streamId, final int termId, final int termOffset)
    {
        return
            termOffset(buffer, 0) != termOffset ||
            termId(buffer, 0) != termId ||
            streamId(buffer, 0) != streamId;
    }
}
