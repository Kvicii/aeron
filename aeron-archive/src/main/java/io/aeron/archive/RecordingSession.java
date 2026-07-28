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

import io.aeron.*;
import io.aeron.archive.client.ArchiveException;
import org.agrona.CloseHelper;
import org.agrona.LangUtil;
import org.agrona.concurrent.CountedErrorHandler;

import static io.aeron.archive.client.AeronArchive.NULL_POSITION;

/**
 * Consumes an {@link Image} and records data to file using a {@link RecordingWriter}.
 * <p>
 * 一次<b>录制</b>的过程对象: 订阅一条流的 {@link Image}, 把字节落盘成 segment 文件.
 * 这是 Aeron Cluster "日志持久化 = Archive 录制"的实际落点 ——
 * cluster 的 {@code LogPublisher} 往日志流里 offer, 本会话在旁把它录下来,
 * 共识层因此几乎不写存储代码.
 * <p>
 * <b>零拷贝的关键在 {@code image.blockPoll}</b>（而非逐条 poll）:
 * 它一次划出一整块<b>只含完整帧</b>的连续区间, 直接交给 {@link RecordingWriter} 写文件,
 * 中途不解析、不复制、不分配. 见 {@code TermBlockScanner} 的块扫描约束.
 * <p>
 * 状态机四态:
 * <ul>
 *     <li>{@code INIT}: 建 segment 文件与映射, 完成后通报 recording started;</li>
 *     <li>{@code RECORDING}: 稳态, 每轮 blockPoll 一块并推进 recordingPosition 计数器;</li>
 *     <li>{@code INACTIVE}: 流结束（EOS 或 Image 关闭）或出错, 准备收尾;</li>
 *     <li>{@code STOPPED}: 终态, 可被 SessionWorker 回收.</li>
 * </ul>
 * <p>
 * {@code position} 计数器是<b>对外的唯一进度信号</b>: 写进共享内存后, cluster 侧的
 * {@code appendPosition}、复制方的进度观察（{@code RecordingReplication.pollDstRecordingPosition}）
 * 都读它. 因此它必须在数据真正落盘之后才推进 —— 代码里正是先 write 后 setRelease.
 * <p>
 * 出错不抛给上层而是转 INACTIVE 并记下 errorMessage/errorCode: 录制失败是<b>业务结果</b>
 * 而非程序缺陷, 要作为控制响应回给客户端, 让它决定重试还是放弃.
 * 唯一例外是 {@code init()} 里的失败 —— 那时连文件都没建起来, 直接上抛.
 */
class RecordingSession implements Session
{
    @SuppressWarnings("JavadocVariable")
    enum State
    {
        INIT, RECORDING, INACTIVE, STOPPED
    }

    private final boolean isAutoStop;
    private volatile boolean isAborted = false;
    private final long correlationId;
    private final long recordingId;
    private long progressEventPosition;
    private final int blockLengthLimit;
    private final RecordingEventsProxy recordingEventsProxy;
    private final Image image;
    private final Counter position;
    private final RecordingWriter recordingWriter;
    private final String originalChannel;
    private final ControlSession controlSession;
    private final CountedErrorHandler countedErrorHandler;
    private State state = State.INIT;
    private String errorMessage;
    private String abortReason;
    private int errorCode = ArchiveException.GENERIC;

    RecordingSession(
        final long correlationId,
        final long recordingId,
        final long startPosition,
        final int segmentLength,
        final String originalChannel,
        final RecordingEventsProxy recordingEventsProxy,
        final Image image,
        final Counter position,
        final Archive.Context ctx,
        final ControlSession controlSession,
        final boolean isAutoStop,
        final ArchiveConductor.Recorder recorder)
    {
        this.correlationId = correlationId;
        this.recordingId = recordingId;
        this.originalChannel = originalChannel;
        this.recordingEventsProxy = recordingEventsProxy;
        this.image = image;
        this.position = position;
        this.controlSession = controlSession;
        this.isAutoStop = isAutoStop;
        this.countedErrorHandler = ctx.countedErrorHandler();
        this.progressEventPosition = image.joinPosition();

        blockLengthLimit = Math.min(image.termBufferLength(), ctx.fileIoMaxLength());
        recordingWriter = new RecordingWriter(recordingId, startPosition, segmentLength, image, ctx, recorder);
    }

    /**
     * {@inheritDoc}
     */
    public long sessionId()
    {
        return recordingId;
    }

    /**
     * {@inheritDoc}
     */
    public boolean isDone()
    {
        return state == State.STOPPED;
    }

    /**
     * {@inheritDoc}
     */
    public void abort(final String reason)
    {
        abortReason = reason;
        isAborted = true;
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        recordingWriter.close();
        CloseHelper.close(countedErrorHandler, position);
    }

    /**
     * {@inheritDoc}
     */
    public int doWork()
    {
        int workCount = 0;

        if (isAborted)
        {
            state(State.INACTIVE, abortReason);
        }

        if (State.INIT == state)
        {
            workCount += init();
        }

        if (State.RECORDING == state)
        {
            workCount += record();
        }

        if (State.INACTIVE == state)
        {
            state(State.STOPPED, "");
            recordingWriter.close();
            workCount++;

            if (null != recordingEventsProxy)
            {
                recordingEventsProxy.stopped(recordingId, image.joinPosition(), position.getPlain());
            }
        }

        return workCount;
    }

    void abortClose()
    {
        recordingWriter.close();
    }

    long correlationId()
    {
        return correlationId;
    }

    Counter recordingPosition()
    {
        return position;
    }

    long recordedPosition()
    {
        if (position.isClosed())
        {
            return NULL_POSITION;
        }

        return position.get();
    }

    Subscription subscription()
    {
        return image.subscription();
    }

    ControlSession controlSession()
    {
        return controlSession;
    }

    boolean isAutoStop()
    {
        return isAutoStop;
    }

    void sendPendingError()
    {
        if (null != errorMessage)
        {
            controlSession.sendErrorResponse(correlationId, errorCode, errorMessage);
        }
    }

    private int init()
    {
        try
        {
            recordingWriter.init();
        }
        catch (final Exception ex)
        {
            errorMessage = ex.getClass().getName() + ": " + ex.getMessage();
            recordingWriter.close();
            state(State.STOPPED, errorMessage);
            LangUtil.rethrowUnchecked(ex);
        }

        if (null != recordingEventsProxy)
        {
            recordingEventsProxy.started(
                recordingId,
                image.joinPosition(),
                image.sessionId(),
                image.subscription().streamId(),
                originalChannel,
                image.sourceIdentity());
        }
        state(State.RECORDING, "");

        return 1;
    }

    // 录制的稳态一轮
    private int record()
    {
        try
        {
            // blockPoll 一整块直接落盘: 不解析、不复制、不分配
            final int workCount = image.blockPoll(recordingWriter, blockLengthLimit);
            if (workCount > 0)
            {
                // setRelease 必须在 write **之后**: 该计数器是外界判断"数据已持久化到哪"的
                // 唯一依据, 先发布后写会让复制方/cluster 读到尚未落盘的位置
                this.position.setRelease(recordingWriter.position());
            }
            // 没数据可读时才判流是否终结, 顺序不能反 ——
            // 流关闭后缓冲里可能仍有未读完的数据, 先判关闭会丢掉最后一段
            else if (image.isEndOfStream() || image.isClosed())
            {
                state(
                    State.INACTIVE,
                    "image.isEndOfStream=" + image.isEndOfStream() + ", image.isClosed=" + image.isClosed());
            }

            if (null != recordingEventsProxy)
            {
                // 按位置去重, 只在真正前进时才发
                final long recordedPosition = recordingWriter.position();
                if (progressEventPosition < recordedPosition)
                {
                    // 发送失败就不推进游标, 下轮重发 —— 事件通道是尽力而为的, 不能因它阻塞录制
                    if (recordingEventsProxy.progress(recordingId, image.joinPosition(), recordedPosition))
                    {
                        progressEventPosition = recordedPosition;
                    }
                }
            }

            return workCount;
        }
        catch (final ArchiveException ex)
        {
            countedErrorHandler.onError(ex);
            errorMessage = ex.getMessage();
            errorCode = ex.errorCode();
            state(State.INACTIVE, errorMessage);
        }
        catch (final Exception ex)
        {
            countedErrorHandler.onError(ex);
            errorMessage = ex.getClass().getName() + ": " + ex.getMessage();
            state(State.INACTIVE, errorMessage);
        }

        return 1;
    }

    private void state(final State newState, final String reason)
    {
        logStateChange(
            state,
            newState,
            recordingId,
            null != image ? image.position() : NULL_POSITION,
            null == reason ? "" : reason);
        state = newState;
    }

    @SuppressWarnings("unused")
    private void logStateChange(
        final State oldState,
        final State newState,
        final long recordingId,
        final long position,
        final String reason)
    {
        //System.out.println("RecordingSession: " + state + " -> " + newState);
    }
}
