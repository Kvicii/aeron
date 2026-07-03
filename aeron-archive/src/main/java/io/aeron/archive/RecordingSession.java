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
 *
 * <p><b>【RecordingSession 职责】</b>
 * <ul>
 *   <li>一个 RecordingSession 对应一个正在录制的流（Image），生命周期与 Image 绑定。</li>
 *   <li>通过 {@link Image#blockPoll(io.aeron.logbuffer.BlockHandler, int)} 批量读取 LogBuffer 中的帧，
 *       委托给 {@link RecordingWriter} 将数据写入磁盘分段文件（segment file）。</li>
 *   <li>状态机：INIT → RECORDING → INACTIVE → STOPPED</li>
 *   <li>录制进度通过 {@code position} 计数器（共享内存）对外暴露，
 *       可通过 {@link io.aeron.archive.status.RecordingPos} 查询。</li>
 * </ul>
 */
class RecordingSession implements Session
{
    /**
     * 录制会话状态机：
     * INIT       → 初始化，调用 RecordingWriter.init() 打开段文件
     * RECORDING  → 正在录制，循环 blockPoll → 写文件
     * INACTIVE   → 触发停止（EOS / 主动 abort / 错误），等待清理
     * STOPPED    → 终态，资源已释放
     */
    @SuppressWarnings("JavadocVariable")
    enum State
    {
        INIT, RECORDING, INACTIVE, STOPPED
    }

    private final boolean isAutoStop;
    private volatile boolean isAborted = false;  // 外部 abort 标志，volatile 保证跨线程可见
    private final long correlationId;
    private final long recordingId;               // 全局唯一录制 ID，由 Catalog 分配
    private long progressEventPosition;           // 上次发送 progress 事件时的位置，用于去重
    private final int blockLengthLimit;           // 每次 blockPoll 的最大字节数 = min(termLength, fileIoMaxLength)
    private final RecordingEventsProxy recordingEventsProxy;  // 向客户端广播录制事件（started/progress/stopped）
    private final Image image;                    // 被录制的流镜像（对应一个 Publisher）
    private final Counter position;               // 录制进度计数器（写入磁盘的流绝对位置，存于共享内存）
    private final RecordingWriter recordingWriter; // 实际执行磁盘写入的工具类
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
    /**
     * ArchiveConductor 每次 doWork() 都会调用此方法驱动状态机前进。
     *
     * <p>执行顺序：
     * <ol>
     *   <li>检查 abort 标志 → 转 INACTIVE</li>
     *   <li>INIT  → {@link #init()}：打开磁盘段文件，发送 started 事件</li>
     *   <li>RECORDING → {@link #record()}：blockPoll 读 LogBuffer → 写磁盘</li>
     *   <li>INACTIVE → 关闭 RecordingWriter，发送 stopped 事件，转 STOPPED</li>
     * </ol>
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
                // 广播录制停止事件：recordingId、joinPosition（加入时位置）、最终录制位置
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

    /**
     * 核心录制循环：从 Image LogBuffer 批量读取帧并写入磁盘。
     *
     * <p>流程：
     * <ol>
     *   <li>{@link Image#blockPoll} 从 subscriberPosition 开始批量读取最多 blockLengthLimit 字节，
     *       回调 {@link RecordingWriter#onBlock} 将数据写入当前 segment 文件。</li>
     *   <li>写入成功后 setRelease 更新 position 计数器（RecordingPos），
     *       让客户端和 Aeron Cluster 能查询到最新录制进度。</li>
     *   <li>若 Image 已到流末（EOS）或已关闭，转 INACTIVE 结束录制。</li>
     *   <li>定期发送 progress 事件通知客户端录制进度（防止重复发送：progressEventPosition 去重）。</li>
     * </ol>
     */
    private int record()
    {
        try
        {
            // blockPoll：批量读取 LogBuffer 中的帧数据，回调 RecordingWriter.onBlock() 写磁盘
            final int workCount = image.blockPoll(recordingWriter, blockLengthLimit);
            if (workCount > 0)
            {
                // 更新共享内存中的 RecordingPos 计数器，供外部查询录制进度
                this.position.setRelease(recordingWriter.position());
            }
            else if (image.isEndOfStream() || image.isClosed())
            {
                // Image 流结束（Publisher 关闭或网络断开），触发录制停止
                state(
                    State.INACTIVE,
                    "image.isEndOfStream=" + image.isEndOfStream() + ", image.isClosed=" + image.isClosed());
            }

            if (null != recordingEventsProxy)
            {
                final long recordedPosition = recordingWriter.position();
                if (progressEventPosition < recordedPosition)
                {
                    // 发送录制进度事件（offer 可能因背压失败，失败时不更新 progressEventPosition）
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
