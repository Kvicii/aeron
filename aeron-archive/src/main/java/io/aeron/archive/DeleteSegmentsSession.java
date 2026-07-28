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

import io.aeron.archive.client.ArchiveEvent;
import io.aeron.archive.client.ArchiveException;
import org.agrona.ErrorHandler;

import java.io.File;
import java.util.ArrayDeque;

import static io.aeron.Aeron.NULL_VALUE;
import static io.aeron.archive.ArchiveConductor.DELETE_SUFFIX;
import static io.aeron.archive.codecs.RecordingSignal.DELETE;
import static org.agrona.AsciiEncoding.digitCount;
import static org.agrona.AsciiEncoding.parseLongAscii;

/**
 * Session for deleting recording segment files in the background.
 * <p>
 * 删段文件<b>做成一个 Session 分期执行</b>, 而不是在控制请求里同步删完: 一次 purge/truncate 可能涉及
 * 成百上千个文件, 同步删会把 conductor 线程卡住数秒, 期间所有录制与回放都停摆.
 * <p>
 * 做法是先把文件<b>改名加 {@code .del} 后缀</b>(瞬间完成, 逻辑上已删除、不会再被回放读到),
 * 再由本会话每轮删几个真正落地. 崩溃后残留的 {@code .del} 文件在下次启动时清理.
 */
class DeleteSegmentsSession implements Session
{
    private final long recordingId;
    private final long correlationId;
    private final long maxDeletePosition;
    private final ArrayDeque<File> files;
    private final ControlSession controlSession;
    private final ErrorHandler errorHandler;

    enum State
    {
        AWAIT_REPLAYS_STOP, DELETE_FILES, DONE
    }

    private State state;

    DeleteSegmentsSession(
        final long recordingId,
        final long correlationId,
        final ArrayDeque<File> files,
        final ControlSession controlSession,
        final ErrorHandler errorHandler,
        final boolean awaitReplaysStop)
    {
        this.recordingId = recordingId;
        this.correlationId = correlationId;
        this.files = files;
        this.controlSession = controlSession;
        this.errorHandler = errorHandler;

        long maxSegmentPosition = Long.MIN_VALUE;
        final int prefixLength = digitCount(recordingId) + 1;
        for (final File file : files)
        {
            final String name = file.getName();
            final int dotIndex = name.indexOf('.');
            maxSegmentPosition = Math.max(
                maxSegmentPosition, parseLongAscii(name, prefixLength, dotIndex - prefixLength));
        }
        maxDeletePosition = maxSegmentPosition;

        state = awaitReplaysStop ? State.AWAIT_REPLAYS_STOP : State.DELETE_FILES;
    }

    long maxDeletePosition()
    {
        return maxDeletePosition;
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        controlSession.archiveConductor().removeDeleteSegmentsSession(this);
        controlSession.sendSignal(correlationId, recordingId, NULL_VALUE, NULL_VALUE, DELETE);
    }

    /**
     * {@inheritDoc}
     */
    public void abort(final String reason)
    {
    }

    /**
     * {@inheritDoc}
     */
    public boolean isDone()
    {
        return files.isEmpty();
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
    public int doWork()
    {
        return switch (state)
        {
            case AWAIT_REPLAYS_STOP -> doAwaitReplaysStop();
            case DELETE_FILES -> doDeleteFiles();
            case DONE -> 0;
        };
    }

    private int doAwaitReplaysStop()
    {
        if (controlSession.archiveConductor().hasInProgressReplays(recordingId))
        {
            return 0;
        }

        state = State.DELETE_FILES;

        return 1;
    }

    private int doDeleteFiles()
    {
        int workCount = 0;

        final File file = files.pollFirst();
        if (null != file)
        {
            if (!file.delete())
            {
                if (file.exists())
                {
                    onDeleteError(file);
                }
                else if (!file.getName().endsWith(DELETE_SUFFIX))
                {
                    final File renamedFile = new File(file.getParent(), file.getName() + DELETE_SUFFIX);
                    if (!renamedFile.delete() && renamedFile.exists())
                    {
                        onDeleteError(renamedFile);
                    }
                }
            }

            workCount = 1;
        }

        return workCount;
    }

    private void onDeleteError(final File file)
    {
        final String errorMessage = "unable to delete segment file: " + file;
        controlSession.sendErrorResponse(correlationId, ArchiveException.GENERIC, errorMessage);
        errorHandler.onError(new ArchiveEvent(errorMessage));
    }
}
