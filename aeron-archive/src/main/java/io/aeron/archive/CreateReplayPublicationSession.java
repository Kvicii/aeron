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

import io.aeron.Aeron;
import io.aeron.Counter;
import io.aeron.ErrorCode;
import io.aeron.ExclusivePublication;
import io.aeron.exceptions.RegistrationException;

import static io.aeron.Aeron.NULL_VALUE;

/**
 * {@link ReplaySession} 的<b>前置会话</b>: 专门负责异步等待回放用的 publication 建好.
 * <p>
 * 之所以单独成一个 Session 而不是在 ReplaySession 里同步等: {@code addPublication} 要往
 * driver 发命令并等回执, 期间不能阻塞 conductor 线程（那会卡住所有其他会话）.
 * 于是把"等待建连"这段拆成一个短命会话, 每轮 poll 一下是否就绪, 就绪后再创建真正的
 * ReplaySession 并把自己标记为 done.
 * <p>
 * 这是 Archive 里把<b>任何可能阻塞的步骤都拆成会话</b>这一模式的典型例子.
 */
final class CreateReplayPublicationSession implements Session
{
    private final long correlationId;
    private final long recordingId;
    private final long replayPosition;
    private final long replayLength;
    private final long startPosition;
    private final long stopPosition;
    private final int segmentFileLength;
    private final int termBufferLength;
    private final int streamId;
    private final String replayChannel;
    private final int replayStreamId;
    private final int fileIoMaxLength;
    private final Aeron aeron;
    private final Counter limitPositionCounter;
    private final ControlSession controlSession;
    private final ArchiveConductor conductor;
    private long publicationRegistrationId = NULL_VALUE;
    private boolean isDone = false;

    CreateReplayPublicationSession(
        final long correlationId,
        final long recordingId,
        final long replayPosition,
        final long replayLength,
        final long startPosition,
        final long stopPosition,
        final int segmentFileLength,
        final int termBufferLength,
        final int streamId,
        final String replayChannel,
        final int replayStreamId,
        final int fileIoMaxLength,
        final Counter limitPositionCounter,
        final Aeron aeron,
        final ControlSession controlSession,
        final ArchiveConductor conductor)
    {
        this.correlationId = correlationId;
        this.recordingId = recordingId;
        this.replayPosition = replayPosition;
        this.replayLength = replayLength;
        this.startPosition = startPosition;
        this.stopPosition = stopPosition;
        this.segmentFileLength = segmentFileLength;
        this.termBufferLength = termBufferLength;
        this.streamId = streamId;
        this.replayChannel = replayChannel;
        this.replayStreamId = replayStreamId;
        this.fileIoMaxLength = fileIoMaxLength;
        this.limitPositionCounter = limitPositionCounter;
        this.aeron = aeron;
        this.controlSession = controlSession;
        this.conductor = conductor;
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        if (NULL_VALUE != publicationRegistrationId)
        {
            aeron.asyncRemovePublication(publicationRegistrationId);
        }
    }

    /**
     * {@inheritDoc}
     */
    public void abort(final String reason)
    {
        isDone = true;
    }

    /**
     * {@inheritDoc}
     */
    public boolean isDone()
    {
        return isDone;
    }

    /**
     * {@inheritDoc}
     */
    public long sessionId()
    {
        return publicationRegistrationId;
    }

    /**
     * {@inheritDoc}
     */
    public int doWork()
    {
        int workCount = 0;

        if (!isDone)
        {
            if (NULL_VALUE == publicationRegistrationId)
            {
                publicationRegistrationId = aeron.asyncAddExclusivePublication(replayChannel, replayStreamId);
                workCount++;
            }

            final ExclusivePublication publication;
            try
            {
                publication = aeron.getExclusivePublication(publicationRegistrationId);
            }
            catch (final Exception ex)
            {
                publicationRegistrationId = NULL_VALUE;
                if (ex instanceof RegistrationException rex &&
                    ErrorCode.RESOURCE_TEMPORARILY_UNAVAILABLE == rex.errorCode())
                {
                    return 0; // retry publication creation after idle
                }

                isDone = true;
                conductor.onReplayEnd();
                final String msg = "failed to create replay publication: " + ex;
                controlSession.sendErrorResponse(correlationId, msg);
                throw ex;
            }

            if (null != publication)
            {
                publicationRegistrationId = NULL_VALUE;
                isDone = true;
                workCount++;

                conductor.newReplaySession(
                    correlationId,
                    recordingId,
                    replayPosition,
                    replayLength,
                    startPosition,
                    stopPosition,
                    segmentFileLength,
                    termBufferLength,
                    streamId,
                    fileIoMaxLength,
                    controlSession,
                    limitPositionCounter,
                    publication);
            }
        }

        return workCount;
    }
}
