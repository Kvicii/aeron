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

import io.aeron.ChannelUri;
import io.aeron.Image;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.client.ClusterException;
import io.aeron.cluster.service.Cluster;
import org.agrona.CloseHelper;
import org.agrona.concurrent.CountedErrorHandler;

/**
 * 一次<b>本地日志重放</b>的过程对象: 把 Archive 里 [startPosition, stopPosition) 这段日志
 * 重新喂给本节点的状态机（共识模块与各服务）, 使其追平到已落盘的位置.
 * <p>
 * 用在选举的 LEADER_REPLAY / FOLLOWER_REPLAY 两个状态: 节点重启或换届后,
 * 日志已持久化的部分可能尚未被服务执行, 必须先补上这段才能对外服务.
 * <p>
 * 做法是让 Archive 把这段录制 replay 成一条<b>普通的 Aeron 流</b>, 本地订阅后
 * 用与实时日志完全相同的 {@link LogAdapter} 消费——重放与实时走同一条代码路径,
 * 这是保证"重放结果与当初实时执行的结果一致"的关键.
 * replay 的 sessionId 由 Archive 分配, 订阅时按它精确匹配, 避免混入其他流.
 */
final class LogReplay
{
    private final AeronArchive archive;
    private final long startPosition;
    private final long stopPosition;
    private final long replaySessionId;
    private final int logSessionId;
    private final ConsensusModuleAgent consensusModuleAgent;
    private final ConsensusModule.Context ctx;
    private final LogAdapter logAdapter;
    private final Subscription logSubscription;

    LogReplay(
        final AeronArchive archive,
        final long recordingId,
        final long startPosition,
        final long stopPosition,
        final LogAdapter logAdapter,
        final ConsensusModule.Context ctx)
    {
        this.archive = archive;
        this.startPosition = startPosition;
        this.stopPosition = stopPosition;
        this.logAdapter = logAdapter;
        this.consensusModuleAgent = logAdapter.consensusModuleAgent();
        this.ctx = ctx;

        final String channel = ctx.replayChannel();
        final int streamId = ctx.replayStreamId();
        final long length = stopPosition - startPosition;
        replaySessionId = archive.startReplay(recordingId, startPosition, length, channel, streamId);
        logSessionId = (int)replaySessionId;
        logSubscription = ctx.aeron().addSubscription(ChannelUri.addSessionId(channel, logSessionId), streamId);
    }

    void close()
    {
        final CountedErrorHandler errorHandler = ctx.countedErrorHandler();
        try
        {
            archive.stopReplay(replaySessionId);
        }
        catch (final RuntimeException ex)
        {
            errorHandler.onError(ex);
        }
        logAdapter.disconnect(errorHandler);
        CloseHelper.close(errorHandler, logSubscription);
    }

    int doWork()
    {
        int workCount = 0;

        if (null == logAdapter.image())
        {
            final Image image = logSubscription.imageBySessionId(logSessionId);
            if (null != image)
            {
                if (image.joinPosition() != startPosition)
                {
                    throw new ClusterException(
                        "joinPosition=" + image.joinPosition() + " expected startPosition=" + startPosition,
                        ClusterException.Category.WARN);
                }

                logAdapter.image(image);
                consensusModuleAgent.awaitServicesReady(
                    logSubscription.channel(),
                    logSubscription.streamId(),
                    logSessionId,
                    startPosition,
                    stopPosition,
                    true,
                    Cluster.Role.FOLLOWER);

                workCount += 1;
            }
        }
        else
        {
            workCount += consensusModuleAgent.replayLogPoll(logAdapter, stopPosition);
        }

        return workCount;
    }

    boolean isDone()
    {
        return logAdapter.position() >= stopPosition &&
            consensusModuleAgent.state() != ConsensusModule.State.SNAPSHOT;
    }

    long position()
    {
        return logAdapter.position();
    }

    public String toString()
    {
        return "LogReplay{" +
            "startPosition=" + startPosition +
            ", stopPosition=" + stopPosition +
            ", replaySessionId=" + replaySessionId +
            ", logSessionId=" + logSessionId +
            ", logSubscription=" + logSubscription +
            ", position=" + position() +
            '}';
    }
}
