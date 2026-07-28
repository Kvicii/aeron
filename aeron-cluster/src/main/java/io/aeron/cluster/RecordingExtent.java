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

import io.aeron.archive.client.RecordingDescriptorConsumer;

/**
 * The extent covered by a recording in the archive in terms of position and time.
 *
 * @see io.aeron.archive.client.AeronArchive#listRecording(long, RecordingDescriptorConsumer)
 * <p>
 * 查询 Archive 录制信息时的<b>结果承接对象</b>: {@code listRecording} 通过回调返回描述符,
 * 本类实现该回调, 把关心的几个字段抄进公有字段供调用方读取——比让每个调用方各写一个匿名回调省事.
 * <p>
 * 抄的正是重建流所需的全套参数: 起止位置划定数据范围,
 * initialTermId/termBufferLength/mtuLength/sessionId 则是复原一条 Aeron 流的坐标系,
 * {@code RecordingLog.planRecovery} 与 {@code addLogPublication} 都靠它们把新流
 * 精确接续到历史日志的位置上.
 * <p>
 * 可复用: 每次查询覆写字段, 因此<b>不能跨查询持有</b>.
 */
class RecordingExtent implements RecordingDescriptorConsumer
{
    /**
     * Id of the recording.
     */
    public long recordingId;
    /**
     * Start position.
     */
    public long startPosition;
    /**
     * Stop position.
     */
    public long stopPosition;
    /**
     * Initial term id.
     */
    public int initialTermId;
    /**
     * Term buffer length.
     */
    public int termBufferLength;
    /**
     * MTU length.
     */
    public int mtuLength;
    /**
     * Session id.
     */
    public int sessionId;

    public void onRecordingDescriptor(
        final long controlSessionId,
        final long correlationId,
        final long recordingId,
        final long startTimestamp,
        final long stopTimestamp,
        final long startPosition,
        final long stopPosition,
        final int initialTermId,
        final int segmentFileLength,
        final int termBufferLength,
        final int mtuLength,
        final int sessionId,
        final int streamId,
        final String strippedChannel,
        final String originalChannel,
        final String sourceIdentity)
    {
        this.recordingId = recordingId;
        this.startPosition = startPosition;
        this.stopPosition = stopPosition;
        this.initialTermId = initialTermId;
        this.termBufferLength = termBufferLength;
        this.mtuLength = mtuLength;
        this.sessionId = sessionId;
    }

    public String toString()
    {
        return "RecordingExtent{" +
            "recordingId=" + recordingId +
            ", startPosition=" + startPosition +
            ", stopPosition=" + stopPosition +
            ", initialTermId=" + initialTermId +
            ", termBufferLength=" + termBufferLength +
            ", mtuLength=" + mtuLength +
            ", sessionId=" + sessionId +
            '}';
    }
}
