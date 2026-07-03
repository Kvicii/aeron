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
package io.aeron;

import io.aeron.logbuffer.BufferClaim;
import io.aeron.logbuffer.LogBufferDescriptor;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.ReadablePosition;

import static io.aeron.logbuffer.FrameDescriptor.*;
import static io.aeron.logbuffer.LogBufferDescriptor.*;
import static io.aeron.protocol.DataHeaderFlyweight.*;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.agrona.BitUtil.SIZE_OF_LONG;
import static org.agrona.BitUtil.align;

@SuppressWarnings("unused")
abstract class ExclusivePublicationLhsPadding extends Publication
{
    byte p000, p001, p002, p003, p004, p005, p006, p007, p008, p009, p010, p011, p012, p013, p014, p015;
    byte p016, p017, p018, p019, p020, p021, p022, p023, p024, p025, p026, p027, p028, p029, p030, p031;
    byte p032, p033, p034, p035, p036, p037, p038, p039, p040, p041, p042, p043, p044, p045, p046, p047;
    byte p048, p049, p050, p051, p052, p053, p054, p055, p056, p057, p058, p059, p060, p061, p062, p063;

    ExclusivePublicationLhsPadding(
        final ClientConductor clientConductor,
        final String channel,
        final int streamId,
        final int sessionId,
        final ReadablePosition positionLimit,
        final int channelStatusId,
        final LogBuffers logBuffers,
        final long originalRegistrationId,
        final long registrationId)
    {
        super(
            clientConductor,
            channel,
            streamId,
            sessionId,
            positionLimit,
            channelStatusId,
            logBuffers,
            originalRegistrationId,
            registrationId);
    }
}

abstract class ExclusivePublicationValues extends ExclusivePublicationLhsPadding
{
    // 当前 Term 内的写入偏移量（字节），每次 offer 后向后移动
    int termOffset;
    // 当前正在写入的 Term ID
    int termId;
    // 当前活跃的 Term 分区下标（0/1/2 轮转）
    int activePartitionIndex;
    // 当前 Term 起始位置的流绝对偏移（termBeginPosition + termOffset = 当前流位置）
    long termBeginPosition;

    ExclusivePublicationValues(
        final ClientConductor clientConductor,
        final String channel,
        final int streamId,
        final int sessionId,
        final ReadablePosition positionLimit,
        final int channelStatusId,
        final LogBuffers logBuffers,
        final long originalRegistrationId,
        final long registrationId)
    {
        super(
            clientConductor,
            channel,
            streamId,
            sessionId,
            positionLimit,
            channelStatusId,
            logBuffers,
            originalRegistrationId,
            registrationId);
    }
}

/**
 * Aeron publisher API for sending messages to subscribers of a given channel and streamId pair. ExclusivePublications
 * each get their own session id so multiple can be concurrently active on the same media driver as independent streams.
 * <p>
 * {@link ExclusivePublication}s are created via the {@link Aeron#addExclusivePublication(String, int)} method,
 * and messages are sent via one of the {@link #offer(DirectBuffer)} methods, or a
 * {@link #tryClaim(int, BufferClaim)} and {@link BufferClaim#commit()} method combination.
 * <p>
 * {@link ExclusivePublication}s have the potential to provide greater throughput than the default {@link Publication}
 * which supports concurrent access.
 * <p>
 * The APIs for tryClaim and offer are non-blocking.
 * <p>
 * <b>Note:</b> Instances are NOT threadsafe for offer and tryClaim methods but are for the others.
 *
 * <p><b>【ExclusivePublication 写入原理】</b>
 * <ul>
 *   <li>单线程独占写入，不需要 CAS 争抢 tail，直接在本地维护 termOffset/termId/activePartitionIndex。</li>
 *   <li>写入流程：检查 position &lt; positionLimit → 写帧头 → 拷贝 payload → ordered 写帧长（使消息对 Sender 可见）。</li>
 *   <li>Term 写满时触发 rotateTerm()：切换到下一个分区，更新 activeTermCount，Sender 会随之扫描新 Term。</li>
 *   <li>大消息自动分片（appendFragmentedMessage）：每个 fragment ≤ maxPayloadLength，首帧标 BEGIN，末帧标 END。</li>
 *   <li>tryClaim()：零拷贝写入——直接获取 Term 内的内存段，调用方自行填充后 commit() 使其可见。</li>
 * </ul>
 *
 * @see Aeron#addExclusivePublication(String, int)
 */
public final class ExclusivePublication extends ExclusivePublicationValues
{
    byte p064, p065, p066, p067, p068, p069, p070, p071, p072, p073, p074, p075, p076, p077, p078, p079;
    byte p080, p081, p082, p083, p084, p085, p086, p087, p088, p089, p090, p091, p092, p093, p094, p095;
    byte p096, p097, p098, p099, p100, p101, p102, p103, p104, p105, p106, p107, p108, p109, p110, p111;
    byte p112, p113, p114, p115, p116, p117, p118, p119, p120, p121, p122, p123, p124, p125, p126, p127;

    ExclusivePublication(
        final ClientConductor clientConductor,
        final String channel,
        final int streamId,
        final int sessionId,
        final ReadablePosition positionLimit,
        final int channelStatusId,
        final LogBuffers logBuffers,
        final long originalRegistrationId,
        final long registrationId)
    {
        super(
            clientConductor,
            channel,
            streamId,
            sessionId,
            positionLimit,
            channelStatusId,
            logBuffers,
            originalRegistrationId,
            registrationId);

        final UnsafeBuffer logMetaDataBuffer = logBuffers.metaDataBuffer();
        final int termCount = activeTermCount(logMetaDataBuffer);
        final int index = indexByTermCount(termCount);
        activePartitionIndex = index;

        final long rawTail = rawTail(logMetaDataBuffer, index);
        termId = LogBufferDescriptor.termId(rawTail);
        termOffset = LogBufferDescriptor.termOffset(rawTail);
        termBeginPosition = computeTermBeginPosition(termId, positionBitsToShift, initialTermId);
    }

    /**
     * Mark the publication to be revoked when {@link #close()} is called.  See  {@link #revoke()}
     */
    public void revokeOnClose()
    {
        revokeOnClose = true;
    }

    /**
     * Immediately revoke and {@link #close()} the publication.
     *
     * Revoking disposes of resources as soon as possible. On the publication side the log buffer won't linger,
     * while on the subscription side the image will go unavailable without requiring all data to be drained.
     * Hence, it should be used only when it's known that all subscribers have received all the data,
     * or if it doesn't matter if they have.
     */
    public void revoke()
    {
        if (!isClosed)
        {
            revokeOnClose = true;
            close();
        }
    }

    /**
     * {@inheritDoc}
     */
    public long position()
    {
        if (isClosed)
        {
            return CLOSED;
        }

        return termBeginPosition + termOffset;
    }

    /**
     * {@inheritDoc}
     */
    public long availableWindow()
    {
        if (isClosed)
        {
            return CLOSED;
        }

        return positionLimit.getVolatile() - (termBeginPosition + termOffset);
    }

    /**
     * The current term-id of the publication.
     *
     * @return the current term-id of the publication.
     */
    public int termId()
    {
        return termId;
    }

    /**
     * The current term-offset of the publication.
     *
     * @return the current term-offset of the publication.
     */
    public int termOffset()
    {
        return termOffset;
    }

    /**
     * Non-blocking publish of a partial buffer containing a message.
     *
     * @param buffer                containing message.
     * @param offset                offset in the buffer at which the encoded message begins.
     * @param length                in bytes of the encoded message.
     * @param reservedValueSupplier {@link ReservedValueSupplier} for the frame.
     * @return The new stream position, otherwise a negative error value of {@link #NOT_CONNECTED},
     * {@link #BACK_PRESSURED}, {@link #ADMIN_ACTION}, {@link #CLOSED}, or {@link #MAX_POSITION_EXCEEDED}.
     */
    public long offer(
        final DirectBuffer buffer,
        final int offset,
        final int length,
        final ReservedValueSupplier reservedValueSupplier)
    {
        long newPosition = CLOSED;
        if (!isClosed)
        {
            // 读取 MediaDriver 维护的流量控制上限（背压边界）
            final long limit = positionLimit.getVolatile();
            // 当前写入流的绝对位置 = Term 起始 + Term 内偏移
            final long position = termBeginPosition + termOffset;

            if (position < limit)
            {
                // 计算当前 Term 的 tail counter 在元数据 buffer 中的偏移地址
                final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (activePartitionIndex * SIZE_OF_LONG);
                final UnsafeBuffer termBuffer = termBuffers[activePartitionIndex];
                final int result;

                if (length <= maxPayloadLength)
                {
                    // 消息 ≤ MTU payload，直接写入单帧（非分片）
                    checkPositiveLength(length);
                    result = appendUnfragmentedMessage(
                        tailCounterOffset, termBuffer, buffer, offset, length, reservedValueSupplier);
                }
                else
                {
                    // 消息 > MTU payload，拆分为多个 fragment 依次写入
                    checkMaxMessageLength(length);
                    result = appendFragmentedMessage(
                        termBuffer, tailCounterOffset, buffer, offset, length, reservedValueSupplier);
                }

                // 根据写入结果更新本地 termOffset，或触发 Term 轮转
                newPosition = newPosition(result);
            }
            else
            {
                // 超出 positionLimit，返回背压或未连接状态
                newPosition = backPressureStatus(position, length);
            }
        }

        return newPosition;
    }

    /**
     * Non-blocking publish of a message composed of two parts, e.g. a header and encapsulated payload.
     *
     * @param bufferOne             containing the first part of the message.
     * @param offsetOne             at which the first part of the message begins.
     * @param lengthOne             of the first part of the message.
     * @param bufferTwo             containing the second part of the message.
     * @param offsetTwo             at which the second part of the message begins.
     * @param lengthTwo             of the second part of the message.
     * @param reservedValueSupplier {@link ReservedValueSupplier} for the frame.
     * @return The new stream position, otherwise a negative error value of {@link #NOT_CONNECTED},
     * {@link #BACK_PRESSURED}, {@link #ADMIN_ACTION}, {@link #CLOSED}, or {@link #MAX_POSITION_EXCEEDED}.
     */
    public long offer(
        final DirectBuffer bufferOne,
        final int offsetOne,
        final int lengthOne,
        final DirectBuffer bufferTwo,
        final int offsetTwo,
        final int lengthTwo,
        final ReservedValueSupplier reservedValueSupplier)
    {
        long newPosition = CLOSED;
        if (!isClosed)
        {
            final long limit = positionLimit.getVolatile();
            final long position = termBeginPosition + termOffset;
            final int length = validateAndComputeLength(lengthOne, lengthTwo);

            if (position < limit)
            {
                final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (activePartitionIndex * SIZE_OF_LONG);
                final UnsafeBuffer termBuffer = termBuffers[activePartitionIndex];
                final int result;

                if (length <= maxPayloadLength)
                {
                    checkPositiveLength(length);
                    result = appendUnfragmentedMessage(
                        termBuffer,
                        tailCounterOffset,
                        bufferOne, offsetOne, lengthOne,
                        bufferTwo, offsetTwo, lengthTwo,
                        reservedValueSupplier);
                }
                else
                {
                    checkMaxMessageLength(length);
                    result = appendFragmentedMessage(
                        termBuffer,
                        tailCounterOffset,
                        bufferOne, offsetOne, lengthOne,
                        bufferTwo, offsetTwo, lengthTwo,
                        maxPayloadLength,
                        reservedValueSupplier);
                }

                newPosition = newPosition(result);
            }
            else
            {
                newPosition = backPressureStatus(position, length);
            }
        }

        return newPosition;
    }

    /**
     * Non-blocking publish by gathering buffer vectors into a message.
     *
     * @param vectors               which make up the message.
     * @param reservedValueSupplier {@link ReservedValueSupplier} for the frame.
     * @return The new stream position, otherwise a negative error value of {@link #NOT_CONNECTED},
     * {@link #BACK_PRESSURED}, {@link #ADMIN_ACTION}, {@link #CLOSED}, or {@link #MAX_POSITION_EXCEEDED}.
     */
    public long offer(final DirectBufferVector[] vectors, final ReservedValueSupplier reservedValueSupplier)
    {
        final int length = DirectBufferVector.validateAndComputeLength(vectors);
        long newPosition = CLOSED;

        if (!isClosed)
        {
            final long limit = positionLimit.getVolatile();
            final long position = termBeginPosition + termOffset;

            if (position < limit)
            {
                final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (activePartitionIndex * SIZE_OF_LONG);
                final UnsafeBuffer termBuffer = termBuffers[activePartitionIndex];
                final int result;

                if (length <= maxPayloadLength)
                {
                    result = appendUnfragmentedMessage(
                        termBuffer, tailCounterOffset, vectors, length, reservedValueSupplier);
                }
                else
                {
                    checkMaxMessageLength(length);
                    result = appendFragmentedMessage(
                        termBuffer, tailCounterOffset, vectors, length, reservedValueSupplier);
                }

                newPosition = newPosition(result);
            }
            else
            {
                newPosition = backPressureStatus(position, length);
            }
        }

        return newPosition;
    }

    /**
     * Try to claim a range in the publication log into which a message can be written with zero copy semantics.
     * Once the message has been written then {@link BufferClaim#commit()} should be called thus making it
     * available.
     * <p>
     * <b>Note:</b> This method can only be used for message lengths less than MTU length minus header.
     * If the claim is held after the publication is closed, or the client dies, then it will be unblocked to reach
     * end-of-stream (EOS).
     * <pre>{@code
     *     final BufferClaim bufferClaim = new BufferClaim();
     *
     *     if (publication.tryClaim(messageLength, bufferClaim) > 0L)
     *     {
     *         try
     *         {
     *              final MutableDirectBuffer buffer = bufferClaim.buffer();
     *              final int offset = bufferClaim.offset();
     *
     *              // Work with buffer directly or wrap with a flyweight
     *         }
     *         finally
     *         {
     *             bufferClaim.commit();
     *         }
     *     }
     * }</pre>
     *
     * @param length      of the range to claim, in bytes.
     * @param bufferClaim to be populated if the claim succeeds.
     * @return The new stream position, otherwise a negative error value of {@link #NOT_CONNECTED},
     * {@link #BACK_PRESSURED}, {@link #ADMIN_ACTION}, {@link #CLOSED}, or {@link #MAX_POSITION_EXCEEDED}.
     * @throws IllegalArgumentException if the length is greater than {@link #maxPayloadLength()} within an MTU.
     * @see BufferClaim#commit()
     * @see BufferClaim#abort()
     */
    public long tryClaim(final int length, final BufferClaim bufferClaim)
    {
        // 校验 payload 长度落在 [0, maxPayloadLength]。maxPayloadLength = MTU - header，
        // 即单个 frame 能容纳的最大 payload：tryClaim 是不分片的零拷贝路径，只能声明放得进
        // 一个 frame 的小消息，超长直接抛 IllegalArgumentException（要分片需改用 offer）。
        checkPayloadLength(length);
        long newPosition = CLOSED;                                 // 默认 CLOSED，仅在未关闭时被覆盖

        if (!isClosed)
        {
            // positionLimit：消费端推进 + 接收窗口经共享内存 Counter 反馈出的“可写到的上限位置”。
            final long limit = positionLimit.getVolatile();
            final long position = termBeginPosition + termOffset;  // 当前流绝对位置 = Term 起点 + Term 内偏移

            if (position < limit)
            {
                // 未触达流控上限：在当前活跃 Term 上声明一段空间。
                final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (activePartitionIndex * SIZE_OF_LONG);
                final UnsafeBuffer termBuffer = termBuffers[activePartitionIndex];

                // claim 内部：原子推进 tail 占位 → 写 header（frameLength 先写成负值，标记“在途未就绪”）
                // → 把这段 wrap 进 bufferClaim 交给调用方填 payload。返回新的 termOffset 或负的哨兵。
                final int result = claim(termBuffer, tailCounterOffset, length, bufferClaim);

                // 把 claim 结果翻成对外流位置：result>0 返回新位置；Term 写满则已轮转、返回 ADMIN_ACTION；
                // 触达位置上限返回 MAX_POSITION_EXCEEDED（详见 newPosition）。
                newPosition = newPosition(result);
            }
            else
            {
                // 触达 positionLimit：按情况返回 MAX_POSITION_EXCEEDED / BACK_PRESSURED（已连接但被背压）/
                // NOT_CONNECTED（无订阅者）。
                newPosition = backPressureStatus(position, length);
            }
        }

        // 仅当返回值 > 0 才算声明成功：调用方据此用 bufferClaim.buffer() 写数据，最后必须 commit()（或 abort()）。
        // 否则为 CLOSED / BACK_PRESSURED / NOT_CONNECTED / ADMIN_ACTION / MAX_POSITION_EXCEEDED 之一，应重试或处理。
        return newPosition;
    }

    /**
     * Append a padding record to log of a given length to make up the log to a position.
     *
     * @param length of the range to claim, in bytes.
     * @return The new stream position, otherwise a negative error value of {@link #NOT_CONNECTED},
     * {@link #BACK_PRESSURED}, {@link #ADMIN_ACTION}, {@link #CLOSED}, or {@link #MAX_POSITION_EXCEEDED}.
     * @throws IllegalArgumentException if the length is greater than {@link #maxMessageLength() framed}.
     */
    public long appendPadding(final int length)
    {
        if (length > maxFramedLength)
        {
            throw new IllegalArgumentException(
                "padding exceeds maxFramedLength of " + maxFramedLength + ", length=" + length);
        }

        long newPosition = CLOSED;
        if (!isClosed)
        {
            final long limit = positionLimit.getVolatile();
            final long position = termBeginPosition + termOffset;

            if (position < limit)
            {
                checkPositiveLength(length);
                final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (activePartitionIndex * SIZE_OF_LONG);
                final UnsafeBuffer termBuffer = termBuffers[activePartitionIndex];
                final int result = appendPadding(termBuffer, tailCounterOffset, length);

                newPosition = newPosition(result);
            }
            else
            {
                newPosition = backPressureStatus(position, length);
            }
        }

        return newPosition;
    }

    /**
     * Offer a block of pre-formatted message fragments directly into the current term.
     *
     * @param buffer containing the pre-formatted block of message fragments.
     * @param offset offset in the buffer at which the first fragment begins.
     * @param length in bytes of the encoded block.
     * @return The new stream position, otherwise a negative error value of {@link #NOT_CONNECTED},
     * {@link #BACK_PRESSURED}, {@link #ADMIN_ACTION}, {@link #CLOSED}, or {@link #MAX_POSITION_EXCEEDED}.
     * @throws IllegalArgumentException if the length is greater than remaining size of the current term.
     * @throws IllegalArgumentException if the first frame within the block is not properly formatted, i.e. if the
     *                                  {@code streamId} is not equal to the value returned by the {@link #streamId()}
     *                                  method or if the {@code sessionId} is not equal to the value returned by the
     *                                  {@link #sessionId()} method or if the frame type is not equal to the
     *                                  {@link io.aeron.protocol.HeaderFlyweight#HDR_TYPE_DATA}.
     */
    public long offerBlock(final MutableDirectBuffer buffer, final int offset, final int length)
    {
        if (isClosed)
        {
            return CLOSED;
        }

        if (termOffset >= termBufferLength)
        {
            rotateTerm();
        }

        final long limit = positionLimit.getVolatile();
        final long position = termBeginPosition + termOffset;

        if (position < limit)
        {
            checkBlockLength(length);
            checkFirstFrame(buffer, offset);

            final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (activePartitionIndex * SIZE_OF_LONG);
            final UnsafeBuffer termBuffer = termBuffers[activePartitionIndex];
            final int result = appendBlock(termBuffer, tailCounterOffset, buffer, offset, length);

            return newPosition(result);
        }
        else
        {
            return backPressureStatus(position, length);
        }
    }

    private void checkBlockLength(final int length)
    {
        final int remaining = termBufferLength - termOffset;
        if (length > remaining)
        {
            throw new IllegalArgumentException(
                "invalid block length " + length + ", remaining space in term is " + remaining);
        }
    }

    private void checkFirstFrame(final MutableDirectBuffer buffer, final int offset)
    {
        final int frameType = HDR_TYPE_DATA;
        final int blockTermOffset = buffer.getInt(offset + TERM_OFFSET_FIELD_OFFSET, LITTLE_ENDIAN);
        final int blockSessionId = buffer.getInt(offset + SESSION_ID_FIELD_OFFSET, LITTLE_ENDIAN);
        final int blockStreamId = buffer.getInt(offset + STREAM_ID_FIELD_OFFSET, LITTLE_ENDIAN);
        final int blockTermId = buffer.getInt(offset + TERM_ID_FIELD_OFFSET, LITTLE_ENDIAN);
        final int blockFrameType = buffer.getShort(offset + TYPE_FIELD_OFFSET, LITTLE_ENDIAN) & 0xFFFF;

        if (blockTermOffset != termOffset ||
            blockSessionId != sessionId ||
            blockStreamId != streamId ||
            blockTermId != termId ||
            frameType != blockFrameType)
        {
            throw new IllegalArgumentException("improperly formatted block:" +
                " termOffset=" + blockTermOffset + " (expected=" + termOffset + ")," +
                " sessionId=" + blockSessionId + " (expected=" + sessionId + ")," +
                " streamId=" + blockStreamId + " (expected=" + streamId + ")," +
                " termId=" + blockTermId + " (expected=" + termId + ")," +
                " frameType=" + blockFrameType + " (expected=" + frameType + ")");
        }
    }

    /**
     * 根据写入结果更新本地状态或触发 Term 轮转。
     * - resultingOffset > 0：正常写入，更新 termOffset 并返回新的流绝对位置。
     * - resultingOffset <= 0（即 -1）：Term 已满，触发轮转并返回 ADMIN_ACTION。
     */
    private long newPosition(final int resultingOffset)
    {
        if (resultingOffset > 0)
        {
            // 正常写入：更新本地 termOffset，返回新的流绝对位置（供调用方判断进度）
            termOffset = resultingOffset;
            return termBeginPosition + resultingOffset;
        }

        //   position:  0        L        2L       3L       4L
        //             |--------|--------|--------|--------|---
        //             | Term 0 | Term 1 | Term 2 | Term 3 |
        //             ↑        ↑        ↑        ↑
        //          起点0     起点L     起点2L    起点3L
        //          (L = termBufferLength)
        // 下一个 term 的起点会不会超过上流位置上限
        if ((termBeginPosition + termBufferLength) >= maxPossiblePosition)
        {
            return MAX_POSITION_EXCEEDED;
        }

        // Term 写满，执行轮转后返回 ADMIN_ACTION，调用方应立即重试
        rotateTerm();

        return ADMIN_ACTION;
    }

    /**
     * Term 轮转：切换到下一个分区（3 个 Term 循环使用），并通知 Driver。
     *
     * <p>Aeron 使用 3 个等长的 Term Buffer 轮转，当前 Term 写满后：
     * <ol>
     *   <li>activePartitionIndex 移到下一个分区（(index+1) % 3）。</li>
     *   <li>termOffset 归零，termId 自增，termBeginPosition 累加 termBufferLength。</li>
     *   <li>初始化新 Term 的 tail counter，并 ordered 更新 activeTermCount。</li>
     *   <li>Driver 的 Sender 通过 activeTermCount 感知轮转，切换到新 Term 继续发送。</li>
     * </ol>
     */
    private void rotateTerm()
    {
        final int nextIndex = nextPartitionIndex(activePartitionIndex);
        final int nextTermId = termId + 1;

        activePartitionIndex = nextIndex;
        termOffset = 0;
        termId = nextTermId;
        termBeginPosition += termBufferLength;

        final int termCount = nextTermId - initialTermId;

        // 初始化新 Term 的 tail，将 termId 编码进 tail counter 的高 32 位
        initialiseTailWithTermId(logMetaDataBuffer, nextIndex, nextTermId);
        // ordered 写入 activeTermCount，Driver Sender 通过此计数感知 Term 轮转
        activeTermCountOrdered(logMetaDataBuffer, termCount);
    }

    private int handleEndOfLog(final UnsafeBuffer termBuffer, final int termLength)
    {
        if (termOffset < termLength)
        {
            final int offset = termOffset;
            final int paddingLength = termLength - offset;
            headerWriter.write(termBuffer, offset, paddingLength, termId);
            frameType(termBuffer, offset, PADDING_FRAME_TYPE);
            frameLengthOrdered(termBuffer, offset, paddingLength);
        }

        return -1;
    }

    /**
     * 非分片消息写入：单条消息 ≤ maxPayloadLength，只需写一帧。
     *
     * <p>写入步骤：
     * <ol>
     *   <li>计算对齐后帧长，提前更新 tailCounter（令 Sender 知晓新 tail 位置）。</li>
     *   <li>若 resultingOffset 超出 Term 末尾，写入 Padding 帧并返回 -1（触发 Term 轮转）。</li>
     *   <li>否则：写帧头 → 拷贝 payload → 可选写 reservedValue →
     *       最后用 ordered 写入帧长（frameLength），这是使帧对 Sender 可见的"发布"操作。</li>
     * </ol>
     * 关键：帧长字段是 Sender/Reader 判断帧是否就绪的唯一依据，必须最后写且用 ordered 保证可见性。
     */
    private int appendUnfragmentedMessage(
        final int tailCounterOffset,
        final UnsafeBuffer termBuffer,
        final DirectBuffer srcBuffer,
        final int srcOffset,
        final int length,
        final ReservedValueSupplier reservedValueSupplier)
    {
        final int frameLength = length + HEADER_LENGTH;
        final int alignedLength = align(frameLength, FRAME_ALIGNMENT);
        final int termLength = termBuffer.capacity();

        // 预先推进 tail：先占位，再填充内容
        int resultingOffset = termOffset + alignedLength;
        logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, resultingOffset));

        if (resultingOffset > termLength)
        {
            // Term 空间不足，写入 Padding 填满 Term 末尾，返回 -1 触发轮转
            resultingOffset = handleEndOfLog(termBuffer, termLength);
        }
        else
        {
            // 1. 写入帧头（version/flags/type/sessionId/streamId/termId/termOffset）
            headerWriter.write(termBuffer, termOffset, frameLength, termId);
            // 2. 拷贝消息 payload（零拷贝：直接写入共享内存 Term Buffer）
            termBuffer.putBytes(termOffset + HEADER_LENGTH, srcBuffer, srcOffset, length);

            if (null != reservedValueSupplier)
            {
                // 3. 可选：写入用户自定义保留值（8 字节，位于帧头 reserved 字段）
                final long reservedValue = reservedValueSupplier.get(termBuffer, termOffset, frameLength);
                termBuffer.putLong(termOffset + RESERVED_VALUE_OFFSET, reservedValue, LITTLE_ENDIAN);
            }

            // 4. ordered 写入帧长 —— 这是"发布"动作，Sender 看到非 0 帧长即认为此帧就绪
            frameLengthOrdered(termBuffer, termOffset, frameLength);
        }

        return resultingOffset;
    }

    /**
     * 分片消息写入：单条消息 > maxPayloadLength，拆分为多个 fragment 连续写入当前 Term。
     *
     * <p>分片规则：
     * <ul>
     *   <li>首个 fragment 帧标记 BEGIN_FRAG_FLAG。</li>
     *   <li>最后一个 fragment 帧标记 END_FRAG_FLAG（若只有一片，同时设两个标志）。</li>
     *   <li>每个 fragment 独立写入帧头 + payload，最后 ordered 写入帧长完成"发布"。</li>
     *   <li>接收端通过 BEGIN/END 标志重组消息（使用 FragmentAssembler）。</li>
     * </ul>
     */
    private int appendFragmentedMessage(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final DirectBuffer srcBuffer,
        final int srcOffset,
        final int length,
        final ReservedValueSupplier reservedValueSupplier)
    {
        // 计算所有 fragment 对齐后的总帧长，一次性推进 tail
        final int framedLength = computeFragmentedFrameLength(length, maxPayloadLength);
        final int termLength = termBuffer.capacity();

        int resultingOffset = termOffset + framedLength;
        logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, resultingOffset));

        if (resultingOffset > termLength)
        {
            // Term 空间不足，写 Padding 并触发轮转
            resultingOffset = handleEndOfLog(termBuffer, termLength);
        }
        else
        {
            int frameOffset = termOffset;
            byte flags = BEGIN_FRAG_FLAG; // 首个 fragment 设 BEGIN 标志
            int remaining = length;
            do
            {
                final int bytesToWrite = Math.min(remaining, maxPayloadLength);
                final int frameLength = bytesToWrite + HEADER_LENGTH;
                final int alignedLength = align(frameLength, FRAME_ALIGNMENT);

                headerWriter.write(termBuffer, frameOffset, frameLength, termId);
                termBuffer.putBytes(
                    frameOffset + HEADER_LENGTH,
                    srcBuffer,
                    srcOffset + (length - remaining),
                    bytesToWrite);

                if (remaining <= maxPayloadLength)
                {
                    // 最后一个 fragment 追加 END 标志
                    flags |= END_FRAG_FLAG;
                }

                frameFlags(termBuffer, frameOffset, flags);

                if (null != reservedValueSupplier)
                {
                    final long reservedValue = reservedValueSupplier.get(termBuffer, frameOffset, frameLength);
                    termBuffer.putLong(frameOffset + RESERVED_VALUE_OFFSET, reservedValue, LITTLE_ENDIAN);
                }

                // ordered 写入帧长，使当前 fragment 对 Sender 可见
                frameLengthOrdered(termBuffer, frameOffset, frameLength);

                flags = 0; // 中间 fragment 不带任何分片标志
                frameOffset += alignedLength;
                remaining -= bytesToWrite;
            }
            while (remaining > 0);
        }

        return resultingOffset;
    }

    private int appendUnfragmentedMessage(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final DirectBuffer bufferOne,
        final int offsetOne,
        final int lengthOne,
        final DirectBuffer bufferTwo,
        final int offsetTwo,
        final int lengthTwo,
        final ReservedValueSupplier reservedValueSupplier)
    {
        final int frameLength = lengthOne + lengthTwo + HEADER_LENGTH;
        final int alignedLength = align(frameLength, FRAME_ALIGNMENT);
        final int termLength = termBuffer.capacity();

        int resultingOffset = termOffset + alignedLength;
        logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, resultingOffset));

        if (resultingOffset > termLength)
        {
            resultingOffset = handleEndOfLog(termBuffer, termLength);
        }
        else
        {
            headerWriter.write(termBuffer, termOffset, frameLength, termId);
            termBuffer.putBytes(termOffset + HEADER_LENGTH, bufferOne, offsetOne, lengthOne);
            termBuffer.putBytes(termOffset + HEADER_LENGTH + lengthOne, bufferTwo, offsetTwo, lengthTwo);

            if (null != reservedValueSupplier)
            {
                final long reservedValue = reservedValueSupplier.get(termBuffer, termOffset, frameLength);
                termBuffer.putLong(termOffset + RESERVED_VALUE_OFFSET, reservedValue, LITTLE_ENDIAN);
            }

            frameLengthOrdered(termBuffer, termOffset, frameLength);
        }

        return resultingOffset;
    }

    private int appendFragmentedMessage(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final DirectBuffer bufferOne,
        final int offsetOne,
        final int lengthOne,
        final DirectBuffer bufferTwo,
        final int offsetTwo,
        final int lengthTwo,
        final int maxPayloadLength,
        final ReservedValueSupplier reservedValueSupplier)
    {
        final int length = lengthOne + lengthTwo;
        final int framedLength = computeFragmentedFrameLength(length, maxPayloadLength);
        final int termLength = termBuffer.capacity();

        int resultingOffset = termOffset + framedLength;
        logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, resultingOffset));

        if (resultingOffset > termLength)
        {
            resultingOffset = handleEndOfLog(termBuffer, termLength);
        }
        else
        {
            int frameOffset = termOffset;
            byte flags = BEGIN_FRAG_FLAG;
            int remaining = length;
            int positionOne = 0;
            int positionTwo = 0;

            do
            {
                final int bytesToWrite = Math.min(remaining, maxPayloadLength);
                final int frameLength = bytesToWrite + HEADER_LENGTH;
                final int alignedLength = align(frameLength, FRAME_ALIGNMENT);

                headerWriter.write(termBuffer, frameOffset, frameLength, termId);

                int bytesWritten = 0;
                int payloadOffset = frameOffset + HEADER_LENGTH;
                do
                {
                    final int remainingOne = lengthOne - positionOne;
                    if (remainingOne > 0)
                    {
                        final int numBytes = Math.min(bytesToWrite - bytesWritten, remainingOne);
                        termBuffer.putBytes(payloadOffset, bufferOne, offsetOne + positionOne, numBytes);

                        bytesWritten += numBytes;
                        payloadOffset += numBytes;
                        positionOne += numBytes;
                    }
                    else
                    {
                        final int numBytes = Math.min(bytesToWrite - bytesWritten, lengthTwo - positionTwo);
                        termBuffer.putBytes(payloadOffset, bufferTwo, offsetTwo + positionTwo, numBytes);

                        bytesWritten += numBytes;
                        payloadOffset += numBytes;
                        positionTwo += numBytes;
                    }
                }
                while (bytesWritten < bytesToWrite);

                if (remaining <= maxPayloadLength)
                {
                    flags |= END_FRAG_FLAG;
                }

                frameFlags(termBuffer, frameOffset, flags);

                if (null != reservedValueSupplier)
                {
                    final long reservedValue = reservedValueSupplier.get(termBuffer, frameOffset, frameLength);
                    termBuffer.putLong(frameOffset + RESERVED_VALUE_OFFSET, reservedValue, LITTLE_ENDIAN);
                }

                frameLengthOrdered(termBuffer, frameOffset, frameLength);

                flags = 0;
                frameOffset += alignedLength;
                remaining -= bytesToWrite;
            }
            while (remaining > 0);
        }

        return resultingOffset;
    }

    private int appendUnfragmentedMessage(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final DirectBufferVector[] vectors,
        final int length,
        final ReservedValueSupplier reservedValueSupplier)
    {
        final int frameLength = length + HEADER_LENGTH;
        final int alignedLength = align(frameLength, FRAME_ALIGNMENT);
        final int termLength = termBuffer.capacity();

        int resultingOffset = termOffset + alignedLength;
        logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, resultingOffset));

        if (resultingOffset > termLength)
        {
            resultingOffset = handleEndOfLog(termBuffer, termLength);
        }
        else
        {
            headerWriter.write(termBuffer, termOffset, frameLength, termId);

            int offset = termOffset + HEADER_LENGTH;
            for (final DirectBufferVector vector : vectors)
            {
                termBuffer.putBytes(offset, vector.buffer(), vector.offset(), vector.length());
                offset += vector.length();
            }

            if (null != reservedValueSupplier)
            {
                final long reservedValue = reservedValueSupplier.get(termBuffer, termOffset, frameLength);
                termBuffer.putLong(termOffset + RESERVED_VALUE_OFFSET, reservedValue, LITTLE_ENDIAN);
            }

            frameLengthOrdered(termBuffer, termOffset, frameLength);
        }

        return resultingOffset;
    }

    private int appendFragmentedMessage(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final DirectBufferVector[] vectors,
        final int length,
        final ReservedValueSupplier reservedValueSupplier)
    {
        final int framedLength = computeFragmentedFrameLength(length, maxPayloadLength);
        final int termLength = termBuffer.capacity();

        int resultingOffset = termOffset + framedLength;
        logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, resultingOffset));

        if (resultingOffset > termLength)
        {
            resultingOffset = handleEndOfLog(termBuffer, termLength);
        }
        else
        {
            int frameOffset = termOffset;
            byte flags = BEGIN_FRAG_FLAG;
            int remaining = length;
            int vectorIndex = 0;
            int vectorOffset = 0;

            do
            {
                final int bytesToWrite = Math.min(remaining, maxPayloadLength);
                final int frameLength = bytesToWrite + HEADER_LENGTH;
                final int alignedLength = align(frameLength, FRAME_ALIGNMENT);

                headerWriter.write(termBuffer, frameOffset, frameLength, termId);

                int bytesWritten = 0;
                int payloadOffset = frameOffset + HEADER_LENGTH;
                do
                {
                    final DirectBufferVector vector = vectors[vectorIndex];
                    final int vectorRemaining = vector.length() - vectorOffset;
                    final int numBytes = Math.min(bytesToWrite - bytesWritten, vectorRemaining);

                    termBuffer.putBytes(payloadOffset, vector.buffer(), vector.offset() + vectorOffset, numBytes);

                    bytesWritten += numBytes;
                    payloadOffset += numBytes;
                    vectorOffset += numBytes;

                    if (vectorRemaining <= numBytes)
                    {
                        vectorIndex++;
                        vectorOffset = 0;
                    }
                }
                while (bytesWritten < bytesToWrite);

                if (remaining <= maxPayloadLength)
                {
                    flags |= END_FRAG_FLAG;
                }

                frameFlags(termBuffer, frameOffset, flags);

                if (null != reservedValueSupplier)
                {
                    final long reservedValue = reservedValueSupplier.get(termBuffer, frameOffset, frameLength);
                    termBuffer.putLong(frameOffset + RESERVED_VALUE_OFFSET, reservedValue, LITTLE_ENDIAN);
                }

                frameLengthOrdered(termBuffer, frameOffset, frameLength);

                flags = 0;
                frameOffset += alignedLength;
                remaining -= bytesToWrite;
            }
            while (remaining > 0);
        }

        return resultingOffset;
    }

    /**
     * 零拷贝声明:为一条不分片消息在当前 Term 上预留空间,但既不拷贝 payload、也不发布。
     *
     * <p>与 {@link #appendUnfragmentedMessage} 的关键区别:append 在方法内一条龙完成
     * 「写帧头 → 拷贝 payload → ordered 写正帧长发布」;而 claim 只做到「占位 + 写负帧长占坑」,
     * 随后把这段 buffer 交给调用方,由调用方直接往里写数据,最后调用 {@link BufferClaim#commit()}
     * 才把帧长翻正、完成发布。这正是 tryClaim 零拷贝的来源——数据由用户代码直接写进 LogBuffer,全程无一次内存拷贝。
     *
     * <p>步骤:
     * <ol>
     *   <li>帧总长 = payload + HEADER_LENGTH,对齐到 FRAME_ALIGNMENT(32 字节)。</li>
     *   <li>release 写 tailCounter 推进 tail 占位。ExclusivePublication 是独占单写者,无需 CAS,
     *       直接 putLongRelease 即可(对比 ConcurrentPublication 的 getAndAdd 原子加),这是它更快的原因之一。</li>
     *   <li>若越过 Term 末尾:handleEndOfLog 写 Padding 帧填满剩余空间并返回 -1,由上层 newPosition 触发轮转。</li>
     *   <li>否则:写帧头(headerWriter 把 frameLength 写成「负值」,标记在途未就绪)→
     *       把这段 wrap 进 bufferClaim 交给调用方填 payload。</li>
     * </ol>
     *
     * @return 写入后的新 termOffset(正值);当前 Term 放不下则返回 -1(已写 Padding,需轮转)。
     */
    int claim(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final int length,
        final BufferClaim bufferClaim)
    {
        final int frameLength = length + HEADER_LENGTH;                // 帧总长 = payload + 32 字节头
        final int alignedLength = align(frameLength, FRAME_ALIGNMENT); // 对齐到 32 字节,保证下一帧起始对齐
        final int termLength = termBuffer.capacity();

        // 先占位:把 tail 推进到本帧之后。独占单写者直接 release 写,无需 CAS。
        int resultingOffset = termOffset + alignedLength;
        logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, resultingOffset));

        if (resultingOffset > termLength)
        {
            // 当前 Term 放不下:写 Padding 填满末尾,返回 -1 让 newPosition 触发轮转。
            resultingOffset = handleEndOfLog(termBuffer, termLength);
        }
        else
        {
            // 写帧头,此刻 frameLength 是「负值」占坑——消费端 volatile 读到 <=0 视为未就绪。
            headerWriter.write(termBuffer, termOffset, frameLength, termId);
            // 把 [termOffset, +frameLength) wrap 给 bufferClaim:调用方直接写 payload,之后 commit() 才翻正帧长发布。
            bufferClaim.wrap(termBuffer, termOffset, frameLength);
        }

        return resultingOffset;
    }

    private int appendPadding(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final int length)
    {
        final int frameLength = length + HEADER_LENGTH;
        final int alignedLength = align(frameLength, FRAME_ALIGNMENT);
        final int termLength = termBuffer.capacity();

        int resultingOffset = termOffset + alignedLength;
        logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, resultingOffset));

        if (resultingOffset > termLength)
        {
            resultingOffset = handleEndOfLog(termBuffer, termLength);
        }
        else
        {
            headerWriter.write(termBuffer, termOffset, frameLength, termId);
            frameType(termBuffer, termOffset, PADDING_FRAME_TYPE);
            frameLengthOrdered(termBuffer, termOffset, frameLength);
        }

        return resultingOffset;
    }

    private int appendBlock(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final MutableDirectBuffer buffer,
        final int offset,
        final int length)
    {
        final int resultingOffset = termOffset + length;

        logMetaDataBuffer.putLongRelease(tailCounterOffset, packTail(termId, resultingOffset));

        termBuffer.putBytes(termOffset + HEADER_LENGTH, buffer, offset + HEADER_LENGTH, length - HEADER_LENGTH);
        termBuffer.putLong(termOffset + 24, buffer.getLong(offset + 24));
        termBuffer.putLong(termOffset + 16, buffer.getLong(offset + 16));
        termBuffer.putLong(termOffset + 8, buffer.getLong(offset + 8));
        termBuffer.putLongRelease(termOffset, buffer.getLong(offset));

        return resultingOffset;
    }
}
