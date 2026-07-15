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
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.ReadablePosition;

import static io.aeron.logbuffer.FrameDescriptor.*;
import static io.aeron.logbuffer.LogBufferDescriptor.*;
import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;
import static io.aeron.protocol.DataHeaderFlyweight.RESERVED_VALUE_OFFSET;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.agrona.BitUtil.SIZE_OF_LONG;
import static org.agrona.BitUtil.align;

/**
 * 多线程并发 Publication, 多个发布线程可共享同一个实例.
 *
 * <p>核心无锁机制: 通过 {@code getAndAddLong} 原子地在 tail 计数器上"预留"空间.
 * 每个线程拿到独占的 termOffset 区间后, 可以并行写入数据, 无需加锁.
 * 写入完成后通过 {@code frameLengthOrdered}(store-store 屏障)发布帧, 消费者只要
 * 看到 frameLength != 0 就知道该帧可读.
 *
 * <p>与 {@link ExclusivePublication} 的区别:
 * <ul>
 *   <li>ExclusivePublication: 单线程独占, 直接读/写 tail, 无 CAS 开销</li>
 *   <li>ConcurrentPublication: 多线程共享, 依赖 {@code getAndAddLong} 做原子预留</li>
 * </ul>
 *
 * @see Aeron#addPublication(String, int)
 * @see BufferClaim
 */
public final class ConcurrentPublication extends Publication
{
    ConcurrentPublication(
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

    /**
     * {@inheritDoc}
     */
    public long availableWindow()
    {
        if (isClosed)
        {
            return CLOSED;
        }

        return positionLimit.getVolatile() - position();
    }

    /**
     * 非阻塞发布消息(单缓冲区版本). 多线程安全, 内部通过原子 tail 预留实现无锁并发.
     *
     * <p>发布流程:
     * <ol>
     *   <li>读取 positionLimit(Volatile), 确定发布窗口上限(背压控制)</li>
     *   <li>读取 activeTermCount 确定当前活跃 term 分区索引</li>
     *   <li>读取 rawTail(Volatile)快速估算当前位置, 判断是否超窗口</li>
     *   <li>若 termCount != termId - initialTermId, 说明 term 正在轮转 → 返回 ADMIN_ACTION 让调用方重试</li>
     *   <li>未超窗口: 按长度选择 unfragmented 或 fragmented 追加路径</li>
     *   <li>超窗口: 调用 backPressureStatus 返回背压码</li>
     * </ol>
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
            // 读取 Publisher Limit(由 Driver 维护的流控上限, Volatile 读保证可见性)
            final long limit = positionLimit.getVolatile();
            // 读取当前活跃 term 分区计数(3 个 term 轮转, index = termCount % 3)
            final int termCount = activeTermCount(logMetaDataBuffer);
            final int index = indexByTermCount(termCount);
            final UnsafeBuffer termBuffer = termBuffers[index];
            final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (index * SIZE_OF_LONG);
            // 快照读 rawTail: 高32位是 termId, 低32位是 termOffset
            final long rawTail = logMetaDataBuffer.getLongVolatile(tailCounterOffset);
            final int termOffset = termOffset(rawTail, termBuffer.capacity());
            final int termId = termId(rawTail);

            // 检测 term 轮转竞争: termCount 与 rawTail 中 termId 不一致说明正在切换
            if (termCount != (termId - initialTermId))
            {
                return ADMIN_ACTION;
            }

            final long position = computePosition(termId, termOffset, positionBitsToShift, initialTermId);
            if (position < limit)
            {
                if (length <= maxPayloadLength)
                {
                    checkPositiveLength(length);
                    // 单帧消息: 原子预留 + 写入
                    newPosition = appendUnfragmentedMessage(
                        termBuffer, tailCounterOffset, buffer, offset, length, reservedValueSupplier);
                }
                else
                {
                    checkMaxMessageLength(length);
                    // 超 MTU 消息: 原子预留所有分片空间 + 逐片写入
                    newPosition = appendFragmentedMessage(
                        termBuffer, tailCounterOffset, buffer, offset, length, reservedValueSupplier);
                }
            }
            else
            {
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
            final int termCount = activeTermCount(logMetaDataBuffer);
            final int index = indexByTermCount(termCount);
            final UnsafeBuffer termBuffer = termBuffers[index];
            final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (index * SIZE_OF_LONG);
            final long rawTail = logMetaDataBuffer.getLongVolatile(tailCounterOffset);
            final int termOffset = termOffset(rawTail, termBuffer.capacity());
            final int termId = termId(rawTail);

            if (termCount != (termId - initialTermId))
            {
                return ADMIN_ACTION;
            }

            final long position = computePosition(termId, termOffset, positionBitsToShift, initialTermId);

            final int length = validateAndComputeLength(lengthOne, lengthTwo);
            if (position < limit)
            {
                if (length <= maxPayloadLength)
                {
                    newPosition = appendUnfragmentedMessage(
                        termBuffer,
                        tailCounterOffset,
                        bufferOne,
                        offsetOne,
                        lengthOne,
                        bufferTwo,
                        offsetTwo,
                        lengthTwo,
                        reservedValueSupplier);
                }
                else
                {
                    checkMaxMessageLength(length);
                    newPosition = appendFragmentedMessage(
                        termBuffer,
                        tailCounterOffset,
                        bufferOne,
                        offsetOne,
                        lengthOne,
                        bufferTwo,
                        offsetTwo,
                        lengthTwo,
                        reservedValueSupplier);
                }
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
            final int termCount = activeTermCount(logMetaDataBuffer);
            final int index = indexByTermCount(termCount);
            final UnsafeBuffer termBuffer = termBuffers[index];
            final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (index * SIZE_OF_LONG);
            final long rawTail = logMetaDataBuffer.getLongVolatile(tailCounterOffset);
            final int termOffset = termOffset(rawTail, termBuffer.capacity());
            final int termId = termId(rawTail);

            if (termCount != (termId - initialTermId))
            {
                return ADMIN_ACTION;
            }

            final long position = computePosition(termId, termOffset, positionBitsToShift, initialTermId);

            if (position < limit)
            {
                if (length <= maxPayloadLength)
                {
                    newPosition = appendUnfragmentedMessage(
                        termBuffer, tailCounterOffset, vectors, length, reservedValueSupplier);
                }
                else
                {
                    checkMaxMessageLength(length);
                    newPosition = appendFragmentedMessage(
                        termBuffer, tailCounterOffset, vectors, length, reservedValueSupplier);
                }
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
     * Once the message has been written then {@link BufferClaim#commit()} should be called thus making it available.
     * <p>
     * <b>Note:</b> This method can only be used for message lengths less than MTU length minus header.
     * If the claim is held for more than the aeron.publication.unblock.timeout system property then the driver will
     * assume the publication thread is dead and will unblock the claim thus allowing other threads to make progress or
     * to reach end-of-stream (EOS).
     * <pre>{@code
     *     final BufferClaim bufferClaim = new BufferClaim(); // Can be stored and reused to avoid allocation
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
        checkPayloadLength(length);
        long newPosition = CLOSED;

        if (!isClosed)
        {
            final long limit = positionLimit.getVolatile();
            final int termCount = activeTermCount(logMetaDataBuffer);
            final int index = indexByTermCount(termCount);
            final UnsafeBuffer termBuffer = termBuffers[index];
            final int tailCounterOffset = TERM_TAIL_COUNTERS_OFFSET + (index * SIZE_OF_LONG);
            final long rawTail = logMetaDataBuffer.getLongVolatile(tailCounterOffset);
            final int termOffset = termOffset(rawTail, termBuffer.capacity());
            final int termId = termId(rawTail);

            if (termCount != (termId - initialTermId))
            {
                return ADMIN_ACTION;
            }

            final long position = computePosition(termId, termOffset, positionBitsToShift, initialTermId);

            if (position < limit)
            {
                newPosition = claim(termBuffer, tailCounterOffset, length, bufferClaim);
            }
            else
            {
                newPosition = backPressureStatus(position, length);
            }
        }

        return newPosition;
    }

    /*
     * 核心无锁追加路径(单帧消息).
     *
     * <p>无锁机制:
     * {@code getAndAddLong(tailCounterOffset, alignedLength)} 是一个原子 fetch-and-add 操作.
     * 多个线程同时调用时, 每个线程拿到的 rawTail 值各不相同, 即各自预留了 termBuffer 中不重叠的区间.
     * 写入阶段各线程独立操作自己的区间, 完全并行, 无锁无等待.
     *
     * <p>发布顺序保证:
     * 数据写完后通过 {@code frameLengthOrdered}(putIntRelease)设置帧长, 这是 store 屏障,
     * 保证消费者在看到 frameLength != 0 时, 帧内数据已完全可见.
     */
    private long appendUnfragmentedMessage(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final DirectBuffer buffer,
        final int offset,
        final int length,
        final ReservedValueSupplier reservedValueSupplier)
    {
        final int frameLength = length + HEADER_LENGTH;
        final int alignedLength = align(frameLength, FRAME_ALIGNMENT); // 对齐到 FRAME_ALIGNMENT(32字节)
        final int termLength = termBuffer.capacity();

        // ★ 核心: 原子 fetch-and-add, 预留 [termOffset, termOffset+alignedLength) 区间
        //   多线程各拿到不同的 rawTail, 写入时互不干扰
        final long rawTail = logMetaDataBuffer.getAndAddLong(tailCounterOffset, alignedLength);
        final int termId = termId(rawTail);
        final int termOffset = termOffset(rawTail, termLength);

        final int resultingOffset = termOffset + alignedLength;
        final long position = computePosition(termId, resultingOffset, positionBitsToShift, initialTermId);
        if (resultingOffset > termLength)
        {
            // 预留后超出 term 边界, 需要填充 padding 并触发 term 轮转
            return handleEndOfLog(termBuffer, termLength, termId, termOffset, position);
        }
        else
        {
            // 写入帧头(除 frameLength 字段外, frameLength 最后才写以作为"发布"信号)
            headerWriter.write(termBuffer, termOffset, frameLength, termId);
            termBuffer.putBytes(termOffset + HEADER_LENGTH, buffer, offset, length);

            if (null != reservedValueSupplier)
            {
                final long reservedValue = reservedValueSupplier.get(termBuffer, termOffset, frameLength);
                termBuffer.putLong(termOffset + RESERVED_VALUE_OFFSET, reservedValue, LITTLE_ENDIAN);
            }

            // ★ store-release 写入 frameLength, 消费者以此判断帧是否就绪
            frameLengthOrdered(termBuffer, termOffset, frameLength);
        }

        return position;
    }

    /*
     * 无锁追加路径(分片消息, 消息长度 > MTU payload).
     *
     * <p>关键优化: 一次 {@code getAndAddLong} 原子预留所有分片的总空间,
     * 然后在预留区间内顺序写入各分片帧. 避免了多次原子操作的竞争.
     *
     * <p>分片标志:
     * <ul>
     *   <li>第一片: BEGIN_FRAG_FLAG</li>
     *   <li>中间片: 无标志</li>
     *   <li>最后片: END_FRAG_FLAG(同时可能兼具 BEGIN, 即单片消息)</li>
     * </ul>
     */
    private long appendFragmentedMessage(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final DirectBuffer buffer,
        final int offset,
        final int length,
        final ReservedValueSupplier reservedValueSupplier)
    {
        // 预先计算所有分片帧的总对齐长度
        final int framedLength = computeFragmentedFrameLength(length, maxPayloadLength);
        final int termLength = termBuffer.capacity();

        // ★ 一次原子操作预留所有分片空间
        final long rawTail = logMetaDataBuffer.getAndAddLong(tailCounterOffset, framedLength);
        final int termId = termId(rawTail);
        final int termOffset = termOffset(rawTail, termLength);

        final int resultingOffset = termOffset + framedLength;
        final long position = computePosition(termId, resultingOffset, positionBitsToShift, initialTermId);
        if (resultingOffset > termLength)
        {
            return handleEndOfLog(termBuffer, termLength, termId, termOffset, position);
        }
        else
        {
            int frameOffset = termOffset;
            byte flags = BEGIN_FRAG_FLAG;
            int remaining = length;

            do
            {
                final int bytesToWrite = Math.min(remaining, maxPayloadLength);
                final int frameLength = bytesToWrite + HEADER_LENGTH;
                final int alignedLength = align(frameLength, FRAME_ALIGNMENT);

                headerWriter.write(termBuffer, frameOffset, frameLength, termId);
                termBuffer.putBytes(
                    frameOffset + HEADER_LENGTH,
                    buffer,
                    offset + (length - remaining),
                    bytesToWrite);

                if (remaining <= maxPayloadLength)
                {
                    flags |= END_FRAG_FLAG; // 最后一片加 END 标志
                }

                frameFlags(termBuffer, frameOffset, flags);

                if (null != reservedValueSupplier)
                {
                    final long reservedValue = reservedValueSupplier.get(termBuffer, frameOffset, frameLength);
                    termBuffer.putLong(frameOffset + RESERVED_VALUE_OFFSET, reservedValue, LITTLE_ENDIAN);
                }

                // 每帧写完后单独发布(store-release), 消费者可以逐帧读取
                frameLengthOrdered(termBuffer, frameOffset, frameLength);

                flags = 0;
                frameOffset += alignedLength;
                remaining -= bytesToWrite;
            }
            while (remaining > 0);
        }

        return position;
    }

    private long appendUnfragmentedMessage(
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

        final long rawTail = logMetaDataBuffer.getAndAddLong(tailCounterOffset, alignedLength);
        final int termId = termId(rawTail);
        final int termOffset = termOffset(rawTail, termLength);

        final int resultingOffset = termOffset + alignedLength;
        final long position = computePosition(termId, resultingOffset, positionBitsToShift, initialTermId);
        if (resultingOffset > termLength)
        {
            return handleEndOfLog(termBuffer, termLength, termId, termOffset, position);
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

        return position;
    }

    private long appendFragmentedMessage(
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
        final int length = lengthOne + lengthTwo;
        final int framedLength = computeFragmentedFrameLength(length, maxPayloadLength);
        final int termLength = termBuffer.capacity();

        final long rawTail = logMetaDataBuffer.getAndAddLong(tailCounterOffset, framedLength);
        final int termId = termId(rawTail);
        final int termOffset = termOffset(rawTail, termLength);

        final int resultingOffset = termOffset + framedLength;
        final long position = computePosition(termId, resultingOffset, positionBitsToShift, initialTermId);
        if (resultingOffset > termLength)
        {
            return handleEndOfLog(termBuffer, termLength, termId, termOffset, position);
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

        return position;
    }

    private long appendUnfragmentedMessage(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final DirectBufferVector[] vectors,
        final int length,
        final ReservedValueSupplier reservedValueSupplier)
    {
        final int frameLength = length + HEADER_LENGTH;
        final int alignedLength = align(frameLength, FRAME_ALIGNMENT);
        final int termLength = termBuffer.capacity();

        final long rawTail = logMetaDataBuffer.getAndAddLong(tailCounterOffset, alignedLength);
        final int termId = termId(rawTail);
        final int termOffset = termOffset(rawTail, termLength);

        final int resultingOffset = termOffset + alignedLength;
        final long position = computePosition(termId, resultingOffset, positionBitsToShift, initialTermId);
        if (resultingOffset > termLength)
        {
            return handleEndOfLog(termBuffer, termLength, termId, termOffset, position);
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

        return position;
    }

    private long appendFragmentedMessage(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final DirectBufferVector[] vectors,
        final int length,
        final ReservedValueSupplier reservedValueSupplier)
    {
        final int framedLength = computeFragmentedFrameLength(length, maxPayloadLength);
        final int termLength = termBuffer.capacity();

        final long rawTail = logMetaDataBuffer.getAndAddLong(tailCounterOffset, framedLength);
        final int termId = termId(rawTail);
        final int termOffset = termOffset(rawTail, termLength);

        final int resultingOffset = termOffset + framedLength;
        final long position = computePosition(termId, resultingOffset, positionBitsToShift, initialTermId);
        if (resultingOffset > termLength)
        {
            return handleEndOfLog(termBuffer, termLength, termId, termOffset, position);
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

        return position;
    }

    /*
     * 零拷贝 claim 路径: 原子预留帧空间, 返回 BufferClaim 供调用方直接写入.
     *
     * <p>调用方写完数据后必须调用 {@link BufferClaim#commit()} 或 {@link BufferClaim#abort()}.
     * commit 会触发 frameLengthOrdered(store-release), 使帧对消费者可见.
     * abort 会将帧标记为 padding, 跳过该段空间.
     *
     * <p>注意: 帧被 claim 后若长时间未 commit(超过 unblockTimeout),
     * Driver 会强制将其标记为 padding 以解除阻塞(参见 IpcPublication.checkForBlockedPublisher).
     */
    private long claim(
        final UnsafeBuffer termBuffer,
        final int tailCounterOffset,
        final int length,
        final BufferClaim bufferClaim)
    {
        final int frameLength = length + HEADER_LENGTH;
        final int alignedLength = align(frameLength, FRAME_ALIGNMENT);
        final int termLength = termBuffer.capacity();

        // 原子预留空间
        final long rawTail = logMetaDataBuffer.getAndAddLong(tailCounterOffset, alignedLength);
        final int termId = termId(rawTail);
        final int termOffset = termOffset(rawTail, termLength);

        final int resultingOffset = termOffset + alignedLength;
        final long position = computePosition(termId, resultingOffset, positionBitsToShift, initialTermId);
        if (resultingOffset > termLength)
        {
            return handleEndOfLog(termBuffer, termLength, termId, termOffset, position);
        }
        else
        {
            // 写入帧头, 但不写 frameLength(由 commit() 触发, 作为"发布"信号)
            headerWriter.write(termBuffer, termOffset, frameLength, termId);
            // BufferClaim 封装了对 termBuffer 预留区间的直接访问
            bufferClaim.wrap(termBuffer, termOffset, frameLength);
        }

        return position;
    }

    /*
     * Term 末尾处理: 填充 padding 并触发 term 轮转.
     *
     * <p>当 getAndAddLong 后 resultingOffset 超出 termLength,
     * 说明当前 term 空间不足. 此时:
     * <ol>
     *   <li>若 termOffset < termLength, 在剩余空间写一个 PADDING 帧,
     *       消费者读到 PADDING_FRAME_TYPE 会直接跳过</li>
     *   <li>调用 rotateLog 切换到下一个 term(3 个 term 循环使用)</li>
     *   <li>返回 ADMIN_ACTION, 调用方应立即重试 offer</li>
     * </ol>
     */
    private long handleEndOfLog(
        final UnsafeBuffer termBuffer,
        final int termLength,
        final int termId,
        final int termOffset,
        final long position)
    {
        if (termOffset < termLength)
        {
            // 在 term 末尾填充 padding 帧, 消费者跳过
            final int paddingLength = termLength - termOffset;
            headerWriter.write(termBuffer, termOffset, paddingLength, termId);
            frameType(termBuffer, termOffset, PADDING_FRAME_TYPE);
            frameLengthOrdered(termBuffer, termOffset, paddingLength);
        }

        if (position >= maxPossiblePosition)
        {
            return MAX_POSITION_EXCEEDED;
        }

        // 触发 term 轮转: 更新 activeTermCount, 后续写入使用下一个 term
        rotateLog(logMetaDataBuffer, termId - initialTermId, termId);

        return ADMIN_ACTION;
    }
}
