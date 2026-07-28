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
package io.aeron.logbuffer;

import org.agrona.concurrent.UnsafeBuffer;

import static io.aeron.logbuffer.FrameDescriptor.FRAME_ALIGNMENT;
import static io.aeron.logbuffer.FrameDescriptor.frameLengthVolatile;
import static io.aeron.logbuffer.FrameDescriptor.isPaddingFrame;
import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;
import static org.agrona.BitUtil.align;

/**
 * Scans a term buffer for an availability range of message fragments.
 * <p>
 * This can be used to concurrently read a term buffer which is being appended to.
 * <p>
 * <b>发送侧</b>的扫描器: driver 的 {@code NetworkPublication} 用它从 term 里
 * 找出"从某偏移起有多少字节可以连续发出", 然后一次性写进 socket.
 * <p>
 * 三个终止条件构成了它的全部语义:
 * <ul>
 *     <li><b>遇到帧长 ≤ 0</b>: 后面要么还没写入（0）, 要么正在写入（负, 见 HeaderWriter）——
 *     扫描到此为止, 只发已完整的部分;</li>
 *     <li><b>遇到 padding 帧</b>: 说明 term 到头了, 把 padding 长度单独返回,
 *     调用方发完可用数据后据此把位置直接推到 term 末尾, 不必真的发送填充字节;</li>
 *     <li><b>超过 maxLength</b>（通常是 MTU）: 回退到上一个完整帧的边界——
 *     <b>绝不切开一个帧</b>, 因为每个 UDP 包必须包含完整的帧.</li>
 * </ul>
 * <p>
 * 返回值把 available 与 padding 两个 int <b>打包进一个 long</b>（{@link #pack}）,
 * 纯粹是为了避免在热路径上分配返回对象——这是 Aeron 里反复出现的手法.
 * <p>
 * available 为<b>负数</b>是一个特殊约定: 表示单个帧本身就超过了 maxLength.
 * 调用方据此知道"有数据但这一轮发不了", 与"没有数据"（0）区分开.
 */
public final class TermScanner
{
    private TermScanner()
    {
    }

    /**
     * Scan the term buffer for availability of new message fragments from a given offset up to a maxLength of bytes.
     *
     * @param termBuffer to be scanned for new message fragments.
     * @param offset     at which the scan should begin.
     * @param maxLength  in bytes of how much should be scanned.
     * @return resulting status of the scan which packs the available bytes and padding into a long. The available bytes
     * can be negative which indicates that there was data to send.
     */
    public static long scanForAvailability(
        final UnsafeBuffer termBuffer, final int offset, final int maxLength)
    {
        final int limit = Math.min(maxLength, termBuffer.capacity() - offset);
        int available = 0;
        int padding = 0;

        do
        {
            final int termOffset = offset + available;
            final int frameLength = frameLengthVolatile(termBuffer, termOffset);
            if (frameLength <= 0)
            {
                break;
            }

            int alignedFrameLength = align(frameLength, FRAME_ALIGNMENT);
            if (isPaddingFrame(termBuffer, termOffset))
            {
                padding = alignedFrameLength - HEADER_LENGTH;
                alignedFrameLength = HEADER_LENGTH;
            }

            available += alignedFrameLength;

            if (available > limit)
            {
                available = alignedFrameLength == available ? -available : available - alignedFrameLength;
                padding = 0;
                break;
            }
        }
        while (0 == padding && available < limit);

        return pack(padding, available);
    }

    /**
     * Pack the values for available and padding into a long for returning on the stack.
     *
     * @param padding   value to be packed.
     * @param available value to be packed.
     * @return a long with both ints packed into it.
     */
    public static long pack(final int padding, final int available)
    {
        return ((long)padding << 32) | available;
    }

    /**
     * The number of bytes that are available to be read after a scan.
     *
     * @param result into which the padding value has been packed.
     * @return the count of bytes that are available to be read.
     */
    public static int available(final long result)
    {
        return (int)result;
    }

    /**
     * The count of bytes that should be added for padding to the position on top of what is available.
     *
     * @param result into which the padding value has been packed.
     * @return the count of bytes that should be added for padding to the position on top of what is available.
     */
    public static int padding(final long result)
    {
        return (int)(result >>> 32);
    }
}
