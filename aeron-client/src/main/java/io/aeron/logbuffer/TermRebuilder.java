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

import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;

/**
 * Rebuild a term buffer from received frames which can be out-of-order. The resulting data structure will only
 * monotonically increase in state.
 * <p>
 * <b>接收侧</b>的 term 重建: 把收到的 UDP 包按其帧头里的 termOffset 放回 term 的正确位置.
 * 因为位置由包自己携带, <b>乱序到达也会各归各位</b>, 无需排序缓冲或重排队列——
 * term buffer 本身就是那个"重排窗口".
 * <p>
 * 幂等性靠一次判断实现: 目标位置的帧长字段非 0 即说明该帧已写过, 直接跳过.
 * 重复包（重传与原包都到了）因此天然被吸收.
 * <p>
 * 写入顺序与发送侧的发布协议严格对称: <b>先写净荷与后 24 字节头, 最后用
 * putLongRelease 写入含帧长的头 8 字节</b>. 于是消费者一旦读到非 0 帧长, 整帧必然完整可见.
 * 三个 putLong 倒着写(24 -&gt; 16 -&gt; 8)只是为了让最后那个 release 写紧邻其前,
 * 语义上它们都在 release 之前完成即可.
 */
public final class TermRebuilder
{
    private TermRebuilder()
    {
    }

    /**
     * Insert a packet of frames into the log at the appropriate termOffset as indicated by the term termOffset header.
     * <p>
     * If the packet has already been inserted then this is a noop.
     *
     * @param termBuffer into which the packet should be inserted.
     * @param termOffset in the term at which the packet should be inserted.
     * @param packet     containing a sequence of frames.
     * @param length     of the packet of frames in bytes.
     */
    public static void insert(
        final UnsafeBuffer termBuffer, final int termOffset, final UnsafeBuffer packet, final int length)
    {
        if (0 == termBuffer.getInt(termOffset))
        {
            termBuffer.putBytes(termOffset + HEADER_LENGTH, packet, HEADER_LENGTH, length - HEADER_LENGTH);

            termBuffer.putLong(termOffset + 24, packet.getLong(24));
            termBuffer.putLong(termOffset + 16, packet.getLong(16));
            termBuffer.putLong(termOffset + 8, packet.getLong(8));

            termBuffer.putLongRelease(termOffset, packet.getLong(0));
        }
    }
}
