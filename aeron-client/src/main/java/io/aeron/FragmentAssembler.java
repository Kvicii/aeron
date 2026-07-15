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

import io.aeron.logbuffer.FragmentHandler;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.collections.Int2ObjectHashMap;

import static io.aeron.logbuffer.FrameDescriptor.*;

/**
 * A {@link FragmentHandler} that sits in a chain-of-responsibility pattern that reassembles fragmented messages
 * so that the next handler in the chain only sees whole messages.
 * <p>
 * Unfragmented messages are delegated without copy. Fragmented messages are copied to a temporary
 * buffer for reassembly before delegation.
 * <p>
 * The {@link Header} passed to the delegate on assembling a message will be that of the last fragment.
 * <p>
 * Session based buffers will be allocated and grown as necessary based on the length of messages to be assembled.
 * When sessions go inactive see {@link UnavailableImageHandler}, it is possible to free the buffer by calling
 * {@link #freeSessionBuffer(int)}.
 * <p>
 * 分片消息重组器(多会话版): 责任链上的一环, 夹在 {@link Subscription#poll} 与用户 handler 之间.
 * 超过 MTU 的消息被发布侧拆成 BEGIN..END 多个 frame 传输, 本类把它们拼回完整消息再交付,
 * 用户 handler 因此只见整条消息, 无需自己处理分片.
 * <p>
 * 为何按 sessionId 分表: 一个 Subscription 可同时承载多个 {@link Image}(不同 session), 各会话的分片
 * 在轮询中交错到达, 故用 builderBySessionIdMap 为每个 session 各持一个 {@link BufferBuilder} 独立积攒;
 * 单个 Image 的场景用 {@link ImageFragmentAssembler} 即可(省去查表). 需要 Action 背压语义时用
 * {@link ControlledFragmentAssembler}.
 * <p>
 * 取舍: 未分片消息(UNFRAGMENTED 标志)零拷贝直接委派, 只有分片消息才拷入 builder; builder reset 只归零
 * 写指针不缩容, 稳态零分配. 非线程安全, 只在订阅者的轮询线程上被调用.
 *
 * @see Subscription#poll(FragmentHandler, int)
 * @see Image#poll(FragmentHandler, int)
 */
public class FragmentAssembler implements FragmentHandler
{
    private final boolean isDirectByteBuffer;
    private final int initialBufferLength;
    private final FragmentHandler delegate;
    private final Int2ObjectHashMap<BufferBuilder> builderBySessionIdMap = new Int2ObjectHashMap<>();

    /**
     * Construct an adapter to reassemble message fragments and delegate on whole messages.
     *
     * @param delegate onto which whole messages are forwarded.
     */
    public FragmentAssembler(final FragmentHandler delegate)
    {
        this(delegate, 0, false);
    }

    /**
     * Construct an adapter to reassemble message fragments and delegate on whole messages.
     *
     * @param delegate            onto which whole messages are forwarded.
     * @param initialBufferLength to be used for each session.
     */
    public FragmentAssembler(final FragmentHandler delegate, final int initialBufferLength)
    {
        this(delegate, initialBufferLength, false);
    }

    /**
     * Construct an adapter to reassemble message fragments and delegate on whole messages.
     *
     * @param delegate            onto which whole messages are forwarded.
     * @param initialBufferLength to be used for each session.
     * @param isDirectByteBuffer  is the underlying buffer to be a direct {@link java.nio.ByteBuffer}?
     */
    public FragmentAssembler(
        final FragmentHandler delegate, final int initialBufferLength, final boolean isDirectByteBuffer)
    {
        this.initialBufferLength = initialBufferLength;
        this.delegate = delegate;
        this.isDirectByteBuffer = isDirectByteBuffer;
    }

    /**
     * Get the delegate unto which assembled messages are delegated.
     *
     * @return the delegate unto which assembled messages are delegated.
     */
    public FragmentHandler delegate()
    {
        return delegate;
    }

    /**
     * Is the underlying buffer used to assemble fragments a direct {@link java.nio.ByteBuffer}?
     *
     * @return true if the underlying buffer used to assemble fragments is a direct {@link java.nio.ByteBuffer}
     */
    public boolean isDirectByteBuffer()
    {
        return isDirectByteBuffer;
    }

    /**
     * The implementation of {@link FragmentHandler} that reassembles and forwards whole messages.
     *
     * @param buffer containing the data.
     * @param offset at which the data begins.
     * @param length of the data in bytes.
     * @param header representing the metadata for the data.
     */
    public void onFragment(final DirectBuffer buffer, final int offset, final int length, final Header header)
    {
        final byte flags = header.flags();

        // UNFRAGMENTED(0xC0=BEGIN|END): 消息未被拆分, 零拷贝直接透传给 delegate, 是绝大多数消息的快路径
        if ((flags & UNFRAGMENTED) == UNFRAGMENTED)
        {
            delegate.onFragment(buffer, offset, length, header);
        }
        else
        {
            handleFragment(buffer, offset, length, header, flags);
        }
    }

    private void handleFragment(
        final DirectBuffer buffer, final int offset, final int length, final Header header, final byte flags)
    {
        // BEGIN 分片: 新消息开头, reset 清掉上一条残留, 存首帧头(合成 header 用), 落首段 payload,
        // 并记下期望的下一个 termOffset 作为连续性锚点
        if ((flags & BEGIN_FRAG_FLAG) == BEGIN_FRAG_FLAG)
        {
            final BufferBuilder builder = getBufferBuilder(header.sessionId());
            builder.reset()
                .captureHeader(header)
                .append(buffer, offset, length)
                .nextTermOffset(header.nextTermOffset());
        }
        else
        {
            // 中段或 END 分片: builder 为 null 说明本会话尚未见过 BEGIN(如订阅者从消息中途接入), 直接丢弃
            final BufferBuilder builder = builderBySessionIdMap.get(header.sessionId());
            if (null != builder)
            {
                // 连续性校验: 本分片 termOffset 必须等于上次记录的 nextTermOffset, 命中才拼接;
                // 不命中说明中间丢过帧(term 轮转 / Image 断连 / 乱序), 半成品作废避免错拼出脏消息
                if (header.termOffset() == builder.nextTermOffset())
                {
                    builder.append(buffer, offset, length);

                    // END 分片到达: 用末帧修补 header 并把整条消息一次交付, 随后 reset 复用缓冲
                    if ((flags & END_FRAG_FLAG) == END_FRAG_FLAG)
                    {
                        delegate.onFragment(
                            builder.buffer(), 0, builder.limit(), builder.completeHeader(header));
                        builder.reset();
                    }
                    else
                    {
                        builder.nextTermOffset(header.nextTermOffset());
                    }
                }
                else
                {
                    builder.reset();
                }
            }
        }
    }

    /**
     * Free an existing session buffer to reduce memory pressure when an image goes inactive or no more
     * large messages are expected.
     *
     * @param sessionId to have its buffer freed
     * @return true if a buffer has been freed otherwise false.
     */
    public boolean freeSessionBuffer(final int sessionId)
    {
        return null != builderBySessionIdMap.remove(sessionId);
    }

    /**
     * Clear down the cache of buffers by session for reassembling messages.
     */
    public void clear()
    {
        builderBySessionIdMap.clear();
    }

    private BufferBuilder getBufferBuilder(final int sessionId)
    {
        BufferBuilder bufferBuilder = builderBySessionIdMap.get(sessionId);

        if (null == bufferBuilder)
        {
            bufferBuilder = new BufferBuilder(initialBufferLength, isDirectByteBuffer);
            builderBySessionIdMap.put(sessionId, bufferBuilder);
        }

        return bufferBuilder;
    }
}
