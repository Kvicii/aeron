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

import org.agrona.DirectBuffer;

import java.util.Arrays;

/**
 * Vector into a {@link DirectBuffer} to be used for gathering IO as and offset and length.
 * <p>
 * 缓冲区向量: 对 {@link DirectBuffer} 的一个 (offset, length) 切片描述, 用于支持
 * "gathering I/O"(聚集式写入).
 * <p>
 * 主要应用场景:
 * <ul>
 *   <li>{@link Publication#offer(DirectBuffer, int, int, DirectBufferVector[], DirectBufferVector[], io.aeron.logbuffer.ReservedValueSupplier)}
 *       的 vectored 重载: 把分散在多个 buffer 中的字节作为单条逻辑消息一次性发布出去,
 *       无需在调用方先拷贝合并成一个连续缓冲区: 零拷贝地组装消息. </li>
 *   <li>典型用法: 消息头存放在一个常驻 buffer, 业务负载存放在另一个 buffer,
 *       用两个 DirectBufferVector 指向两段后直接 offer. </li>
 * </ul>
 * <p>
 * 设计要点:
 * <ul>
 *   <li>本身不持有数据, 仅持有引用 + offset + length(Flyweight 风格). </li>
 *   <li>字段非 final, 故意保留可变性以支持 reset/复用, 热路径避免重复分配;
 *       推荐预分配为成员字段后反复 {@link #reset(DirectBuffer, int, int)}. </li>
 *   <li>使用前应调用 {@link #validate()} 校验 offset/length 在 buffer 容量内. </li>
 * </ul>
 */
public final class DirectBufferVector
{
    /** 底层缓冲区引用, 本类不拥有其生命周期.  */
    private DirectBuffer buffer;
    /** 向量在 buffer 中的起始字节偏移.  */
    private int offset;
    /** 向量覆盖的字节长度, 从 offset 起算.  */
    private int length;

    /**
     * Default constructor so the fluent API can be used.
     * <p>
     * 默认构造: 先构造空向量, 再通过 {@link #buffer(DirectBuffer)} / {@link #offset(int)} /
     * {@link #length(int)} 或 {@link #reset(DirectBuffer, int, int)} 填充字段:
     * 便于作为可复用的成员字段持有.
     */
    public DirectBufferVector()
    {
    }

    /**
     * Construct a new vector as a subset of a buffer.
     * <p>
     * 直接构造一个指向 buffer 子区间的向量.
     *
     * @param buffer which is the super set. 被切片的底层缓冲区.
     * @param offset at which the vector begins. 向量在 buffer 中的起始偏移.
     * @param length of the vector. 向量长度(字节).
     */
    public DirectBufferVector(final DirectBuffer buffer, final int offset, final int length)
    {
        this.buffer = buffer;
        this.offset = offset;
        this.length = length;
    }

    /**
     * Reset the values.
     * <p>
     * 重置向量字段, 使其指向新的 (buffer, offset, length): 常用于复用同一个
     * 向量实例承载不同消息切片, 避免在热路径上分配新对象.
     *
     * @param buffer which is the super set. 新的底层缓冲区.
     * @param offset at which the vector begins. 新的起始偏移.
     * @param length of the vector. 新的长度.
     * @return this for a fluent API. 返回自身, 支持链式调用.
     */
    public DirectBufferVector reset(final DirectBuffer buffer, final int offset, final int length)
    {
        this.buffer = buffer;
        this.offset = offset;
        this.length = length;

        return this;
    }

    /**
     * The buffer which the vector applies to.
     * <p>
     * 获取底层缓冲区引用.
     *
     * @return buffer which the vector applies to.
     */
    public DirectBuffer buffer()
    {
        return buffer;
    }

    /**
     * The buffer which the vector applies to.
     * <p>
     * 设置底层缓冲区引用.
     *
     * @param buffer which the vector applies to.
     * @return this for a fluent API.
     */
    public DirectBufferVector buffer(final DirectBuffer buffer)
    {
        this.buffer = buffer;
        return this;
    }

    /**
     * Offset in the buffer at which the vector starts.
     * <p>
     * 获取向量在 buffer 中的起始偏移.
     *
     * @return offset in the buffer at which the vector starts.
     */
    public int offset()
    {
        return offset;
    }

    /**
     * Offset in the buffer at which the vector starts.
     * <p>
     * 设置向量在 buffer 中的起始偏移.
     *
     * @param offset in the buffer at which the vector starts.
     * @return this for a fluent API.
     */
    public DirectBufferVector offset(final int offset)
    {
        this.offset = offset;
        return this;
    }

    /**
     * Length of the vector in the buffer starting at the offset.
     * <p>
     * 获取向量的长度(字节).
     *
     * @return length of the vector in the buffer starting at the offset.
     */
    public int length()
    {
        return length;
    }

    /**
     * Length of the vector in the buffer starting at the offset.
     * <p>
     * 设置向量的长度(字节).
     *
     * @param length of the vector in the buffer starting at the offset.
     * @return this for a fluent API.
     */
    public DirectBufferVector length(final int length)
    {
        this.length = length;
        return this;
    }

    /**
     * Ensure the vector is valid for the buffer.
     * <p>
     * 校验当前向量在底层 buffer 上是合法的:
     * <ul>
     *   <li>{@code offset} 必须在 {@code [0, capacity)} 范围内. </li>
     *   <li>{@code length} 必须非负, 且 {@code offset + length <= capacity}
     *       (写法 {@code length > capacity - offset} 等价但避免溢出). </li>
     * </ul>
     * 在调用 {@link Publication} 的 vectored offer 接口前会被自动调用, 业务层一般无需直接调用.
     *
     * @throws NullPointerException if the buffer is null. buffer 尚未设置.
     * @throws IllegalArgumentException if the offset is out of range for the buffer. offset 越界.
     * @throws IllegalArgumentException if the length is out of range for the buffer. length 越界.
     * @return this for a fluent API.
     */
    public DirectBufferVector validate()
    {
        final int capacity = buffer.capacity();
        if (offset < 0 || offset >= capacity)
        {
            throw new IllegalArgumentException("offset=" + offset + " capacity=" + capacity);
        }

        if (length < 0 || length > (capacity - offset))
        {
            throw new IllegalArgumentException("offset=" + offset + " capacity=" + capacity + " length=" + length);
        }

        return this;
    }

    /**
     * {@inheritDoc}
     */
    public String toString()
    {
        return "DirectBufferVector{" +
            "buffer=" + buffer +
            ", offset=" + offset +
            ", length=" + length +
            '}';
    }

    /**
     * Validate an array of vectors to make up a message and compute the total length.
     * <p>
     * 校验一组向量并累加得到消息总长度: vectored offer 的前置校验.
     * <p>
     * 行为:
     * <ul>
     *   <li>逐个调用 {@link #validate()}, 任何一个不合法则抛出. </li>
     *   <li>累加各向量长度, 得到这条逻辑消息的总字节数. </li>
     *   <li>累加过程中若发生 int 溢出(结果 &lt; 0), 抛出 {@link IllegalStateException},
     *       防止后续按错误的 messageLength 进行内存写入. </li>
     * </ul>
     * 上层调用方拿到 messageLength 后会与 {@code maxMessageLength} 比较,
     * 决定是否需要分片(fragmented offer).
     *
     * @param vectors to be validated summed. 待校验并求和的向量数组(不能为空).
     * @return the sum of the vector lengths. 所有向量长度之和.
     */
    public static int validateAndComputeLength(final DirectBufferVector[] vectors)
    {
        int messageLength = 0;
        for (final DirectBufferVector vector : vectors)
        {
            vector.validate();
            messageLength += vector.length;

            if (messageLength < 0)
            {
                throw new IllegalStateException("length overflow: " + Arrays.toString(vectors));
            }
        }

        return messageLength;
    }
}
