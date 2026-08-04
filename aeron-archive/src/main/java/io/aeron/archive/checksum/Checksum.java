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
package io.aeron.archive.checksum;

/**
 * An interface representing API to compute a data checksum.
 * <p>
 * <b>Note:</b> Instances should be threadsafe and stateless.
 */
/**
 * Computes a checksum over a region of a buffer.
 * <p>
 * 录制时对每帧算校验和存进帧头保留字段, 回放或 verify 时重算比对 —— 用于发现<b>磁盘静默损坏</b>.
 * 抽成接口以便换算法; 默认走 JDK 内建的 CRC32C(有硬件指令加速).
 */
public interface Checksum
{
    /**
     * Computes a checksum based on the contents of a {@code DirectByteBuffer}.
     *
     * @param address of the buffer.
     * @param offset  within the buffer to begin at.
     * @param length  of the data to read.
     * @return computed checksum value.
     */
    int compute(long address, int offset, int length);
}
