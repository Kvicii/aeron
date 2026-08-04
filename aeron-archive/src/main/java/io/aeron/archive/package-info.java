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

/**
 * The aeron-archive is a module which enables Aeron data stream recording and replay from persistent storage.
 * <p>
 * Features:
 * <ul>
 *     <li><b>Record:</b> service can record a particular subscription, described by {@code <channel, streamId>}. Each
 *     resulting image for the subscription will be recorded under a new {@code recordingId}. Local network publications
 *     are recorded using the spy feature for efficiency.</li>
 *     <li><b>Extend:</b> an existing recording by appending.</li>
 *     <li><b>Replay:</b> service can replay a recorded {@code recordingId} from a particular position and length.</li>
 *     <li><b>Query:</b> the catalog for existing recordings and the recorded position of an active recording.</li>
 *     <li><b>Truncate:</b> allows a stopped recording to have its length truncated, and if truncated to the start
 *     position then it is effectively deleted.</li>
 *     <li><b>Replicate:</b> allows the replication of a stream from a source to destination archive with the
 *     option to continue after catching up and merging with a live multicast stream.</li>
 *     <li><b>Replay Merge:</b> allows a late joining subscriber of a recorded stream to replay a recording and then
 *     merge with the live multicast stream for cut over if the consumer is fast enough to keep up.</li>
 * </ul>
 * <p>
 * <b>理解 Archive 的三个要点</b>:
 * <ul>
 *     <li><b>录制是"原样落盘"</b> —— 磁盘上就是一帧帧带完整帧头的 term 内容, 与内存布局一致.
 *     于是回放不需要反序列化, 按 position 算出文件与偏移直接读, 接近线速;</li>
 *     <li><b>Archive 自己也是普通 Aeron 客户端</b> —— 它订阅被录的流、发布回放的流, 全经 media driver.
 *     控制协议同样跑在 Aeron 上;</li>
 *     <li><b>Catalog 是元数据账本</b> —— 变长记录 + 内存索引, 头部最后写 VALID 以保证崩溃安全,
 *     崩溃后 stopPosition 由扫描段文件回补.</li>
 * </ul>
 * 内部一切长流程(录制、回放、复制、列目录、删段)都是 {@code Session}, 由 conductor 分期驱动 ——
 * 单写入者不变量因此得以保持, 也不会有任何一个操作长时间霸占线程.
 */
package io.aeron.archive;