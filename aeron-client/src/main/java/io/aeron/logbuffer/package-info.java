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
 * Package of classes for working with message streams encoded into the log buffers.
 * <p>
 * <b>Aeron 的心脏</b>: 定义 log buffer 的布局(3 个 term 分区 + 元数据)与读写原语.
 * 发布者与订阅者跨进程共享同一块 mmap 内存, 无锁协作全靠两条约定:
 * <ul>
 *     <li><b>帧发布协议</b> —— 写入方最后一步用 store-release 写帧长, 读取方 load-acquire 读到<b>正数</b>
 *     即知整帧可见(0=未写入, 负=写入中);</li>
 *     <li><b>三分区脏轮转</b> —— 写第 N 个分区时 N-1 在被读、N+1 在后台清零, 于是生产者永不套圈.</li>
 * </ul>
 * 生产者中途死掉留下半截帧时, 由 {@link io.aeron.logbuffer.TermUnblocker} 改写成 padding 救活整条流.
 */
package io.aeron.logbuffer;