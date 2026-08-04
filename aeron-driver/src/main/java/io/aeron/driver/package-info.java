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
 * The {@link io.aeron.driver.MediaDriver} manages sending and receiving from the underlying media and handling
 * request from the Aeron clients. The media driver can run in-process, or out of process, from the Aeron clients.
 * <p>
 * <b>driver 由三个 Agent 构成</b>, 分工是理解本包的骨架:
 * <ul>
 *     <li><b>Conductor</b> —— 控制面与"脑力活": 受理客户端命令、建/回收资源、跑丢包检测与拥塞控制、
 *     算出各种 limit. 它不碰 socket;</li>
 *     <li><b>Sender</b> —— 从 log buffer 读数据发到网络, 只做搬运;</li>
 *     <li><b>Receiver</b> —— 从网络收包写进 term, 同样只做搬运, 连 SM/NAK 的内容都是 conductor 算好的.</li>
 * </ul>
 * 把耗时计算全压到 conductor, 是为了让收发路径保持极短、延迟可预测.
 * 三者跑在几条线程上由 {@link io.aeron.driver.ThreadingMode} 决定, 彼此只经命令队列(各 Proxy)通信.
 * <p>
 * 注意 driver <b>不在数据路径上</b>: 它只负责把 log buffer 建好并告诉两端文件名,
 * 之后应用的读写直接发生在共享内存里.
 */
package io.aeron.driver;