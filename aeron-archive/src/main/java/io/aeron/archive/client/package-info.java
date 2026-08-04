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
 * {@link io.aeron.archive.client.AeronArchive} client for communicating with a local or remote Archive.
 * <p>
 * <b>Archive 的控制协议本身也跑在 Aeron 上</b>: 请求经 {@code ArchiveProxy} 发到 archive 的 control 流,
 * 响应从自己的 control-response 流收回, 按 correlationId 配对.
 * <p>
 * 三种用法, 按调用方的线程模型选:
 * <ul>
 *     <li>{@code AeronArchive} —— 同步阻塞, 简单但会占住调用线程;</li>
 *     <li>{@code AsyncAeronArchive} 或直接用 Proxy + Poller —— 异步, 单线程事件循环(集群共识模块)必须用它;</li>
 *     <li>{@code ReplayMerge} / {@code PersistentSubscription} —— 更高层的封装, 把"历史接实时"的编排也做掉了.</li>
 * </ul>
 * 注意录制与回放的<b>数据</b>不经过本包, 走的是普通 Aeron 流.
 */
package io.aeron.archive.client;