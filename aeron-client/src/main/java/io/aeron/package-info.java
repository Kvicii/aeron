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
 * {@link io.aeron.Aeron} client that is used to communicate to a local Media Driver for the publication and
 * subscription to message streams.
 * <p>
 * A client can be created by invoking {@link io.aeron.Aeron#connect()} for default setting or via
 * {@link io.aeron.Aeron#connect(io.aeron.Aeron.Context)} to override the defaults or system properties.
 * <p>
 * <b>理解本包的关键是分清两条通路</b>:
 * <ul>
 *     <li><b>控制面</b> —— {@link io.aeron.Aeron} 经 CnC 文件的环形/广播缓冲与 media driver 一问一答
 *     (建流、加 destination、关闭). 慢, 但不在数据路径上;</li>
 *     <li><b>数据面</b> —— {@link io.aeron.Publication} 与 {@link io.aeron.Subscription} 直接读写
 *     mmap 进来的 log buffer, <b>完全不经过 driver</b>. 这是 Aeron 低延迟的根本.</li>
 * </ul>
 * 换言之 driver 只负责"把管道搭好", 搭好之后数据就在共享内存里自己流动.
 */
package io.aeron;