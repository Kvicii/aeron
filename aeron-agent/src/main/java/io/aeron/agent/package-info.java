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
 * A Java agent which when attached to a JVM will weave byte code to intercept and log events as defined by
 * implementations of {@link io.aeron.agent.EventCode} which include {@link io.aeron.agent.DriverEventCode},
 * {@link io.aeron.agent.ArchiveEventCode}, and {@link io.aeron.agent.ClusterEventCode}.
 * <p>
 * Events are recorded to an in-memory
 * {@link org.agrona.concurrent.ringbuffer.RingBuffer} which is consumed
 * and appended asynchronously to a log as defined by the class
 * {@link io.aeron.agent.EventLogAgent#READER_CLASSNAME_PROP_NAME} which defaults to
 * {@link io.aeron.agent.EventLogReaderAgent}.
 * <p>
 * <b>为什么需要它</b>: Aeron 的核心动作(帧收发、Raft 状态转移、会话开关)在热路径上,
 * 内建日志会拖慢它们, 因此源码里<b>刻意不打日志</b>. 但排障又必须看到这些动作 ——
 * 字节码插桩正是解法: 不用时一行代码都不织入(<b>零开销</b>), 需要时才把 advice 装上.
 * <p>
 * 三段式管道: <b>Interceptor</b>(热路径, 只编码写环形缓冲, 满了就丢事件而不阻塞) →
 * <b>RingBuffer</b> → <b>Dissector</b>(独立线程, 解码成文本落盘或经 JMX 取走).
 * 重活全在读取侧, 被观测者几乎无感.
 * <p>
 * 挂载方式有二: {@code premain}(启动参数)与 {@code agentmain}(运行时 attach, 见
 * {@link io.aeron.agent.DynamicLoggingAgent}) —— 后者让生产进程无需重启即可开日志, 现场不会消失.
 */
package io.aeron.agent;