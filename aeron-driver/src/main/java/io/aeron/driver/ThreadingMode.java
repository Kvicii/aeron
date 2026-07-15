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
package io.aeron.driver;

/**
 * MediaDriver 的线程模型. 决定 Conductor、Sender、Receiver 三个 Agent 如何分配线程.
 * <p>
 * 线程模型与空闲策略的关系:
 * <pre>
 * +----------------+-----------------------------------+---------------------------------+
 * | ThreadingMode  | Thread Allocation                 | IdleStrategy Config             |
 * +----------------+-----------------------------------+---------------------------------+
 * | DEDICATED      | 3 threads                         | conductor / sender /            |
 * |                | [Conductor] [Sender] [Receiver]   | receiver each configured        |
 * +----------------+-----------------------------------+---------------------------------+
 * | SHARED_NETWORK | 2 threads                         | conductor configured separately |
 * |                | [Conductor] [Sender+Receiver]     | sharedNetwork configured        |
 * +----------------+-----------------------------------+---------------------------------+
 * | SHARED         | 1 thread                          | shared unified config           |
 * |                | [Conductor+Sender+Receiver]       |                                 |
 * +----------------+-----------------------------------+---------------------------------+
 * | INVOKER        | 0 threads (caller-driven)         | caller controls                 |
 * |                | driven by AgentInvoker.invoke()   |                                 |
 * +----------------+-----------------------------------+---------------------------------+
 * </pre>
 * <p>
 * 选择建议:
 * <ul>
 *   <li>DEDICATED: 生产环境首选. 每个 Agent 独占线程, 可绑定 CPU 核心, 延迟最低、吞吐最高.
 *       搭配 BusySpin 或 Yielding 空闲策略可达到微秒级延迟. 需要 3 个专用 CPU 核心. </li>
 *   <li>SHARED_NETWORK: 折中方案. Sender/Receiver 共享一个线程, Conductor 独立.
 *       适用于 CPU 核心有限但仍需较好网络性能的场景. </li>
 *   <li>SHARED: 最节省资源. 所有 Agent 共享一个线程, 适合测试、嵌入式、低吞吐场景. </li>
 *   <li>INVOKER: 嵌入模式. 不启动任何线程, 由宿主应用的事件循环手动调用 invoke().
 *       适合需要单线程控制的场景(如与 Cluster 的 ConsensusModuleAgent 同线程运行). </li>
 * </ul>
 */
public enum ThreadingMode
{
    /**
     * 不启动任何线程. 三个 Agent 组合为 CompositeAgent, 通过 AgentInvoker 由调用方手动驱动.
     * 适用于嵌入式场景, 例如 Cluster 的 ConsensusModule 将 MediaDriver 嵌入自己的事件循环.
     */
    INVOKER,

    /**
     * 单线程模式. 三个 Agent 共享一个线程轮流执行 doWork().
     * CPU 占用最低, 但 Conductor 的管理操作可能影响网络收发的及时性.
     */
    SHARED,

    /**
     * 双线程模式. Sender + Receiver 共享一个线程, Conductor 独占一个线程.
     * 将控制面(Conductor)与数据面(网络收发)隔离, 避免管理操作阻塞网络 I/O.
     */
    SHARED_NETWORK,

    /**
     * 三线程模式(生产推荐). Conductor、Sender、Receiver 各占一个独立线程.
     * 配合 CPU 亲和性绑定和 BusySpin 空闲策略, 可实现稳定的微秒级延迟.
     */
    DEDICATED,
}
