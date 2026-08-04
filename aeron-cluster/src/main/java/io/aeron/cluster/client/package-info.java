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
 * {@link io.aeron.cluster.client.AeronCluster} clients interact with fault-tolerant services running in the cluster.
 * <p>
 * 客户端与集群之间是<b>两条单向流</b>: ingress(客户端→leader)与 egress(leader→客户端).
 * 只有 leader 处理请求, 因此客户端必须能<b>感知换主</b>并重连 —— 这套状态机在 {@code AeronCluster} 里.
 * <p>
 * 一个易踩的坑: 换主后若不更新 leadershipTermId 就继续用旧值发消息, 会被新 leader <b>静默丢弃</b>
 * (见 {@code ConsensusModuleAgent.onIngressMessage} 的任期检查), 表现为"消息发出去了却没有任何反应".
 */
package io.aeron.cluster.client;