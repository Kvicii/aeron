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
 * Status counters that track progress or events experienced by the driver.
 * <p>
 * 本包每个类对应<b>一种计数器类型</b>, 各自负责分配(写 key 与 label)与查找.
 * 位置类计数器串起来就是一条完整的<b>背压链</b>(详见 {@link io.aeron.driver.status.StreamCounter}):
 * <pre>
 *   pub-pos → pub-lmt → snd-pos → snd-lmt → rcv-hwm → rcv-pos → sub-pos
 * </pre>
 * 排障看的是<b>相邻两个的差值</b>: 贴死说明那一段是瓶颈, 差值大说明有积压或丢包.
 * <p>
 * 另有非位置类的: 端点状态、绑定地址、NAK 收发数、SenderBpe(背压事件数)、
 * 流控参与者数、MDC 目的地数、客户端心跳、duty cycle 停顿 —— 组合起来能覆盖大多数现场问题.
 */
package io.aeron.driver.status;