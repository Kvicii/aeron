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
 * Media, such as UDP, specific implementations used by the driver.
 * <p>
 * 与操作系统打交道的一层: channel URI → 具体 socket 地址({@code UdpChannel})、
 * 端点管理({@code Send/ReceiveChannelEndpoint})、收包轮询({@code *TransportPoller})、
 * 网卡选择与端口分配.
 * <p>
 * 一个关键设计是<b>端点按 canonicalForm 复用</b>: 多条 publication/subscription 若解析出相同的
 * 规范形式就共享同一个 socket, 靠 (sessionId, streamId) 在端点内部再分发 ——
 * 于是几千条流也不会耗尽文件描述符.
 */
package io.aeron.driver.media;