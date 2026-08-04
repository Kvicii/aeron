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
 * Flyweight classes for encoding and decoding network protocol messages.
 * <p>
 * <b>线协议</b>: 真正在 UDP 上传输的六种帧 —— DATA(数据/心跳)、SETUP(建流坐标)、
 * SM(消费位置与窗口)、NAK(丢包重传请求)、RTT(测时延)、ERROR(错误回报).
 * 全部小端编码, 共用 8 字节公共头(帧长/版本/flags/类型).
 * <p>
 * 与 {@code io.aeron.command} 包的区别: 那是<b>本机</b>客户端与 driver 之间走共享内存的控制协议,
 * 本包是<b>跨机</b>driver 与 driver 之间走网络的传输协议.
 */
package io.aeron.protocol;