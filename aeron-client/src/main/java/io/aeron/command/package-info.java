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
 * Command message codec flyweights for the communication protocol between Aeron clients and the Media Driver.
 * <p>
 * 客户端与 media driver 之间<b>控制协议的编解码层</b>. 消息经 CnC 文件的两个环形/广播缓冲往返
 * (客户端→driver 用 to-driver 环形缓冲, driver→客户端用 to-clients 广播), 消息号见
 * {@link io.aeron.command.ControlProtocolEvents}.
 * <p>
 * 本包所有类都是 <b>flyweight</b>: 对象本身不持有数据, 只记住 (buffer, offset), 字段读写换算成
 * 固定偏移上的直接存取. 因此可以<b>分配一次、每条消息 wrap 一次</b>, 控制面再频繁也不产生垃圾.
 * <p>
 * 布局约定: 定长字段在前, 变长字段(channel 等 ASCII 串)以"长度 + 内容"跟在后面;
 * 多数消息继承 {@link io.aeron.command.CorrelatedMessageFlyweight}, 于是都带
 * clientId 与 correlationId —— 前者用于客户端超时后回收其全部资源, 后者用于把异步回来的响应与请求配对.
 * 每个 flyweight 都有 {@code validateLength}, 对畸形消息抛
 * {@link io.aeron.exceptions.ControlProtocolException} 而非越界读.
 */
package io.aeron.command;