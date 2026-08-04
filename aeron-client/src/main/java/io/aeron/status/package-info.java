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
 * Counters for tracking status relevant to client activity.
 * <p>
 * Aeron 把运行时状态<b>发布成共享内存计数器</b>而非提供查询接口: 任何进程 mmap 进 CnC 文件即可读到
 * 一致的实时值, 无需与被观测方通信. 本包是客户端侧的计数器视图与几个具体类型
 * (liveness 心跳、端点状态、绑定地址).
 */
package io.aeron.status;