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
 * Encapsulates the creation and management of buffers used to contain the log buffers.
 * <p>
 * 负责建 log 文件并 mmap. 文件建好后, 文件名经控制面回给客户端, 客户端映射<b>同一份物理页</b> ——
 * 这是"数据不经过 driver"的物理基础.
 * <p>
 * 两个取舍点: 稀疏文件(建流快 vs 运行时无缺页抖动), 以及建流前的磁盘余量检查
 * (log buffer 按 term 长度预留, 空间耗尽会让 driver 陷入无法恢复的状态).
 */
package io.aeron.driver.buffer;