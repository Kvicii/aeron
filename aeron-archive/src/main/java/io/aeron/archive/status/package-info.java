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
 * Counters for tracking progress of recordings in a local Archive.
 * <p>
 * 录制进度发布在共享内存, 于是别的进程能零成本读到"这条录制落盘到哪了" ——
 * live replay 拿它当上界、集群判断快照是否录完、ReplayMerge 算追赶目标, 全靠它.
 * <p>
 * <b>计数器存在本身即代表"正在录制"</b>: 录制停止时被回收, 因此判活要同时比对 recordingId 与计数器是否还在.
 */
package io.aeron.archive.status;