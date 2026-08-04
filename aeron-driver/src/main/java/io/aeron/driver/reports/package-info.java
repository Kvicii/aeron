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
 * Reports of driver activity such the {@link io.aeron.driver.reports.LossReport} which tracks loss per stream.
 * <p>
 * 写在<b>内存映射文件</b>里而非进程内: 于是外部工具能另起进程读, 且 driver 崩溃后记录仍在 ——
 * 这与 counters 是同一个思路(状态放共享内存, 观测方零成本读取).
 */
package io.aeron.driver.reports;