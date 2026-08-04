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
 * Checksums can be added to recordings so that file corruption can be detected.
 * <p>
 * Recordings can be checksumed as they are recorded or later via {@link io.aeron.archive.ArchiveTool} checksum methods.
 * Checksums are generated via implementations of {@link io.aeron.archive.checksum.Checksum} interface.
 * <p>
 * Recordings can be verified on replay or via the {@link io.aeron.archive.ArchiveTool} verify methods.
 * <p>
 * 针对的是<b>磁盘静默损坏</b>(bit rot、坏道、误改): 这类损坏不会报错, 只会让回放出来的数据悄悄不对.
 * 默认关闭 —— 算校验和要多一遍数据遍历, 对吞吐有代价; 长期归档或完整性要求高的场景才开.
 */
package io.aeron.archive.checksum;