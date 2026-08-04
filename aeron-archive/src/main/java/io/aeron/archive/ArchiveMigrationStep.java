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
package io.aeron.archive;

import java.io.File;
import java.io.PrintStream;

/**
 * A single step that migrates an archive from one version to the next.
 * <p>
 * 每步只负责<b>相邻两个版本</b>之间的转换, 由 {@code ArchiveMigrationPlanner} 串成链
 * (0→1→2→3). 小步走的好处: 每步易验证, 且跨多版本升级自动成立, 无需为每种起点写一份迁移.
 */
interface ArchiveMigrationStep
{
    int minimumVersion();

    void migrate(PrintStream stream, ArchiveMarkFile markFile, Catalog catalog, File archiveDir);
}
