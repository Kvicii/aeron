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

import java.util.ArrayList;
import java.util.List;

/**
 * Creates a series of migration steps given a starting semantic version.
 * <p>
 * Migration steps are stored statically in a list sorted by order of operation. Each has
 * a minimum version. The first step that has a minimum version greater than the passed in version forms
 * the start of the migration steps. All steps afterward are included in the migration.
 * <p>
 * A step need not be a complete operation. A series of operations may be broken down in steps and
 * included with the same minimum version.
 */
/**
 * Plans the sequence of migration steps to bring an archive up to the current version.
 * <p>
 * Catalog 的磁盘格式会随版本演进, 而<b>历史录制不能丢</b>. 本类按当前文件版本挑出需要依次执行的
 * {@code ArchiveMigration_X_Y} 步骤(0→1→2→3 链式升级), 由 ArchiveTool 的 migrate 命令驱动.
 * <p>
 * 逐版本小步迁移而非一次性大改: 每步只关心相邻两版的差异, 便于验证, 也让跨多个版本的升级自动成立.
 */
final class ArchiveMigrationPlanner
{
    private static final ArrayList<ArchiveMigrationStep> ALL_MIGRATION_STEPS = new ArrayList<>();

    static
    {
        ALL_MIGRATION_STEPS.add(new ArchiveMigration_0_1());
        ALL_MIGRATION_STEPS.add(new ArchiveMigration_1_2());
        ALL_MIGRATION_STEPS.add(new ArchiveMigration_2_3());
        // as migrations are added, they are added to the static list in order of operation
    }

    private ArchiveMigrationPlanner()
    {
    }

    static List<ArchiveMigrationStep> createPlan(final int version)
    {
        final List<ArchiveMigrationStep> steps = new ArrayList<>();

        for (int i = 0, size = ALL_MIGRATION_STEPS.size(); i < size; i++)
        {
            if (ALL_MIGRATION_STEPS.get(i).minimumVersion() > version)
            {
                steps.addAll(ALL_MIGRATION_STEPS.subList(i, size));
                break;
            }
        }

        return steps;
    }
}
