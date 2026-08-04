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
package io.aeron.cluster;

import static io.aeron.Aeron.NULL_VALUE;

/**
 * Validates whether a member is an acceptable source of the log for a backup.
 * <p>
 * 热备该<b>从谁那里拉日志</b>: 默认只认 leader(数据最权威), 配置放宽后也可从 follower 拉
 * (减轻 leader 负担, 代价是可能稍微落后).
 * <p>
 * 不可接受时 {@code ClusterBackupAgent} 会把该成员排除并重新 BACKUP_QUERY 换一个 —— 见其 RESET_BACKUP 态.
 */
class LogSourceValidator
{
    private final ClusterBackup.SourceType sourceType;

    LogSourceValidator(final ClusterBackup.SourceType sourceType)
    {
        this.sourceType = sourceType;
    }

    boolean isAcceptable(final long leaderMemberId, final long memberId)
    {
        switch (sourceType)
        {
            case LEADER:
                return NULL_VALUE != leaderMemberId && leaderMemberId == memberId;
            case FOLLOWER:
                return NULL_VALUE == leaderMemberId || leaderMemberId != memberId;
            case ANY:
                return true;
        }

        throw new IllegalStateException("Unknown sourceType=" + sourceType);
    }
}
