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
package io.aeron.cluster.service;

/**
 * Event to signal a change of active log to follow.
 * <p>
 * 共识模块 {@code joinLog} 指令的<b>暂存对象</b>: 收到指令时不能立即切换日志源
 * （容器可能正消费日志到一半）, 于是先原样记下来, 等本轮到达安全点再执行.
 * 因此它是个纯数据载体, 字段全 final, 无行为.
 * <p>
 * 字段里 {@code logPosition} 是新日志的起点, {@code maxLogPosition} 是终点——
 * 重放场景下终点有限（读到即停）, 实时场景下为无穷大.
 * {@code sessionId} 用于在订阅上认领正确的那条流, {@code role} 让容器知道切换后
 * 该以何种角色运行（决定 egress 是真发还是 mock）.
 */
class ActiveLogEvent
{
    final long logPosition;
    final long maxLogPosition;
    final int memberId;
    final int sessionId;
    final int streamId;
    final boolean isStartup;
    final Cluster.Role role;
    final String channel;
    final boolean isStandby;

    ActiveLogEvent(
        final long logPosition,
        final long maxLogPosition,
        final int memberId,
        final int sessionId,
        final int streamId,
        final boolean isStartup,
        final Cluster.Role role,
        final boolean isStandby,
        final String channel)
    {
        this.logPosition = logPosition;
        this.maxLogPosition = maxLogPosition;
        this.memberId = memberId;
        this.sessionId = sessionId;
        this.streamId = streamId;
        this.isStartup = isStartup;
        this.role = role;
        this.channel = channel;
        this.isStandby = isStandby;
    }

    public String toString()
    {
        return "ActiveLogEvent{" +
            ", logPosition=" + logPosition +
            ", maxLogPosition=" + maxLogPosition +
            ", memberId=" + memberId +
            ", sessionId=" + sessionId +
            ", streamId=" + streamId +
            ", isStartup=" + isStartup +
            ", role=" + role +
            ", isStandby=" + isStandby +
            ", channel='" + channel + '\'' +
            '}';
    }
}
