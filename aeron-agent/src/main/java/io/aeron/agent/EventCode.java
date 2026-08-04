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
package io.aeron.agent;

/**
 * Identifies an event that can be enabled for logging.
 */
/**
 * Common interface for the event codes of each component.
 * <p>
 * 三个组件各有一套事件码枚举({@link DriverEventCode}/{@link ArchiveEventCode}/{@link ClusterEventCode}),
 * 本接口是它们的公共契约: 提供 id、所属组件类型与解码函数.
 * <p>
 * 事件码写进环形缓冲的 msgTypeId 低 16 位, 组件类型占高 16 位 —— 读取侧靠这个二级路由找对应的 dissector.
 */
public interface EventCode
{
    /**
     * Returns the unique event identifier withing an {@link EventCodeType}.
     *
     * @return the unique event identifier withing an {@link EventCodeType}.
     */
    int id();
}
