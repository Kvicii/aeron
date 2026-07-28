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

import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.CountersReader;

/**
 * 把 {@link ClusterControl} 与 {@link NodeControl} 两套开关抽象成同一组操作
 * （查计数器 / 读当前状态 / CAS 拨动 / 判是否中性）.
 * <p>
 * 存在的意义是让 {@code ClusterTool} 那类运维代码只写一遍"拨开关并等它回到 NEUTRAL"的通用流程,
 * 不必为集群级与节点级各写一份. 两个开关的 ToggleState 是<b>互不相关的枚举</b>,
 * 无公共父类型, 故只能用泛型参数把它们统一起来.
 * <p>
 * 两个常量实现分别绑定到各自的枚举与计数器查找函数.
 *
 * @param <T> the toggle state enum type, e.g. {@link ClusterControl.ToggleState}.
 */
interface ToggleApplication<T extends Enum<T>>
{
    T get(AtomicCounter counter);

    boolean apply(AtomicCounter counter, T targetState);

    AtomicCounter find(CountersReader countersReader, int clusterId);

    @SuppressWarnings("BooleanMethodIsAlwaysInverted")
    boolean isNeutral(T toggleState);

    /**
     * Cluster control toggle.
     */
    ToggleApplication<ClusterControl.ToggleState> CLUSTER_CONTROL = new ToggleApplication<ClusterControl.ToggleState>()
    {
        public ClusterControl.ToggleState get(final AtomicCounter counter)
        {
            return ClusterControl.ToggleState.get(counter);
        }

        public boolean apply(final AtomicCounter counter, final ClusterControl.ToggleState targetState)
        {
            return targetState.toggle(counter);
        }

        public AtomicCounter find(final CountersReader countersReader, final int clusterId)
        {
            return ClusterControl.findControlToggle(countersReader, clusterId);
        }

        public boolean isNeutral(final ClusterControl.ToggleState toggleState)
        {
            return ClusterControl.ToggleState.NEUTRAL == toggleState;
        }
    };

    /**
     * Node state file control toggle.
     */
    ToggleApplication<NodeControl.ToggleState> NODE_CONTROL = new ToggleApplication<NodeControl.ToggleState>()
    {
        public NodeControl.ToggleState get(final AtomicCounter counter)
        {
            return NodeControl.ToggleState.get(counter);
        }

        public boolean apply(final AtomicCounter counter, final NodeControl.ToggleState targetState)
        {
            return targetState.toggle(counter);
        }

        public AtomicCounter find(final CountersReader countersReader, final int clusterId)
        {
            return NodeControl.findControlToggle(countersReader, clusterId);
        }

        public boolean isNeutral(final NodeControl.ToggleState toggleState)
        {
            return NodeControl.ToggleState.NEUTRAL == toggleState;
        }
    };
}
