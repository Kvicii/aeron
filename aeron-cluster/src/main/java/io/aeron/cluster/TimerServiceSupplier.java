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

import java.util.concurrent.TimeUnit;

/**
 * Supplier of {@link TimerService} implementations to be used by the {@link ConsensusModule}.
 * <p>
 * 定时器实现的选型入口, 启动时由 {@code ConsensusModule.Context} 调用一次.
 * 做成工厂而非直接注入实例, 是因为 {@link TimerService} 需要在构造时就绑定
 * {@link TimerService.TimerHandler}（即共识模块本身）与集群时间单位, 而这两者要等模块构造到一半才有.
 * <p>
 * <b>选型必须全集群一致</b>: 两种实现的到期顺序语义不同（见各自类注释）,
 * 不同节点用不同实现会导致状态机分叉.
 */
@FunctionalInterface
public interface TimerServiceSupplier
{
    /**
     * New instance of the {@link TimerService}.
     *
     * @param timeUnit      units to be used by the underlying timer service.
     * @param timerHandler  that must be invoked for each expired timer.
     * @return              timer service instance ready for immediate usage.
     */
    TimerService newInstance(TimeUnit timeUnit, TimerService.TimerHandler timerHandler);
}
