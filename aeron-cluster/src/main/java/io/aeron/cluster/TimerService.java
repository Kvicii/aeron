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

/**
 * Timer service providing API to schedule timers in the Cluster.
 * <p>
 * 集群定时器的抽象. 与普通定时器最大的不同: <b>到期不等于生效</b>.
 * {@link TimerHandler#onTimerEvent(long)} 的实现（{@code ConsensusModuleAgent}）会把到期事件
 * 先<b>追加进 Raft 日志</b>, 复制并提交后各节点才在同一日志位置一起触发.
 * 这样服务侧看到的定时器回调在所有节点上顺序与时刻完全一致, 状态机才不会分叉.
 * <p>
 * 由此推出两条容易忽略的设计:
 * <ul>
 *     <li>{@code onTimerEvent} 返回 {@code false} 时该定时器<b>保持未到期</b>下轮重试——
 *     日志写入可能因背压失败, 此时绝不能当作已触发丢弃;</li>
 *     <li>{@link #poll(long)} 的时间参数是<b>集群时间</b>而非本机时钟, 由 leader 赋予并随日志复制;
 *     {@link #currentTime(long)} 用于让依赖时间推进的实现（如时间轮）同步这个外部时钟.</li>
 * </ul>
 * <p>
 * 定时器是复制状态的一部分, 故须能进快照（{@link #snapshot}）, 恢复时逐个重新装载.
 * <p>
 * 两种实现按场景取舍: {@link PriorityHeapTimerService} 用小顶堆, 精确按时刻排序,
 * 适合定时器数量不大或到期时刻分散; {@link WheelTimerService} 用时间轮, 增删 O(1),
 * 适合海量定时器但有时间精度上的粒度. 由 {@link TimerServiceSupplier} 在启动时选定.
 */
public interface TimerService
{
    /**
     * Called from the {@link #poll(long)}.
     */
    @FunctionalInterface
    interface TimerHandler
    {
        /**
         * Invoked for each expired timer.
         *
         * @param correlationId of the timer.
         * @return {@code true} if the timer event was processed or {@code false} otherwise, i.e. the timer should be
         * kept as non-expired.
         */
        boolean onTimerEvent(long correlationId);
    }

    /**
     * Called from the {@link #snapshot(TimerSnapshotTaker)}.
     */
    @FunctionalInterface
    interface TimerSnapshotTaker
    {
        /**
         * Take a snapshot of the timer.
         *
         * @param correlationId of the timer.
         * @param deadline      when the timer expires.
         */
        void snapshotTimer(long correlationId, long deadline);
    }

    /**
     * Max number of the timers to expire per single {@link #poll(long)}.
     */
    int POLL_LIMIT = 20;

    /**
     * Poll for expired timers. For each expired timer it invokes {@link TimerHandler#onTimerEvent(long)} on the
     * {@link TimerHandler} that was provided upon creation of this {@link TimerService} instance.
     * Poll can be terminated early if {@link #POLL_LIMIT} is reached or if {@link TimerHandler#onTimerEvent(long)}
     * returns {@code false}.
     *
     * @param now current time.
     * @return number of timers expired, never exceeds {@link #POLL_LIMIT}.
     */
    int poll(long now);

    /**
     * Schedule timer with the given {@code correlationId} and {@code deadline}.
     *
     * @param correlationId to associate with the timer.
     * @param deadline      when the timer expires.
     */
    void scheduleTimerForCorrelationId(long correlationId, long deadline);

    /**
     * Cancels timer by its {@code correlationId}.
     *
     * @param correlationId of the timer to cancel.
     * @return {@code true} if the timer was cancelled.
     */
    boolean cancelTimerByCorrelationId(long correlationId);

    /**
     * Takes a snapshot of the timer service state, i.e. serializes all non-expired timers.
     *
     * @param snapshotTaker to take a snapshot.
     */
    void snapshot(TimerSnapshotTaker snapshotTaker);

    /**
     * Set the current time from the Cluster in case the underlying implementation depends on it.
     *
     * @param now the current time.
     */
    void currentTime(long now);
}
