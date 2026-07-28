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

import org.agrona.DeadlineTimerWheel;
import org.agrona.collections.Long2LongHashMap;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Implementation of the {@link TimerService} that is based on {@link DeadlineTimerWheel}.
 *
 * <p>
 * <b>Caveats</b>
 * <p>
 * Timers that expire in the same tick are not be ordered with one another. As ticks are
 * fairly coarse resolution normally, this means that some timers may expire out of order.
 * <p>
 * Upon Cluster restart the expiration order of the already expired timers is <em>not guaranteed</em>, i.e. timers with
 * the later deadlines might expire before timers with the earlier deadlines. To avoid this behavior use the
 * {@link PriorityHeapTimerService} instead.
 * <p>
 * <b>Note:</b> Not thread safe.
 * <p>
 * 基于 Agrona 时间轮的定时器服务, 增删均为 O(1), 适合定时器数量大的场景.
 * <p>
 * 代价写在上面的 caveat 里, 选型时必须权衡: 时间轮按 <b>tick</b> 分桶, 同一 tick 内的定时器
 * <b>无序</b>; 而 tick 精度通常较粗, 于是"deadline 相差不到一个 tick"的定时器都可能乱序.
 * 更要紧的是<b>重启后</b>——恢复时所有 deadline 都已成过去, 时间轮会按<em>桶的排列</em>
 * 而非 deadline 依次触发, 因此可能出现晚 deadline 先触发. 若业务依赖到期顺序,
 * 就该改用 {@link PriorityHeapTimerService}（它在这一点上有保证）.
 * <p>
 * 时间轮只认自己发的 timerId, 而集群按 correlationId 管理定时器, 故维护两张<b>互为反向</b>的映射,
 * 取消(按 correlationId)与到期回调(按 timerId)各走一张.
 */
final class WheelTimerService extends DeadlineTimerWheel implements DeadlineTimerWheel.TimerHandler, TimerService
{
    private final TimerService.TimerHandler timerHandler;
    // correlationId <-> timerId 的双向映射, 两个方向的查找各需一张.
    private final Long2LongHashMap timerIdByCorrelationIdMap = new Long2LongHashMap(Long.MAX_VALUE);
    private final Long2LongHashMap correlationIdByTimerIdMap = new Long2LongHashMap(Long.MAX_VALUE);
    // 日志追加失败时置位, 用于把"停止"意图从时间轮的回调里传回外层循环(见 poll).
    private boolean isAbort;

    WheelTimerService(
        final TimerService.TimerHandler timerHandler,
        final TimeUnit timeUnit,
        final long startTime,
        final long tickResolution,
        final int ticksPerWheel)
    {
        super(timeUnit, startTime, tickResolution, ticksPerWheel);
        this.timerHandler = Objects.requireNonNull(timerHandler);
    }

    public int poll(final long now)
    {
        int expired = 0;
        isAbort = false;

        // 底层 poll 一次只推进一个 tick, 故用外层循环把时间推到 now
        do
        {
            expired += poll(now, this, POLL_LIMIT);

            // isAbort 是必要的绕道: onTimerExpiry 返回 false 只能让时间轮停在当前 tick,
            // 无法告知外层"别再推进了", 故用标志把日志背压的意图传出来
            if (isAbort)
            {
                break;
            }
        }
        while (expired < POLL_LIMIT && currentTickTime() < now);

        return expired;
    }

    public boolean onTimerExpiry(final TimeUnit timeUnit, final long now, final long timerId)
    {
        final long correlationId = correlationIdByTimerIdMap.get(timerId);

        if (timerHandler.onTimerEvent(correlationId))
        {
            correlationIdByTimerIdMap.remove(timerId);
            timerIdByCorrelationIdMap.remove(correlationId);

            return true;
        }
        else
        {
            isAbort = true;

            return false;
        }
    }

    public void scheduleTimerForCorrelationId(final long correlationId, final long deadline)
    {
        // 改期方式与堆版不同: 时间轮无法原地调整 deadline(定时器已落在某个桶里),
        // 只能先取消再重新注册, 因此会拿到新的 timerId
        cancelTimerByCorrelationId(correlationId);

        final long timerId = scheduleTimer(deadline);
        timerIdByCorrelationIdMap.put(correlationId, timerId);
        correlationIdByTimerIdMap.put(timerId, correlationId);
    }

    public boolean cancelTimerByCorrelationId(final long correlationId)
    {
        final long timerId = timerIdByCorrelationIdMap.remove(correlationId);
        if (Long.MAX_VALUE != timerId)
        {
            cancelTimer(timerId);
            correlationIdByTimerIdMap.remove(timerId);

            return true;
        }

        return false;
    }

    public void snapshot(final TimerSnapshotTaker snapshotTaker)
    {
        final Long2LongHashMap.EntryIterator iter = timerIdByCorrelationIdMap.entrySet().iterator();

        while (iter.hasNext())
        {
            iter.next();

            final long correlationId = iter.getLongKey();
            final long deadline = deadline(iter.getLongValue());

            snapshotTaker.snapshotTimer(correlationId, deadline);
        }
    }

    public void currentTime(final long now)
    {
        currentTickTime(now);
    }
}
