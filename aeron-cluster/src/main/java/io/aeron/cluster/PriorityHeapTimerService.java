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

import io.aeron.Aeron;
import org.agrona.collections.ArrayUtil;
import org.agrona.collections.Long2ObjectHashMap;

import java.util.Arrays;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Implementation of the {@link TimerService} that uses a priority heap to order the timestamps.
 *
 * <p>
 * <b>Caveats</b>
 * <p>
 * Timers with the same deadline are not be ordered with one another. In contrast, the timers with different deadlines
 * are guaranteed to expire in order even after Cluster restart, i.e. when the deadlines are in the past.
 * <p>
 * <b>Note:</b> Not thread safe.
 * <p>
 * 用<b>小顶堆</b>实现的定时器服务: 堆顶恒为最早到期者, {@code poll} 只需反复看堆顶,
 * 一旦堆顶未到期即可整体结束——这正是定时器服务需要的访问模式.
 * 复杂度: 增删 O(log n), 查最早 O(1).
 * <p>
 * 上面的 caveat 值得留意: 相同 deadline 的多个定时器<b>触发顺序不确定</b>（堆不是稳定排序）,
 * 但不同 deadline 之间严格有序, 且这个有序性在集群重启后依然成立
 * （恢复时 deadline 全在过去, 仍按 deadline 从小到大依次触发）. 业务若依赖同刻定时器的先后,
 * 必须自己用 correlationId 或状态来定序, 不能指望本类.
 * <p>
 * 两处零分配设计: 堆数组按需扩容后不缩容; 被取消或触发的 Timer 对象进 {@code freeTimers}
 * <b>空闲池</b>复用而非丢给 GC —— 定时器在集群里是高频增删的对象, 复用避免了持续的分配压力.
 */
final class PriorityHeapTimerService implements TimerService
{
    private static final Timer[] EMPTY_TIMERS = new Timer[0];
    private static final int MIN_CAPACITY = 8;

    private final TimerHandler timerHandler;
    // correlationId -> Timer 的旁路索引: 堆本身按 deadline 组织, 无法按 id 查找,
    // 而取消操作是按 id 来的, 故额外维护这张表(Timer 里存 index 以便定位堆中位置).
    private final Long2ObjectHashMap<Timer> timerByCorrelationId = new Long2ObjectHashMap<>();
    private Timer[] timers = EMPTY_TIMERS;
    // 空闲 Timer 对象池, 避免高频增删定时器时反复分配.
    private Timer[] freeTimers = EMPTY_TIMERS;
    private int size;
    private int freeTimerCount;

    /**
     * Construct a Priority Heap Timer Service using the supplied handler to
     * callback for expired timers.
     *
     * @param timerHandler to callback when a timer expires.
     */
    PriorityHeapTimerService(final TimerHandler timerHandler)
    {
        this.timerHandler = Objects.requireNonNull(timerHandler, "TimerHandler");
    }

    /**
     * Poll for expired timers, firing the callback supplied in the constructor.
     *
     * @param now current time.
     * @return the number of expired timers
     */
    // 反复摘堆顶直到"堆空 / 堆顶未到期 / 达到 POLL_LIMIT / handler 拒绝"其一
    public int poll(final long now)
    {
        int expiredTimers = 0;
        final Timer[] timers = this.timers;
        final TimerHandler timerHandler = this.timerHandler;

        while (size > 0 && expiredTimers < POLL_LIMIT)
        {
            final Timer timer = timers[0];
            if (timer.deadline > now)
            {
                break;  // 堆顶都没到期, 后面的更不会
            }

            // 返回 false 时 **break 而非跳过**: 那表示日志追加失败(背压), 此刻必须原样
            // 保留该定时器且不再处理后面的 —— 否则触发顺序就乱了
            if (!timerHandler.onTimerEvent(timer.correlationId))
            {
                break;
            }

            expiredTimers++;
            // 标准堆删除: 末元素填到堆顶再下沉
            final int lastIndex = --size;
            final Timer lastTimer = timers[lastIndex];
            timers[lastIndex] = null;

            if (0 != lastIndex)
            {
                shiftDown(timers, lastIndex, 0, lastTimer);
            }

            timerByCorrelationId.remove(timer.correlationId);
            addToFreeList(timer);
        }

        return expiredTimers;
    }

    /**
     * {@inheritDoc}
     */
    public void scheduleTimerForCorrelationId(final long correlationId, final long deadline)
    {
        // 同一 id 重复调用是**改期**而非新增(集群语义如此), 故先查旁路索引
        final Timer existingTimer = timerByCorrelationId.get(correlationId);
        if (null != existingTimer)
        {
            // 提前了上浮, 推迟了下沉, 一次调整即可维持堆序
            if (deadline < existingTimer.deadline)
            {
                existingTimer.deadline = deadline;
                shiftUp(timers, existingTimer.index, existingTimer);
            }
            else if (deadline > existingTimer.deadline)
            {
                existingTimer.deadline = deadline;
                shiftDown(timers, size, existingTimer.index, existingTimer);
            }
        }
        else
        {
            ensureCapacity(size + 1);

            final int index = size++;
            final Timer timer;
            // 优先从空闲池取: 定时器是高频增删对象, 复用避免持续的分配压力
            if (freeTimerCount > 0)
            {
                final int freeIndex = --freeTimerCount;
                timer = freeTimers[freeIndex];
                freeTimers[freeIndex] = null;
                timer.reset(correlationId, deadline, index);
            }
            else
            {
                timer = new Timer(correlationId, deadline, index);
            }

            timerByCorrelationId.put(correlationId, timer);
            shiftUp(timers, index, timer);
        }
    }

    /**
     * {@inheritDoc}
     */
    public boolean cancelTimerByCorrelationId(final long correlationId)
    {
        final Timer removedTimer = timerByCorrelationId.remove(correlationId);
        if (null == removedTimer)
        {
            return false;
        }

        final int lastIndex = --size;
        final Timer lastTimer = timers[lastIndex];
        timers[lastIndex] = null;

        // 从堆**中间**删除: 末元素填到被删位置后, 既可能要下沉也可能要上浮(取决于它与
        // 该位置父/子的大小关系). 故先 shiftDown, 元素没动再试 shiftUp ——
        // 只做其一会破坏堆序, 这是中间删除比堆顶删除容易写错的地方
        if (lastIndex != removedTimer.index)
        {
            shiftDown(timers, lastIndex, removedTimer.index, lastTimer);
            if (timers[removedTimer.index] == lastTimer)
            {
                shiftUp(timers, removedTimer.index, lastTimer);
            }
        }

        addToFreeList(removedTimer);

        return true;
    }

    /**
     * {@inheritDoc}
     */
    public void snapshot(final TimerSnapshotTaker snapshotTaker)
    {
        final Timer[] timers = this.timers;
        for (int i = 0, size = this.size; i < size; i++)
        {
            final Timer timer = timers[i];
            snapshotTaker.snapshotTimer(timer.correlationId, timer.deadline);
        }
    }

    /**
     * {@inheritDoc}
     */
    public void currentTime(final long now)
    {
    }

    void forEach(final Consumer<PriorityHeapTimerService.Timer> consumer)
    {
        final Timer[] timers = this.timers;
        for (int i = 0, size = this.size; i < size; i++)
        {
            consumer.accept(timers[i]);
        }
    }

    private static void shiftUp(final Timer[] timers, final int startIndex, final Timer timer)
    {
        int index = startIndex;
        while (index > 0)
        {
            final int prevIndex = (index - 1) >>> 1;
            final Timer prevTimer = timers[prevIndex];

            if (timer.deadline >= prevTimer.deadline)
            {
                break;
            }

            timers[index] = prevTimer;
            prevTimer.index = index;
            index = prevIndex;
        }

        timers[index] = timer;
        timer.index = index;
    }

    private static void shiftDown(final Timer[] timers, final int size, final int startIndex, final Timer timer)
    {
        final int half = size >>> 1;
        int index = startIndex;
        while (index < half)
        {
            int nextIndex = (index << 1) + 1;
            final int right = nextIndex + 1;
            Timer nextTimer = timers[nextIndex];

            if (right < size && nextTimer.deadline > timers[right].deadline)
            {
                nextIndex = right;
                nextTimer = timers[nextIndex];
            }

            if (timer.deadline < nextTimer.deadline)
            {
                break;
            }

            timers[index] = nextTimer;
            nextTimer.index = index;
            index = nextIndex;
        }

        timers[index] = timer;
        timer.index = index;
    }

    private void ensureCapacity(final int requiredCapacity)
    {
        final int currentCapacity = timers.length;

        if (requiredCapacity > currentCapacity)
        {
            if (requiredCapacity > ArrayUtil.MAX_CAPACITY)
            {
                throw new IllegalStateException("max capacity reached: " + ArrayUtil.MAX_CAPACITY);
            }

            if (EMPTY_TIMERS == timers)
            {
                timers = new Timer[MIN_CAPACITY];
                freeTimers = new Timer[MIN_CAPACITY];
            }
            else
            {
                int newCapacity = currentCapacity + (currentCapacity >> 1);
                if (newCapacity < 0 || newCapacity > ArrayUtil.MAX_CAPACITY)
                {
                    newCapacity = ArrayUtil.MAX_CAPACITY;
                }

                timers = Arrays.copyOf(timers, newCapacity);
                freeTimers = Arrays.copyOf(freeTimers, newCapacity);
            }
        }
    }

    private void addToFreeList(final Timer timer)
    {
        timer.reset(Aeron.NULL_VALUE, Aeron.NULL_VALUE, Aeron.NULL_VALUE);
        freeTimers[freeTimerCount++] = timer;
    }

    static final class Timer
    {
        long correlationId;
        long deadline;
        int index;

        Timer(final long correlationId, final long deadline, final int index)
        {
            reset(correlationId, deadline, index);
        }

        void reset(final long correlationId, final long deadline, final int index)
        {
            this.correlationId = correlationId;
            this.deadline = deadline;
            this.index = index;
        }

        public String toString()
        {
            return "PriorityHeapTimerService.Timer{" +
                "correlationId=" + correlationId +
                ", deadline=" + deadline +
                ", index=" + index +
                '}';
        }
    }
}
