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
package io.aeron.driver.status;

import org.agrona.CloseHelper;
import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.CountersManager;

import java.util.EnumMap;

/**
 * 系统级计数器的聚合管理入口.
 * <p>
 * Driver 启动时构造此对象, 在 CnC 共享内存中为所有 {@link SystemCounterDescriptor} 枚举值
 * 一次性分配 AtomicCounter. Driver 内部通过 {@code systemCounters.get(BYTES_SENT).addRelease(n)}
 * 原子更新计数器值, 外部监控工具通过 mmap 读取同一块内存即可获得实时指标.
 */
/**
 * Holder for the driver's system-wide counters.
 * <p>
 * 按 {@link SystemCounterDescriptor} 一次性分配全部系统计数器并持有引用, driver 各处直接取用.
 * 预先分配好而非按需创建, 是为了让热路径上的自增只是一条内存写, 不涉及查找或分配.
 */
public final class SystemCounters implements AutoCloseable
{
    /** descriptor → AtomicCounter 的映射, EnumMap 保证 O(1) 查找. */
    private final EnumMap<SystemCounterDescriptor, AtomicCounter> counterByDescriptorMap =
        new EnumMap<>(SystemCounterDescriptor.class);

    /**
     * 遍历所有系统计数器描述符, 在 CountersManager(CnC 共享内存)中分配对应的 AtomicCounter.
     *
     * @param countersManager which will manage the underlying storage.
     */
    public SystemCounters(final CountersManager countersManager)
    {
        for (final SystemCounterDescriptor descriptor : SystemCounterDescriptor.values())
        {
            counterByDescriptorMap.put(descriptor, descriptor.newCounter(countersManager));
        }
    }

    /**
     * Get the counter for a particular descriptor.
     *
     * @param descriptor by which the counter should be looked up.
     * @return the counter for the given descriptor.
     */
    public AtomicCounter get(final SystemCounterDescriptor descriptor)
    {
        return counterByDescriptorMap.get(descriptor);
    }

    /**
     * Close all the counters.
     */
    public void close()
    {
        CloseHelper.closeAll(counterByDescriptorMap.values());
    }

    /**
     * {@inheritDoc}
     */
    public String toString()
    {
        return "SystemCounters{" +
            "counterByDescriptorMap=" + counterByDescriptorMap +
            '}';
    }
}
