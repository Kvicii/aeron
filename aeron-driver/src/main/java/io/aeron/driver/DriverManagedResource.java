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
package io.aeron.driver;

/**
 * Common behaviour supported for driver resources such as publications and images.
 */
/**
 * A resource whose lifecycle is managed by the {@link DriverConductor}.
 * <p>
 * driver 里一切需要<b>按时间回收</b>的东西(publication、image、客户端、订阅链接)都实现它.
 * conductor 每轮遍历调 {@code onTimeEvent} 让它们自行推进超时与状态, 再统一清掉 {@code hasReachedEndOfLife} 的.
 * <p>
 * 于是资源回收是<b>一处集中、按序进行</b>的, 而不是散落在各处的 close 调用 ——
 * 这让"引用方先于被引用方回收"的顺序得以保证.
 */
public interface DriverManagedResource
{
    /**
     * Close resources that are not external.
     */
    void close();

    /**
     * Inform resource of timeNs passing and pass it DriverConductor to inform of any state transitions.
     *
     * @param timeNs    now in nanoseconds.
     * @param timeMs    now in milliseconds for epoch.
     * @param conductor to inform of any state transitions.
     */
    void onTimeEvent(long timeNs, long timeMs, DriverConductor conductor);

    /**
     * Has resource reached end of its life and should be reclaimed?
     *
     * @return whether resource has reached end of life or not.
     */
    boolean hasReachedEndOfLife();
}
