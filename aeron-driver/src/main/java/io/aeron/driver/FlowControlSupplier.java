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

import io.aeron.driver.media.UdpChannel;

/**
 * Supplier of {@link FlowControl} strategies to be employed by senders for publications.
 */
@FunctionalInterface
/**
 * Supplier of a {@link FlowControl} strategy for a stream.
 * <p>
 * 每条流建立时调一次, 据 channel URI 的 {@code fc=} 参数<b>挑选流控策略</b>.
 * 做成工厂而非固定实现, 是因为同一个 driver 上不同的流往往需要不同取舍 ——
 * 行情流用 max(不被慢接收者拖累), 关键复制流用 min(保证谁都不落下).
 */
public interface FlowControlSupplier
{
    /**
     * Return a new {@link FlowControl} instance.
     *
     * @param udpChannel     for the publication.
     * @param streamId       for the publication.
     * @param registrationId for the publication.
     * @return flow control instance ready for immediate usage.
     */
    FlowControl newInstance(UdpChannel udpChannel, int streamId, long registrationId);
}
