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
 * Supplier of {@link TaggedMulticastFlowControl} implementation strategies.
 */
/**
 * Supplier that always provides {@link TaggedMulticastFlowControl}.
 * <p>
 * 强制走 tagged 策略: <b>只有打了指定 group tag 的接收者参与流控</b>, 其余接收者跟不上就自己丢.
 * 于是可以做到"关键副本不落下, 旁观者不拖累" —— 集群里让共识成员参与、监控不参与, 用的就是它.
 */
public class TaggedMulticastFlowControlSupplier implements FlowControlSupplier
{
    /**
     * Default constructor.
     */
    public TaggedMulticastFlowControlSupplier()
    {
    }

    /**
     * {@inheritDoc}
     */
    public FlowControl newInstance(final UdpChannel udpChannel, final int streamId, final long registrationId)
    {
        return new TaggedMulticastFlowControl();
    }
}
