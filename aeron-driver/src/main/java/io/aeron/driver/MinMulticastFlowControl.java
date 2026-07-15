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

import io.aeron.protocol.ErrorFlyweight;
import io.aeron.protocol.StatusMessageFlyweight;

import java.net.InetSocketAddress;

/**
 * 组播最小流控策略(Min Multicast Flow Control):  木桶原则, Publisher 受最慢接收者约束.
 *
 * <p>继承自 {@link AbstractMinMulticastFlowControl}, 总是将 matchesTag 传 true:
 * 即<b>所有</b>发送 SM 的接收者都被跟踪, 不区分 tag.
 *
 * <p>流控语义:
 * <pre>
 *   senderLimit = min(receiver.lastPositionPlusWindow) 对所有接收者
 * </pre>
 * 任何一个接收者落后, 都会拖慢 Publisher.
 *
 * <p>适用场景:
 * <ul>
 *   <li>要求所有接收者都可靠收到数据(不能丢)</li>
 *   <li>接收者数量稳定且性能相近</li>
 *   <li>URI 指定 {@code aeron:udp?fc=min,g:/3}(等待至少 3 个接收者)</li>
 * </ul>
 *
 * <p>若仅需跟踪<b>指定组</b>的接收者(而非全部), 改用 {@link TaggedMulticastFlowControl}.
 */
public class MinMulticastFlowControl extends AbstractMinMulticastFlowControl
{
    /**
     * URI 参数值标识: {@code aeron:udp?fc=min}.
     */
    public static final String FC_PARAM_VALUE = "min";

    MinMulticastFlowControl()
    {
        super(false); // isGroupTagAware = false, 不使用 gtag 筛选
    }

    /**
     * {@inheritDoc}
     * <p>
     * 所有 SM 都视为匹配(matchesTag=true), 委托给基类的木桶流控逻辑.
     */
    public long onStatusMessage(
        final StatusMessageFlyweight flyweight,
        final InetSocketAddress receiverAddress,
        final long senderLimit,
        final int initialTermId,
        final int positionBitsToShift,
        final long timeNs)
    {
        return processStatusMessage(flyweight, senderLimit, initialTermId, positionBitsToShift, timeNs, true);
    }

    /**
     * {@inheritDoc}
     * <p>
     * 所有 SM 的 SETUP 触发请求都响应(matchesTag=true).
     */
    public void onTriggerSendSetup(
        final StatusMessageFlyweight flyweight,
        final InetSocketAddress receiverAddress,
        final long timeNs)
    {
        processSendSetupTrigger(flyweight, receiverAddress, timeNs, true);
    }

    /**
     * {@inheritDoc}
     * <p>
     * 所有接收者的 Error 帧都处理, 将其标记为 eosFlagged 后由 onIdle 清理.
     */
    public void onError(final ErrorFlyweight errorFlyweight, final InetSocketAddress receiverAddress, final long timeNs)
    {
        processError(errorFlyweight, receiverAddress, timeNs, true);
    }
}
