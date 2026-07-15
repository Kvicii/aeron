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

import static org.agrona.BitUtil.SIZE_OF_INT;
import static org.agrona.BitUtil.SIZE_OF_LONG;

/**
 * 带组标签的组播最小流控(Tagged Multicast Flow Control).
 *
 * <p>区别于 {@link MinMulticastFlowControl}: 只对携带指定 {@code groupTag} 的接收者应用木桶流控,
 * 其他 SM 直接忽略(不纳入 senderLimit 计算、不加入 receivers 列表).
 *
 * <p>典型用途: <b>订阅者分层</b>: 主订阅者带 tag(必须可靠收到), 其他订阅者不带 tag
 * (可丢数据). Publisher 只等主订阅者, 不会被次要订阅者拖慢.
 *
 * <p>URI 示例:
 * <pre>
 *   Publisher 端: aeron:udp?fc=tagged,g:1234/2  (tag=1234, 至少 2 个匹配者)
 *   Subscriber 端: aeron:udp?gtag=1234           (Subscriber 在 SM 中带上该 tag)
 * </pre>
 *
 * <p>接收者跟踪超时: 带 tag 的接收者停止发 SM 后, 经过 {@code receiverTimeoutNs} 被清理,
 * 避免永久拖累 Publisher.
 */
public class TaggedMulticastFlowControl extends AbstractMinMulticastFlowControl
{
    /**
     * URI 参数值标识: {@code aeron:udp?fc=tagged}.
     */
    public static final String FC_PARAM_VALUE = "tagged";

    TaggedMulticastFlowControl()
    {
        super(true); // isGroupTagAware = true, 启用 gtag 筛选
    }

    /**
     * {@inheritDoc}
     * <p>
     * 只有匹配 groupTag 的 SM 才被纳入流控计算.
     */
    public long onStatusMessage(
        final StatusMessageFlyweight flyweight,
        final InetSocketAddress receiverAddress,
        final long senderLimit,
        final int initialTermId,
        final int positionBitsToShift,
        final long timeNs)
    {
        return processStatusMessage(
            flyweight, senderLimit, initialTermId, positionBitsToShift, timeNs, matchesTag(flyweight));
    }

    /**
     * {@inheritDoc}
     * <p>
     * 只有匹配 tag 的接收者的 SETUP 触发请求会被响应.
     */
    public void onTriggerSendSetup(
        final StatusMessageFlyweight flyweight,
        final InetSocketAddress receiverAddress,
        final long timeNs)
    {
        processSendSetupTrigger(flyweight, receiverAddress, timeNs, matchesTag(flyweight));
    }

    /**
     * {@inheritDoc}
     * <p>
     * 只处理匹配 tag 的接收者的 Error 帧.
     */
    public void onError(final ErrorFlyweight errorFlyweight, final InetSocketAddress receiverAddress, final long timeNs)
    {
        processError(errorFlyweight, receiverAddress, timeNs, matchesTag(errorFlyweight));
    }

    /*
     * 判断 SM 的 ASF(Application Specific Feedback)字段是否匹配本组 groupTag.
     *
     * <p>两种匹配模式(向后兼容):
     * <ul>
     *   <li>ASF 长度 == 8(SIZE_OF_LONG): 标准 groupTag 比对</li>
     *   <li>ASF 长度 >= 4(SIZE_OF_INT): 兼容旧版 PreferredMulticast, 比对前 4 字节魔数</li>
     * </ul>
     */
    @SuppressWarnings("deprecation")
    private boolean matchesTag(final StatusMessageFlyweight flyweight)
    {
        final int asfLength = flyweight.asfLength();
        boolean result = false;

        if (asfLength == SIZE_OF_LONG)
        {
            if (flyweight.groupTag() == super.groupTag())
            {
                result = true;
            }
        }
        else if (asfLength >= SIZE_OF_INT)
        {
            // 兼容 PreferredMulticastFlowControl 的 4 字节 ASF 前缀
            final int offset = StatusMessageFlyweight.groupTagFieldOffset();

            if (flyweight.getByte(offset) == PreferredMulticastFlowControl.PREFERRED_ASF_BYTES[0] &&
                flyweight.getByte(offset + 1) == PreferredMulticastFlowControl.PREFERRED_ASF_BYTES[1] &&
                flyweight.getByte(offset + 2) == PreferredMulticastFlowControl.PREFERRED_ASF_BYTES[2] &&
                flyweight.getByte(offset + 3) == PreferredMulticastFlowControl.PREFERRED_ASF_BYTES[3])
            {
                result = true;
            }
        }

        return result;
    }

    /*
     * Error 帧的 tag 匹配: 必须携带 gtag 且与本组 groupTag 相等.
     */
    private boolean matchesTag(final ErrorFlyweight errorFlyweight)
    {
        return errorFlyweight.hasGroupTag() && errorFlyweight.groupTag() == super.groupTag();
    }
}
