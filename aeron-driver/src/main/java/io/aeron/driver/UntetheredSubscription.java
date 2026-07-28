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

import org.agrona.concurrent.status.ReadablePosition;

/**
 * State for an untethered subscription.
 * <p>
 * <b>非 tether 订阅的状态机</b>. tether=true(默认)的订阅参与流控, 会拖慢发布者;
 * 而 {@code tether=false} 的旁路消费者(监控、审计、调试)<b>不该拖累主链路</b>, 于是走这套三态:
 * <ul>
 *     <li><b>ACTIVE</b> —— 正常消费, 位置计入流控;</li>
 *     <li><b>LINGER</b> —— 落后超出窗口了, 先宽限一小段(可能只是偶发卡顿), 此时已<b>不再计入流控</b>,
 *     发布者不会再被它拖慢;</li>
 *     <li><b>RESTING</b> —— 宽限期过仍跟不上, 彻底移出这条流(Image 对它不可用). 若配了 rejoin,
 *     休息一段后重新以当前位置加入 —— 中间的数据就丢了, 这正是"宁可丢数据也不拖累主链路"的取舍.</li>
 * </ul>
 */
class UntetheredSubscription
{
    @SuppressWarnings("JavadocVariable")
    enum State
    {
        ACTIVE,
        LINGER,
        RESTING
    }

    State state = State.ACTIVE;
    long timeOfLastUpdateNs;
    final SubscriptionLink subscriptionLink;
    final ReadablePosition position;

    UntetheredSubscription(final SubscriptionLink subscriptionLink, final ReadablePosition position, final long timeNs)
    {
        this.subscriptionLink = subscriptionLink;
        this.position = position;
        this.timeOfLastUpdateNs = timeNs;
    }

    void state(final State newState, final long nowNs, final int streamId, final int sessionId)
    {
        logStateChange(state, newState, subscriptionLink.registrationId, streamId, sessionId, nowNs);
        state = newState;
        timeOfLastUpdateNs = nowNs;
    }

    private void logStateChange(
        final State oldState,
        final State newState,
        final long subscriptionId,
        final int streamId,
        final int sessionId,
        final long nowNs)
    {
//        System.out.println(nowNs + ": subscriptionId=" + subscriptionId + ", streamId=" + streamId +
//            ", sessionId=" + sessionId + ", " + oldState + " -> " + newState);
    }
}
