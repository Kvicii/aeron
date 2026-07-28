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

import io.aeron.cluster.codecs.EventCode;
import io.aeron.security.SessionProxy;

import static io.aeron.cluster.ClusterSession.State.CHALLENGED;

/**
 * Proxy for a session being authenticated by an {@link io.aeron.security.Authenticator}.
 * <p>
 * 认证器与集群会话之间的<b>适配层</b>: 把 {@link io.aeron.security.Authenticator} 的三个动作
 * （质询 / 通过 / 拒绝）翻译成 {@link ClusterSession} 的状态转移与 egress 发送.
 * 使用方实现认证器时只面对这个精简接口, 看不到也改不动会话的其余状态.
 * <p>
 * 注意本对象是<b>可复用的单例</b>: {@link #session(ClusterSession)} 重新绑定目标会话后返回 this,
 * 调用方（{@code SessionManager}）在遍历待认证会话时反复 rebind 而不新建对象, 属热路径上的免分配手法.
 * 因此它<b>不可被认证器持有跨调用使用</b>——下一次 rebind 后指向的就是别的会话了.
 */
final class ClusterSessionProxy implements SessionProxy
{
    private final EgressPublisher egressPublisher;
    private ClusterSession clusterSession;

    ClusterSessionProxy(final EgressPublisher egressPublisher)
    {
        this.egressPublisher = egressPublisher;
    }

    SessionProxy session(final ClusterSession clusterSession)
    {
        this.clusterSession = clusterSession;
        return this;
    }

    public long sessionId()
    {
        return clusterSession.id();
    }

    public boolean challenge(final byte[] encodedChallenge)
    {
        if (egressPublisher.sendChallenge(clusterSession, encodedChallenge))
        {
            clusterSession.state(CHALLENGED, "challenged");
            return true;
        }

        return false;
    }

    public boolean authenticate(final byte[] encodedPrincipal)
    {
        ClusterSession.checkEncodedPrincipalLength(encodedPrincipal);
        clusterSession.authenticate(encodedPrincipal);

        return true;
    }

    public void reject()
    {
        clusterSession.reject(
            EventCode.AUTHENTICATION_REJECTED, ConsensusModule.Configuration.SESSION_REJECTED_MSG, null);
    }
}
