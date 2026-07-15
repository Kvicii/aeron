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
package io.aeron.security;

/**
 * Representation of a session during the authentication process from the perspective of an {@link Authenticator}.
 * <p>
 * 认证过程中会话在 {@link Authenticator} 眼里的代理句柄, 是 Authenticator 回吐决定的唯一出口:
 * {@link #challenge}(发质询, 转入 CHALLENGED)、{@link #authenticate}(放行, 转入 AUTHENTICATED)、
 * {@link #reject}(拒绝, 转入 REJECTED)三选一, 对应 ControlSession/ClusterSession 状态机的三条分支.
 * <p>
 * 两个约定: 其一, proxy 仅在传入它的那次回调内有效, 不可存起来跨调用使用(底层对象被状态机复用);
 * 其二, challenge/authenticate 返回 boolean —— true 表示本次已发出, false 表示当前背压发不出、稍后重试,
 * 故实现要能容忍同一决定被多次尝试(幂等).
 *
 * @see Authenticator
 */
public interface SessionProxy
{
    /**
     * The identity of the potential session assigned by the system.
     *
     * @return identity for the potential session.
     */
    long sessionId();

    /**
     * Inform the system that the session requires a challenge by sending the provided encoded challenge.
     *
     * @param encodedChallenge to be sent to the client.
     * @return true if challenge was accepted to be sent at present time or false if it will be retried later.
     */
    boolean challenge(byte[] encodedChallenge);

    /**
     * Inform the system that the session has met authentication requirements.
     *
     * @param encodedPrincipal that has passed authentication.
     * @return true if authentication was accepted at present time or false if it will be retried later.
     */
    boolean authenticate(byte[] encodedPrincipal);

    /**
     * Inform the system that the session should be rejected.
     */
    void reject();
}
