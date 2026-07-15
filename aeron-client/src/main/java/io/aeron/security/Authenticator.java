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
 * Interface for an Authenticator to handle authentication of clients to a system.
 * <p>
 * The session-id refers to the authentication session and not the Aeron transport session assigned to a publication.
 * <p>
 * 服务端认证 SPI, 是 Archive / Cluster 握手的裁决者. 由 Archive 的 ControlSession 或 Cluster 的
 * ClusterSession 状态机驱动: 客户端发来 ConnectRequest 时先 {@link #onConnectRequest} 交付凭证暂存,
 * 待其响应通道联通后, 状态机按节拍反复调 {@link #onConnectedSession}, 本接口在此通过 {@link SessionProxy}
 * 拍板 authenticate / challenge / reject 之一.
 * <p>
 * 为何拆成"收凭证"与"做决定"两组方法: 凭证随 ConnectRequest 先到, 但此刻回程 publication 未必已连通,
 * 无法回话; 故 onConnectRequest/{@link #onChallengeResponse} 只负责接收并缓存凭证(无 proxy),
 * 而 onConnectedSession/{@link #onChallengedSession} 才在通道就绪后被周期性调用(proxy 仅在单次调用内有效),
 * 由实现自行管理超时与重试. 这里的 sessionId 指认证会话, 与 publication 的传输 session 无关.
 *
 * @see SessionProxy
 * @see AuthenticatorSupplier
 */
public interface Authenticator
{
    /**
     * Called upon reception of a Connect Request and will be followed up by multiple calls to
     * {@link #onConnectedSession(SessionProxy, long)} once the response channel is connected.
     *
     * @param sessionId          to identify the client session connecting.
     * @param encodedCredentials from the Connect Request. Will not be null, but may be 0 length.
     * @param nowMs              current epoch time in milliseconds.
     */
    void onConnectRequest(long sessionId, byte[] encodedCredentials, long nowMs);

    /**
     * Called upon reception of a Challenge Response from an unauthenticated client.
     *
     * @param sessionId          to identify the client session connecting.
     * @param encodedCredentials from the Challenge Response. Will not be null, but may be 0 length.
     * @param nowMs              current epoch time in milliseconds.
     */
    void onChallengeResponse(long sessionId, byte[] encodedCredentials, long nowMs);

    /**
     * Called when a client's response channel has been connected. This method may be called multiple times until the
     * session timeouts, is challenged, authenticated, or rejected.
     *
     * @param sessionProxy to use to update authentication status. Proxy is only valid for the duration of the call.
     * @param nowMs        current epoch time in milliseconds.
     * @see SessionProxy
     */
    void onConnectedSession(SessionProxy sessionProxy, long nowMs);

    /**
     * Called when a challenged client should be able to accept a response from the authenticator.
     * <p>
     * When this is called, there is no assumption that a Challenge Response has been received, plus this method
     * may be called multiple times.
     * <p>
     * It is up to the concrete class to provide any timeout management.
     *
     * @param sessionProxy to use to update authentication status. Proxy is only valid for the duration of the call.
     * @param nowMs        current epoch time in milliseconds.
     * @see SessionProxy
     */
    void onChallengedSession(SessionProxy sessionProxy, long nowMs);
}
