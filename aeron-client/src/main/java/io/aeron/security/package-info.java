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
/**
 * Basic security infrastructure for authenticating sessions by delegating to a supplied instance of an
 * {@link io.aeron.security.Authenticator}.
 * <p>
 * New connection requests will be allocated a unique 64-bit session identity which is first passed to
 * {@link io.aeron.security.Authenticator#onConnectRequest(long, byte[], long)}. Once the response stream to the client
 * is connected then the system will make periodic calls to
 * {@link io.aeron.security.Authenticator#onConnectedSession(io.aeron.security.SessionProxy, long)} until the
 * {@link io.aeron.security.Authenticator} updates the status of the {@link io.aeron.security.SessionProxy} to indicate
 * if the session is authenticated, needs to be challenged, or is rejected.
 * <p>
 * 本包同时含<b>认证</b>({@link io.aeron.security.Authenticator}, 你是谁)与
 * <b>授权</b>({@link io.aeron.security.AuthorisationService}, 你能做什么)两套 SPI.
 * <p>
 * 认证被拆成"收凭证"与"做决定"两组方法, 原因见 Authenticator 的说明:
 * 凭证随 ConnectRequest 先到, 但此刻回程通道未必连通、无法回话, 只能先缓存;
 * 待通道就绪后状态机才周期性调"做决定"那组拍板.
 * <p>
 * 默认实现全部放行 —— Aeron 不假设部署环境有身份体系, 安全边界默认交给网络层.
 */
package io.aeron.security;