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
 * Supplier of credentials for authentication with a system.
 * <p>
 * Implement this interface to supply credentials for clients. If no credentials are required then the
 * {@link NullCredentialsSupplier} can be used.
 * <p>
 * 客户端侧凭证供给, 与服务端的 {@link Authenticator} 隔网对接: {@link #encodedCredentials()} 提供随
 * Session Connect 一起上送的凭证; 若服务端选择质询, 客户端收到质询数据后回调 {@link #onChallenge}
 * 据以生成质询应答的凭证. 二者恰好喂给服务端 Authenticator 的 onConnectRequest 与 onChallengeResponse.
 * 无需认证时用 {@link NullCredentialsSupplier}(两处都返回空数组).
 */
public interface CredentialsSupplier
{
    /**
     * Provide encoded credentials to be included in Session Connect message a system.
     *
     * @return encoded credentials to be included in the Session Connect message to a system.
     */
    byte[] encodedCredentials();

    /**
     * Given some encoded challenge, provide the credentials to be included in a Challenge Response as part of
     * authentication with a system.
     *
     * @param encodedChallenge from the cluster to use in providing a credential.
     * @return encoded credentials to be included in the Challenge Response to the system.
     */
    byte[] onChallenge(byte[] encodedChallenge);
}
