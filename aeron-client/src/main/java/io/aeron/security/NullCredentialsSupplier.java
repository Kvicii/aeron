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

import org.agrona.collections.ArrayUtil;

/**
 * Null provider of credentials when no authentication is required.
 */
/**
 * Default {@link CredentialsSupplier} which supplies empty credentials.
 * <p>
 * 客户端侧的默认凭证提供者: 提供<b>空凭证</b>. 与服务端默认放行的
 * {@code DefaultAuthenticatorSupplier} 配套 —— 不配置任何安全时握手照样能通过.
 * 需要认证时换成自己的实现, 在 {@code onChallenge} 里给出挑战应答的凭证.
 */
public class NullCredentialsSupplier implements CredentialsSupplier
{
    /**
     * Default constructor.
     */
    public NullCredentialsSupplier()
    {
    }

    /**
     * Null credentials are an empty array of bytes.
     */
    public static final byte[] NULL_CREDENTIAL = ArrayUtil.EMPTY_BYTE_ARRAY;

    /**
     * {@inheritDoc}
     */
    public byte[] encodedCredentials()
    {
        return NULL_CREDENTIAL;
    }

    /**
     * {@inheritDoc}
     */
    public byte[] onChallenge(final byte[] encodedChallenge)
    {
        return NULL_CREDENTIAL;
    }
}
