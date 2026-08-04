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
package io.aeron.archive;

import io.aeron.archive.client.ArchiveException;
import io.aeron.security.CredentialsSupplier;

/**
 * Credentials supplier used when this archive connects to a source archive for replication.
 * <p>
 * 复制时本 archive 是<b>客户端</b>, 要向源 archive 出示凭证 —— 于是需要一份自己的 CredentialsSupplier.
 * 这也解释了为什么开启认证的部署里, 复制目标也必须配置凭证, 否则拉不动数据.
 */
class ReplicationCredentialsSupplier implements CredentialsSupplier
{
    private final byte[] encodedCredentials;

    ReplicationCredentialsSupplier(final byte[] encodedCredentials)
    {
        this.encodedCredentials = encodedCredentials;
    }

    public byte[] encodedCredentials()
    {
        return encodedCredentials;
    }

    public byte[] onChallenge(final byte[] encodedChallenge)
    {
        throw new ArchiveException("Replication does not support challenge/response authentication");
    }
}
