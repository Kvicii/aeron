/*
 * Copyright 2025 Adaptive Financial Consulting Limited.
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
package io.aeron.driver.media;

import java.net.InetSocketAddress;
import java.net.NetworkInterface;

import static java.util.Objects.requireNonNull;

/**
 * A network interface that has been resolved to a concrete interface and address.
 *
 * @param localInterface the matched network interface.
 * @param address        the local address to bind to on that interface.
 *                       <p>
 *                       {@link UnresolvedInterface} 解析后的结果: 确定了走哪块网卡、绑哪个本地地址.
 *                       组播还要用 localInterface 去加入组, 因此不能只保留地址.
 */
record ResolvedInterface(NetworkInterface localInterface, InetSocketAddress address)
{
    ResolvedInterface
    {
        requireNonNull(address, "address must not be null");
    }
}
