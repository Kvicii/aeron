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

import org.agrona.BitUtil;

import static java.lang.System.getProperty;

/**
 * 旧版"首选接收者"流控策略（已废弃，should not be used）。
 *
 * <p>通过 ASF 字段的固定字节前缀（PREFERRED_ASF_BYTES）标识首选接收者，
 * 以决定哪些接收者参与木桶流控。语义与 {@link TaggedMulticastFlowControl} 重叠，
 * 但后者用 long 类型 groupTag 更灵活、更易配置。
 *
 * <p>保留原因：向后兼容旧版客户端，{@link TaggedMulticastFlowControl#matchesTag}
 * 内部会兼容这里的 4 字节 ASF 前缀格式。
 *
 * @deprecated 请使用 {@link TaggedMulticastFlowControl}
 */
@Deprecated
public class PreferredMulticastFlowControl extends TaggedMulticastFlowControl
{
    /**
     * 系统属性：用于设置 SM 中的 ASF（Application Specific Feedback），
     * 十六进制字符串表示首选接收者标识。
     *
     * <p>已被 {@link Configuration#RECEIVER_GROUP_TAG_PROP_NAME} 替代。
     */
    public static final String PREFERRED_ASF_PROP_NAME = "aeron.PreferredMulticastFlowControl.asf";

    /**
     * 默认 ASF 值（全 F，即 64 位全 1）。
     */
    public static final String PREFERRED_ASF_DEFAULT = "FFFFFFFFFFFFFFFF";

    /**
     * Default constructor.
     */
    public PreferredMulticastFlowControl()
    {
    }

    static final String PREFERRED_ASF = getProperty(PREFERRED_ASF_PROP_NAME, PREFERRED_ASF_DEFAULT);
    static final byte[] PREFERRED_ASF_BYTES = BitUtil.fromHex(PREFERRED_ASF);
}
