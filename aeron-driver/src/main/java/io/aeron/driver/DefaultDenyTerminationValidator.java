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

import org.agrona.DirectBuffer;

import java.io.File;

/**
 * Default implementation of {@link TerminationValidator} that always denies termination.
 */
/**
 * Termination validator which denies all requests.
 * <p>
 * <b>默认实现</b>: 拒绝一切终止请求. 这是"安全默认"的体现 —— 误配或恶意进程都无法把 driver 关掉.
 */
public class DefaultDenyTerminationValidator implements TerminationValidator
{
    /**
     * Default constructor.
     */
    public DefaultDenyTerminationValidator()
    {
    }

    /**
     * {@inheritDoc}
     */
    public boolean allowTermination(
        final File aeronDir, final DirectBuffer tokenBuffer, final int tokenOffset, final int tokenLength)
    {
        return false;
    }
}
