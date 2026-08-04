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

import org.agrona.LangUtil;

/**
 * Result holder for a command that may complete asynchronously.
 *
 * @param <T> type of the result value.
 *            <p>
 *            承载跨线程命令的结果. driver 内部很多操作要绕到别的线程执行(见各 Proxy),
 *            发起方需要一个地方接结果, 由本类持有并在完成时置位.
 */
final class CommandResult<T>
{
    private volatile T value;
    private volatile Throwable error;

    void ok(final T value)
    {
        this.value = value;
    }

    void error(final Throwable error)
    {
        this.error = error;
    }

    T get()
    {
        final Throwable error = this.error;
        if (null != error)
        {
            LangUtil.rethrowUnchecked(error);
        }
        return value;
    }
}
