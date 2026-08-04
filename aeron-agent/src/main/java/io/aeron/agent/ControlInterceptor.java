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
package io.aeron.agent;

import net.bytebuddy.asm.Advice;
import org.agrona.DirectBuffer;

import static io.aeron.agent.ArchiveEventLogger.LOGGER;

/**
 * ByteBuddy advice for logging archive control protocol responses.
 * <p>
 * 织在控制响应的发送点上, 记录 archive 回给客户端的结果.
 * 与 {@link ArchiveInterceptor}(记请求)配对, 于是一次控制交互的两端都可见 ——
 * 排查"请求发了没回应"时能确定卡在哪一侧.
 */
class ControlInterceptor
{
    static class ControlRequest
    {
        @Advice.OnMethodEnter
        static void onFragment(
            @Advice.Argument(0) final DirectBuffer buffer,
            @Advice.Argument(1) final int offset,
            @Advice.Argument(2) final int length)
        {
            LOGGER.logControlRequest(buffer, offset, length);
        }
    }

    static class ControlResponse
    {
        @Advice.OnMethodEnter
        static void logSendResponse(final DirectBuffer buffer, final int offset, final int length)
        {
            LOGGER.logControlResponse(buffer, offset, length);
        }
    }

    static class RecordingSignal
    {
        @Advice.OnMethodEnter
        static void logSendSignal(final DirectBuffer buffer, final int offset, final int length)
        {
            LOGGER.logRecordingSignal(buffer, offset, length);
        }
    }
}
