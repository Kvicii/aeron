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
 * Validate if the driver should terminate based on the provided token.
 */
@FunctionalInterface
/**
 * Validator for whether a driver termination request should be honoured.
 * <p>
 * 任何能读写 CnC 文件的进程都可以发终止命令, 因此必须有一道<b>授权关卡</b>:
 * 本接口据请求带的 token 决定放行与否.
 * <p>
 * 默认是 {@link DefaultDenyTerminationValidator}(<b>一律拒绝</b>) —— 安全默认值,
 * 要用远程终止必须显式换成允许的实现并自己校验 token.
 */
public interface TerminationValidator
{
    /**
     * Should the given termination request be considered valid or not.
     *
     * @param aeronDir    of the driver.
     * @param tokenBuffer of the token in the request.
     * @param tokenOffset of the token within the buffer.
     * @param tokenLength of the token within the buffer.
     * @return true if request is to be considered valid and the driver termination hook should be run or false if not.
     */
    boolean allowTermination(File aeronDir, DirectBuffer tokenBuffer, int tokenOffset, int tokenLength);
}
