/*
 * Copyright 2026 Adaptive Financial Consulting Limited.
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
package io.aeron.archive.client;

import io.aeron.archive.codecs.ControlResponseCode;

/**
 * Listener for asynchronous archive client operations.
 * <p>
 * {@code AsyncAeronArchive} 的结果回调: 因为它<b>不阻塞等待</b>, 结果只能异步送回.
 * 兼作录制描述符消费者, 于是列目录也走同一套回调.
 */
interface AsyncAeronArchiveListener extends RecordingDescriptorConsumer
{
    void onConnected();

    void onDisconnected();

    void onControlResponse(long correlationId, long relevantId, ControlResponseCode code, String errorMessage);

    void onError(Exception error);
}
