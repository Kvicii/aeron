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
package io.aeron;

import io.aeron.status.PublicationErrorFrame;

/**
 * Interface for handling various error frame messages for publications.
 * <p>
 * 发布端错误帧回调. 当远端 receiver 拒绝或作废某个 image(如无效化)时, 会向发布方 driver 回一个 error frame,
 * 本地 driver 再把它转达给"添加了对应 Publication 的 client"(靠 originalRegistrationId 与错误帧上的
 * registrationId 匹配定向投递). 与 image 可用性通知一样跑在 client conductor 线程上.
 * <p>
 * 注意 {@link io.aeron.status.PublicationErrorFrame} 实例会被复用, 数据仅在回调期内有效; 若要跨线程或
 * 留存, 必须用其 clone() 复制一份.
 * @since 1.47.0
 */
public interface PublicationErrorFrameHandler
{
    /**
     * Default no-op error frame handler.
     */
    PublicationErrorFrameHandler NO_OP = errorFrame -> {};

    /**
     * Called when an error frame for a publication is received by the local driver and needs to be propagated to the
     * appropriate clients. E.g. when an image is invalidated. This callback will reuse the {@link
     * PublicationErrorFrame} instance, so data is only valid for the lifetime of the callback. If the user needs to
     * pass the data onto another thread or hold in another location for use later, then the user needs to make use of
     * the {@link PublicationErrorFrame#clone()} method to create a copy for their own use.
     * <p>
     * This callback will be executed on the client conductor thread, similar to image availability notifications.
     * <p>
     * This notification will only be propagated to clients that have added an instance of the Publication that received
     * the error frame (i.e. the originalRegistrationId matches the registrationId on the error frame).
     *
     * @param errorFrame containing the relevant information about the publication and the error message.
     */
    void onPublicationError(PublicationErrorFrame errorFrame);
}
