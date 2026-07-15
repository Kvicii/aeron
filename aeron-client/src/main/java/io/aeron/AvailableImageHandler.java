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

/**
 * Interface for notification of new {@link Image}s becoming available under a {@link Subscription}.
 * <p>
 * Image 可用通知回调: 对端 publication 与本端 subscription 联通(网络流则 SETUP 帧握手完成、
 * IPC 则直接挂接 log buffer)时, driver 发 ON_AVAILABLE_IMAGE 事件, client conductor 把 Image
 * 挂入 Subscription 后在 conductor 线程上回调本接口. 一个 Subscription 可有多个 Image
 * (每个发布者 session 一个), 每次联通各回调一次. 可全局注册(Aeron.Context)或在
 * addSubscription 时按订阅注册; 常用于感知"对端上线"以触发业务侧初始化.
 */
@FunctionalInterface
public interface AvailableImageHandler
{
    /**
     * Method called by Aeron to deliver notification of a new {@link Image} being available for polling.
     * <p>
     * Within this callback reentrant calls to  the {@link Aeron} client are not permitted and
     * will result in undefined behaviour.
     * <p>
     * 在 conductor duty cycle 内被调用, 禁止重入 client(如 addSubscription/close);
     * 回调里可以安全地读 Image 元数据, 但 poll 消费通常留给业务线程.
     *
     * @param image that is now available
     */
    void onAvailableImage(Image image);
}
