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

import org.agrona.concurrent.status.CountersReader;

/**
 * Interface for notification of{@link Counter}s becoming available via a {@link Aeron} client.
 * <p>
 * counter 可用通知回调: 任意 client 在 driver 上创建 counter 后, driver 向所有 client 广播
 * ON_COUNTER_READY 事件, 各 client conductor 在自己线程上回调本接口——因此能观察到整个系统
 * (而不只是本进程)新出现的 counter, 这是跨进程指标发现机制(计数器本体在 CnC 共享内存里,
 * 用 counterId 经 {@link CountersReader} 即可零拷贝读值). 经 Aeron.Context 的
 * availableCounterHandler(或 addAvailableCounterHandler 动态追加)注册.
 */
@FunctionalInterface
public interface AvailableCounterHandler
{
    /**
     * Method called by Aeron to deliver notification of a {@link Counter} being available.
     * <p>
     * Within this callback reentrant calls to the {@link Aeron} client are not permitted and
     * will result in undefined behaviour.
     * <p>
     * 在 conductor duty cycle 内被调用, 重入 client(如再 addCounter)会破坏 conductor 状态,
     * 需要发起新操作时应把动作转投到别的线程执行.
     *
     * @param countersReader for more detail on the counter.
     * @param registrationId for the counter.
     * @param counterId      that is available.
     */
    void onAvailableCounter(CountersReader countersReader, long registrationId, int counterId);
}
