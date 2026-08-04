/*
 * Copyright 2026 Adaptive Financial Consulting Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.aeron.archive.client;

/**
 * Interface for delivering notifications about changes in state of a {@link PersistentSubscription}.
 */
/**
 * Listener for state changes of a {@link PersistentSubscription}.
 * <p>
 * 回调"当前在读 live 还是在读 replay". 因为切换对使用方是透明的,
 * 需要感知时(如监控落后程度)才用它 —— 一直停在 replay 说明始终追不上实时流.
 */
public interface PersistentSubscriptionListener
{
    /**
     * Called when the {@link PersistentSubscription} transitions to consuming from the live channel.
     */
    void onLiveJoined();

    /**
     * Called when the {@link PersistentSubscription} stops consuming from the live channel.
     */
    void onLiveLeft();

    /**
     * Called when the {@link PersistentSubscription} encounters an error.
     * <p>
     * This will be called for both terminal and non-terminal errors.
     *
     * @param e the exception that caused the error.
     * @see PersistentSubscription#hasFailed()
     */
    void onError(Exception e);
}
