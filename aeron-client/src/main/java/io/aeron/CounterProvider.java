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

import org.agrona.DirectBuffer;
import org.agrona.concurrent.status.AtomicCounter;

/**
 * Functional interface that abstracts creation of the counters.
 * <p>
 * 抽象计数器的分配来源, 让上层组件不关心 counter 到底建在哪: 既可经 {@link Aeron} 客户端请 driver 在 CnC
 * 共享内存里分配(进程外 AeronStat 可见), 也可由进程内的 CountersManager 直接分配. key 是可选的机读标识
 * 数据(用于程序按结构反查), label 是必填的人读标签(显示在监控工具里); keyBuffer 为 null 则不拷贝 key.
 */
@FunctionalInterface
public interface CounterProvider
{
    /**
     * Allocate a counter record and wrap it with a new {@link AtomicCounter} for use.
     * <p>
     * If the keyBuffer is null then a copy of the key is not attempted.
     *
     * @param typeId      for the counter.
     * @param keyBuffer   containing the optional key for the counter.
     * @param keyOffset   within the keyBuffer at which the key begins.
     * @param keyLength   of the key in the keyBuffer.
     * @param labelBuffer containing the mandatory label for the counter.
     * @param labelOffset within the labelBuffer at which the label begins.
     * @param labelLength of the label in the labelBuffer.
     * @return the counter object.
     */
    AtomicCounter newCounter(
        int typeId,
        DirectBuffer keyBuffer,
        int keyOffset,
        int keyLength,
        DirectBuffer labelBuffer,
        int labelOffset,
        int labelLength);
}
