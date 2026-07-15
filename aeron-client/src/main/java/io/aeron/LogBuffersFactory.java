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
 * Interface for encapsulating the strategy of mapping {@link LogBuffers} at a giving file location.
 * <p>
 * 把"如何将 log 文件映射成 {@link LogBuffers}"抽成策略, 让 {@link ClientConductor} 依赖接口而非具体映射方式.
 * 生产实现是 {@link MappedLogBuffersFactory}(真实 mmap), 测试里则可换成返回内存假缓冲的实现, 从而无需真实
 * driver 与文件即可单测客户端逻辑.
 */
interface LogBuffersFactory
{
    /**
     * Map a log file into memory and wrap each section with a {@link org.agrona.concurrent.UnsafeBuffer}.
     *
     * @param logFileName to be mapped into memory.
     * @return a representation of the mapped log buffer.
     */
    LogBuffers map(String logFileName);
}
