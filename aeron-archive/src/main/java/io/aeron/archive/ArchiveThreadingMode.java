/*
 * Copyright 2014-2025 Real Logic Limited.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *  https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */
package io.aeron.archive;

/**
 * Threading mode to be employed by the {@link org.agrona.concurrent.Agent}s in the {@link Archive}.
 */
/**
 * Threading mode for the archive conductor and its sessions.
 * <p>
 * 与 driver 的 {@code ThreadingMode} 同理: {@code DEDICATED} 给录制与回放各一条专属线程
 * (吞吐高、互不干扰, 但跨线程交接会话); {@code SHARED} 全塞进 conductor 一条线程(省资源, 会互相排队);
 * {@code INVOKER} 不起线程, 交调用方驱动 —— 常与内嵌 driver 组合成单线程进程.
 */
public enum ArchiveThreadingMode
{
    /**
     * No threads are started in the {@link Archive}.
     * <p>
     * The {@link Archive} will be made runnable via an {@link Archive#invoker()}
     */
    INVOKER,

    /**
     * One thread shared by all {@link Archive} {@link org.agrona.concurrent.Agent}s.
     */
    SHARED,

    /**
     * 3 Threads, one dedicated to each of the {@link org.agrona.concurrent.Agent}s.
     */
    DEDICATED
}
