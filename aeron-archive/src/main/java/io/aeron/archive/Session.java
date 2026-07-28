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
 * Sessions are created by the conductor but perform their work on a different {@link SessionWorker} potentially. After
 * construction sessions are safely published to the {@link SessionWorker} and thereafter interacted with only from
 * that thread until they are done. Once done they are closed from the conductor.
 * <p>
 * Archive 里<b>一切长期任务</b>的统一抽象: 一次录制、一次回放、一次跨 Archive 复制、
 * 一次目录查询, 都是一个 Session. 它们共用一套生命周期, 由 {@link SessionWorker} 驱动.
 * <p>
 * <b>线程归属是理解本接口的关键</b>（也是类注释里那段英文的重点）:
 * Session 由 {@code ArchiveConductor} 线程<b>创建</b>, 随后被交给某个 SessionWorker 线程,
 * 此后<b>只有那个线程能碰它</b>, 直到 {@link #isDone()} 为真才由 conductor 回收.
 * 这条纪律让每个 Session 内部无需任何同步 —— 单写入者原则在 Archive 的体现.
 * <p>
 * 因此 Archive 是多线程的: conductor 管调度与目录, recorder 线程跑录制会话,
 * replayer 线程跑回放会话（ThreadingMode 决定是否合并）. 录制与回放互不阻塞.
 * <p>
 * {@link #abort(String)} 与 {@link #close()} 语义不同, 别混:
 * abort 是<b>请求</b>提前结束（原因会带给客户端）, 会话仍需自行走到 isDone;
 * close 才是真正释放资源, 最终由 conductor 回收（专用模式下 recorder/replayer 线程只把会话入队, 真正 close 在 conductor 线程）.
 * <p>
 * {@link #doWork()} 必须非阻塞并返回本轮完成的工作量, 供上层空闲策略退避 —— 与 Agrona
 * {@code Agent} 的约定一致.
 */
interface Session
{
    void abort(String reason);

    boolean isDone();

    int doWork();

    long sessionId();

    void close();
}
