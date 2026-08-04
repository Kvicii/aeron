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

/**
 * Services implement {@link io.aeron.cluster.service.ClusteredService} and have their lifecycle managed by the
 * {@link io.aeron.cluster.service.Cluster}. This is where application logic is contained.
 * <p>
 * <b>写集群业务代码时必须守住的一条铁律: 确定性</b>. 服务在每个节点上重放同一份日志, 必须得到相同结果 ——
 * 因此严禁在服务逻辑里使用 {@code System.currentTimeMillis()}、随机数、遍历顺序不定的集合、
 * 依赖外部 IO 的结果. 时间要用 {@code Cluster.time()}(leader 赋予并随日志复制),
 * 定时任务要用 {@code Cluster.scheduleTimer()}(到期事件会写进日志).
 * <p>
 * 服务容器通常单独起进程(与共识模块分离), 于是业务崩溃不连累共识, GC 也互不干扰;
 * 二者通过共享内存计数器与控制流协作.
 */
package io.aeron.cluster.service;