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
package io.aeron.driver;

import org.agrona.Strings;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.CompositeAgent;

import java.util.List;

/**
 * 给 Agrona {@link CompositeAgent} 挂名的薄包装: 在组合 roleName 前拼上 driver 的 aeronDirectoryName.
 * <p>
 * 用于收缩线程数的 threading mode(见 {@link MediaDriver} 启动逻辑): SHARED 模式把
 * conductor + sender + receiver 三个 Agent 串进同一线程轮转, SHARED_NETWORK 模式合并 sender + receiver.
 * 组合后的线程名若只用 CompositeAgent 默认的 "[sender, receiver, ...]", 同机跑多个 driver 时无法区分
 * 线程属于哪个实例; 以 aeronDirectoryName 作前缀后, jstack / 监控里一眼可辨.
 */
class NamedCompositeAgent extends CompositeAgent
{
    private final String name;

    NamedCompositeAgent(final String name, final Agent... agents)
    {
        super(agents);
        this.name = name;
    }

    NamedCompositeAgent(final String name, final List<? extends Agent> agents)
    {
        super(agents);
        this.name = name;
    }

    public String roleName()
    {
        final String prefix = Strings.isEmpty(name) ? "" : name + " ";
        return prefix + super.roleName();
    }
}
