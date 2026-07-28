/*
 * Copyright 2026 Adaptive Financial Consulting Limited.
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
package io.aeron.cluster;

/**
 * Interface for determining AppVersion compatibility, so that a custom policy can be supplied via
 * {@link ConsensusModule.Context#appVersionValidator(VersionValidator)} and
 * {@link io.aeron.cluster.service.ClusteredServiceContainer.Context#appVersionValidator(VersionValidator)}.
 * <p>
 * The default implementation is {@link AppVersionValidator#SEMANTIC_VERSIONING_VALIDATOR} which uses
 * {@link org.agrona.SemanticVersion} major version for checking compatibility.
 * <p>
 * <b>业务版本</b>的兼容性策略（与 Aeron 自身的协议版本无关）. 在两处被校验:
 * 收到新任期宣告时（对方节点的 appVersion）与加载快照时（写快照那一方的 appVersion）.
 * <p>
 * 存在的理由: 集群的一致性建立在"所有节点对同一份日志的解释相同"之上,
 * 而业务代码升级可能改变这个解释. 若新旧版本混跑于同一集群, 各节点算出的状态会悄悄分叉——
 * 这类错误没有任何即时症状, 往往到打快照或换主时才暴露, 届时已难以追溯.
 * 因此宁可在启动或换届时<b>直接拒绝</b>, 让滚动升级的不兼容变更立刻可见.
 * <p>
 * 默认策略按语义化版本的 major 位判断, 即认为 minor/patch 升级不改变日志解释.
 * 若业务的兼容规则不同（例如 minor 也会改状态机），应自行实现本接口替换掉默认策略.
 */
@FunctionalInterface
public interface VersionValidator
{
    /**
     * Check version compatibility between configured context appVersion and appVersion in
     * new leadership term or snapshot.
     *
     * @param contextAppVersion   configured appVersion value from context.
     * @param appVersionUnderTest to check against configured appVersion.
     * @return true for compatible or false for not compatible.
     */
    boolean isVersionCompatible(int contextAppVersion, int appVersionUnderTest);
}
