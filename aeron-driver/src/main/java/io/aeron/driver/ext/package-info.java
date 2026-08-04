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
 * Package for extending the behaviour of the driver with features such as debug endpoints and congestion control
 * implementations.
 * <p>
 * 两类扩展: <b>CUBIC 拥塞控制</b>(跨广域网时替换默认的静态窗口)与<b>丢包注入端点</b>
 * (在收发路径上按策略丢帧, 用来验证 NAK 重传、gap 填洞等只有丢包才会走到的分支).
 * 后者仅测试用, 生产不加载.
 */
package io.aeron.driver.ext;