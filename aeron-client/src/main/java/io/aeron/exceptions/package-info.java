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
 * Common exception used by Aeron which are all unchecked.
 * <p>
 * 全部为 unchecked: 低延迟路径上不希望被受检异常逼着写 try/catch, 也不希望它出现在方法签名里.
 * <p>
 * {@code AeronException} 带一个 {@code Category}(FATAL / ERROR / WARN), 由 errorHandler 据此决定
 * 是终止 Agent 还是记录后继续 —— 这是"哪些错误该让进程死"的统一判据.
 */
package io.aeron.exceptions;