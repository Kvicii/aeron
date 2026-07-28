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

import org.agrona.collections.ArrayListUtil;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.CountedErrorHandler;

import java.util.ArrayList;

/**
 * This is a common workflow to {@link Session} handling in the archive. Hooks are provided for specialisation as
 * protected methods.
 * <p>
 * {@link Session} 的<b>驱动器</b>: 一个 Agent 线程轮询一批会话, 每轮给每个会话一次 {@code doWork},
 * 完成的就地移除并关闭. Archive 用它开出多个专职线程 —— recorder 跑录制会话、
 * replayer 跑回放会话 —— 于是录制与回放天然并行且互不阻塞.
 * <p>
 * 两处设计值得注意:
 * <ul>
 *     <li><b>单个会话抛异常不影响其他会话</b>: 每次 doWork 都套 try/catch 交给 errorHandler.
 *     一次回放出错不该让同一线程上的其他录制跟着死;</li>
 *     <li><b>倒序遍历 + fastUnorderedRemove</b>: 移除完成的会话是 O(1)（末元素填空位）,
 *     且不影响尚未访问的下标 —— 遍历中安全删除的惯用手法.</li>
 * </ul>
 * <p>
 * 几个 protected 钩子（{@code preSessionsClose} / {@code postSessionsClose} / {@code closeSession}）
 * 供子类插入自己的收尾逻辑, 例如录制线程需要在关闭全部会话前先停掉订阅.
 *
 * @param <T> session type
 */
class SessionWorker<T extends Session> implements Agent
{
    private final ArrayList<T> sessions = new ArrayList<>();
    private final String roleName;
    protected final CountedErrorHandler errorHandler;
    private boolean isClosed = false;

    SessionWorker(final String roleName, final CountedErrorHandler errorHandler)
    {
        this.roleName = roleName;
        this.errorHandler = errorHandler;
    }

    /**
     * {@inheritDoc}
     */
    public String roleName()
    {
        return roleName;
    }

    /**
     * {@inheritDoc}
     */
    public int doWork()
    {
        int workCount = 0;

        final ArrayList<T> sessions = this.sessions;
        for (int lastIndex = sessions.size() - 1, i = lastIndex; i >= 0; i--)
        {
            final T session = sessions.get(i);
            try
            {
                workCount += session.doWork();
            }
            catch (final Exception ex)
            {
                errorHandler.onError(ex);
            }

            if (session.isDone())
            {
                ArrayListUtil.fastUnorderedRemove(sessions, i, lastIndex--);
                closeSession(session);
            }
        }

        return workCount;
    }

    /**
     * {@inheritDoc}
     */
    public final void onClose()
    {
        if (isClosed)
        {
            return;
        }

        isClosed = true;

        try
        {
            preSessionsClose();
        }
        catch (final Exception ex)
        {
            errorHandler.onError(ex);
        }

        for (int i = 0, size = sessions.size(); i < size; i++)
        {
            closeSession(sessions.get(i));
        }

        postSessionsClose();
    }

    /**
     * {@inheritDoc}
     */
    protected void abort()
    {
    }

    /**
     * {@inheritDoc}
     */
    protected void closeSession(final T session)
    {
        try
        {
            session.close();
        }
        catch (final Exception ex)
        {
            errorHandler.onError(ex);
        }
    }

    /**
     * {@inheritDoc}
     */
    protected void postSessionsClose()
    {
    }

    /**
     * {@inheritDoc}
     */
    protected void preSessionsClose()
    {
    }

    /**
     * {@inheritDoc}
     */
    protected void addSession(final T session)
    {
        sessions.add(session);
    }
}
