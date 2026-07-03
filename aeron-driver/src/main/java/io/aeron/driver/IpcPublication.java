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

import io.aeron.Aeron;
import io.aeron.CommonContext;
import io.aeron.driver.buffer.RawLog;
import io.aeron.driver.status.SystemCounters;
import io.aeron.logbuffer.LogBufferDescriptor;
import io.aeron.logbuffer.LogBufferUnblocker;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;
import org.agrona.collections.ArrayListUtil;
import org.agrona.collections.ArrayUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.Position;
import org.agrona.concurrent.status.ReadablePosition;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.*;

import static io.aeron.ErrorCode.IMAGE_REJECTED;
import static io.aeron.driver.status.SystemCounterDescriptor.*;
import static io.aeron.logbuffer.LogBufferDescriptor.*;
import static org.agrona.BitUtil.SIZE_OF_LONG;

/**
 * IPC Publication 的 Driver 侧管理对象，封装了基于共享内存的进程内流（同进程 Publisher/Subscriber）。
 *
 * <p>IPC 传输架构（与 UDP 传输对比）：
 * <pre>
 *   Client Publication.offer()
 *       │ 直接写入共享内存 LogBuffer（mmap 文件）
 *       ▼
 *   RawLog（3个 Term Buffer + MetaData Buffer）
 *       │ 消费者直接读取，无网络拷贝、无序列化
 *       ▼
 *   Client Image.poll() → 应用层 FragmentHandler
 * </pre>
 *
 * <p>与 UDP Publication 的关键区别：
 * <ul>
 *   <li>无 Sender/Receiver 线程参与，完全旁路 Driver 数据路径</li>
 *   <li>流控由 Driver Conductor 线程计算并更新 publisherLimit Counter</li>
 *   <li>多个 Subscriber 的 subscriberPositions 数组，min 决定写窗口</li>
 * </ul>
 *
 * <p>生命周期状态机：
 * <pre>
 *   ACTIVE → DRAINING（refCount=0，等待消费者追上）
 *          → LINGER（producerPosition 被追上）
 *          → DONE（资源释放）
 *   ACTIVE → LINGER（revoke 强制撤销）→ DONE
 * </pre>
 */
public final class IpcPublication implements DriverManagedResource, Subscribable
{
    @SuppressWarnings("JavadocVariable")
    enum State
    {
        ACTIVE, DRAINING, LINGER, DONE
    }

    private static final ReadablePosition[] EMPTY_POSITIONS = new ReadablePosition[0];
    private static final InetSocketAddress IPC_SRC_ADDRESS = new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);

    private final long registrationId;
    private final long tag;
    private final long unblockTimeoutNs;                  // 阻塞超时：多久未被消费视为死锁
    private final long untetheredWindowLimitTimeoutNs;    // 未绑定订阅者超出窗口的宽限期
    private final long untetheredLingerTimeoutNs;         // 未绑定订阅者 LINGER 等待时长
    private final long untetheredRestingTimeoutNs;        // 未绑定订阅者 RESTING 休眠时长
    private final long imageLivenessTimeoutNs;
    private final long responseCorrelationId;
    private final String channel;
    private final int sessionId;
    private final int streamId;
    private final int startingTermId;
    private final int startingTermOffset;
    private final int positionBitsToShift;      // log2(termBufferLength)，用于 position ↔ termId/offset 转换
    private final int termBufferLength;
    private final int mtuLength;
    private final int termWindowLength;         // 发布窗口大小 = termBufferLength * windowFactor
    private final int initialTermId;
    private final int tripGain;                 // tripLimit 步进量 = termWindowLength >> 3，减少 publisherLimit 更新频率
    private long tripLimit;                     // publisherLimit 下次更新的触发阈值
    private long consumerPosition;              // 所有订阅者中最大（最快）的消费位置，用于清理缓冲区
    private long lastConsumerPosition;          // 上次检测阻塞时的消费位置
    private long timeOfLastConsumerPositionUpdateNs;
    private long cleanPosition;                 // 已清零的位置，防止消费者读到旧数据
    private int refCount = 0;                   // Publication 引用计数，归零触发 DRAINING
    private boolean reachedEndOfLife = false;
    private boolean inCoolDown = false;         // Reject 后的冷却状态，防止反复触发
    private long coolDownExpireTimeNs = 0;
    private final boolean isExclusive;
    private State state = State.ACTIVE;
    private final UnsafeBuffer[] termBuffers;   // 3 个 Term Buffer（循环使用）
    private final Position publisherPos;        // Publisher 当前位置 Counter（共享内存）
    private final Position publisherLimit;      // Publisher 发布上限 Counter（流控，由 Driver 更新）
    private final UnsafeBuffer metaDataBuffer;  // Log MetaData：rawTail、activeTermCount 等
    private ReadablePosition[] subscriberPositions = EMPTY_POSITIONS; // 各订阅者消费位置数组
    private final ArrayList<UntetheredSubscription> untetheredSubscriptions = new ArrayList<>();
    private final RawLog rawLog;
    private final AtomicCounter unblockedPublications;
    private final AtomicCounter publicationsRevoked;
    private final ErrorHandler errorHandler;

    IpcPublication(
        final long registrationId,
        final String channel,
        final MediaDriver.Context ctx,
        final long tag,
        final int sessionId,
        final int streamId,
        final Position publisherPos,
        final Position publisherLimit,
        final RawLog rawLog,
        final boolean isExclusive,
        final PublicationParams params)
    {
        this.registrationId = registrationId;
        this.channel = channel;
        this.tag = tag;
        this.sessionId = sessionId;
        this.streamId = streamId;
        this.isExclusive = isExclusive;
        this.termBuffers = rawLog.termBuffers();
        this.initialTermId = LogBufferDescriptor.initialTermId(rawLog.metaData());
        this.startingTermId = params.termId;
        this.startingTermOffset = params.termOffset;
        this.errorHandler = ctx.errorHandler();

        final int termLength = params.termLength;
        this.termBufferLength = termLength;
        this.mtuLength = params.mtuLength;
        this.positionBitsToShift = LogBufferDescriptor.positionBitsToShift(termLength);
        this.termWindowLength = params.publicationWindowLength;
        this.tripGain = termWindowLength >> 3;
        this.publisherPos = publisherPos;
        this.publisherLimit = publisherLimit;
        this.rawLog = rawLog;
        this.unblockTimeoutNs = ctx.publicationUnblockTimeoutNs();
        untetheredWindowLimitTimeoutNs = params.untetheredWindowLimitTimeoutNs;
        untetheredLingerTimeoutNs = params.untetheredLingerTimeoutNs;
        untetheredRestingTimeoutNs = params.untetheredRestingTimeoutNs;
        this.imageLivenessTimeoutNs = ctx.imageLivenessTimeoutNs();
        this.responseCorrelationId = params.responseCorrelationId;

        final SystemCounters systemCounters = ctx.systemCounters();
        this.unblockedPublications = systemCounters.get(UNBLOCKED_PUBLICATIONS);
        this.publicationsRevoked = systemCounters.get(PUBLICATIONS_REVOKED);

        this.metaDataBuffer = rawLog.metaData();

        consumerPosition = producerPosition();
        lastConsumerPosition = consumerPosition;
        cleanPosition = consumerPosition;
        timeOfLastConsumerPositionUpdateNs = ctx.cachedNanoClock().nanoTime();
    }

    /**
     * Channel URI string for this publication.
     *
     * @return channel URI string for this publication.
     */
    public String channel()
    {
        return channel;
    }

    /**
     * Session id allocated to this stream.
     *
     * @return session id allocated to this stream.
     */
    public int sessionId()
    {
        return sessionId;
    }

    /**
     * Stream id within the channel.
     *
     * @return stream id within the channel.
     */
    public int streamId()
    {
        return streamId;
    }

    /**
     * {@inheritDoc}
     */
    public long subscribableRegistrationId()
    {
        return registrationId;
    }

    long registrationId()
    {
        return registrationId;
    }

    long tag()
    {
        return tag;
    }

    boolean isExclusive()
    {
        return isExclusive;
    }

    int initialTermId()
    {
        return initialTermId;
    }

    int startingTermId()
    {
        return startingTermId;
    }

    int startingTermOffset()
    {
        return startingTermOffset;
    }

    RawLog rawLog()
    {
        return rawLog;
    }

    int publisherLimitId()
    {
        return publisherLimit.id();
    }

    int termBufferLength()
    {
        return termBufferLength;
    }

    int mtuLength()
    {
        return mtuLength;
    }

    /**
     * {@inheritDoc}
     */
    public boolean free()
    {
        return rawLog.free();
    }

    /**
     * {@inheritDoc}
     */
    public void close()
    {
        CloseHelper.close(errorHandler, publisherPos);
        CloseHelper.close(errorHandler, publisherLimit);
        CloseHelper.closeAll(errorHandler, subscriberPositions);

        for (int i = 0, size = untetheredSubscriptions.size(); i < size; i++)
        {
            final UntetheredSubscription untetheredSubscription = untetheredSubscriptions.get(i);
            if (UntetheredSubscription.State.RESTING == untetheredSubscription.state)
            {
                CloseHelper.close(errorHandler, untetheredSubscription.position);
            }
        }
    }

    void reject(final long position, final String reason, final DriverConductor conductor, final long nowNs)
    {
        conductor.onPublicationError(
            registrationId,
            Aeron.NULL_VALUE,
            sessionId(),
            streamId(),
            Aeron.NULL_VALUE,
            Aeron.NULL_VALUE,
            IPC_SRC_ADDRESS,
            IMAGE_REJECTED.value(),
            reason);

        if (!inCoolDown)
        {
            updateConnectedStatus(false);

            conductor.unlinkIpcSubscriptions(this);

            CloseHelper.closeAll(errorHandler, subscriberPositions);
            subscriberPositions = EMPTY_POSITIONS;

            untetheredSubscriptions.clear();

            inCoolDown = true;
        }

        coolDownExpireTimeNs = nowNs + imageLivenessTimeoutNs;
    }

    /**
     * {@inheritDoc}
     */
    public void addSubscriber(
        final SubscriptionLink subscriptionLink, final ReadablePosition subscriberPosition, final long nowNs)
    {
        subscriberPositions = ArrayUtil.add(subscriberPositions, subscriberPosition);
        if (!subscriptionLink.isTether())
        {
            untetheredSubscriptions.add(new UntetheredSubscription(subscriptionLink, subscriberPosition, nowNs));
        }

        updateConnectedStatus(true);
    }

    /**
     * {@inheritDoc}
     */
    public void removeSubscriber(final SubscriptionLink subscriptionLink, final ReadablePosition subscriberPosition)
    {
        subscriberPositions = ArrayUtil.remove(subscriberPositions, subscriberPosition);
        subscriberPosition.close();

        if (!subscriptionLink.isTether())
        {
            for (int lastIndex = untetheredSubscriptions.size() - 1, i = lastIndex; i >= 0; i--)
            {
                if (untetheredSubscriptions.get(i).subscriptionLink == subscriptionLink)
                {
                    ArrayListUtil.fastUnorderedRemove(untetheredSubscriptions, i, lastIndex);
                    break;
                }
            }
        }

        if (0 == subscriberPositions.length)
        {
            updateConnectedStatus(false);
        }
    }

    /**
     * IpcPublication 生命周期状态机，由 Driver Conductor 定时驱动。
     *
     * <p>状态转换：
     * <pre>
     *   ACTIVE ──(revoked)──────────────────────────→ LINGER → DONE
     *   ACTIVE ──(refCount=0, decRef)─→ DRAINING
     *                                       │ (所有消费者追上)→ LINGER → DONE
     *                                       │ (有阻塞)→ unblock 继续等待
     * </pre>
     */
    public void onTimeEvent(final long timeNs, final long timeMs, final DriverConductor conductor)
    {
        switch (state)
        {
            case ACTIVE:
            {
                if (isPublicationRevoked(metaDataBuffer))
                {
                    // Publication 被强制撤销（revoke）：立即停止发布，进入 LINGER
                    final long revokedPos = producerPosition();
                    publisherLimit.setRelease(revokedPos); // 将 limit 拉回当前位置，阻止新写入
                    LogBufferDescriptor.endOfStreamPosition(metaDataBuffer, revokedPos);
                    updateConnectedStatus(false);

                    conductor.transitionToLinger(this);

                    state = State.LINGER;

                    logRevoke(revokedPos, sessionId(), streamId(), channel());
                    publicationsRevoked.increment();
                }
                else
                {
                    // 正常运行：检查未绑定订阅者超时、更新连接状态、检测阻塞
                    checkUntetheredSubscriptions(timeNs, conductor);
                    updateConnectedStatus(0 != subscriberPositions.length);
                    final long producerPosition = producerPosition();
                    publisherPos.setRelease(producerPosition);
                    if (!isExclusive)
                    {
                        // 只有 ConcurrentPublication 才需要检测阻塞（ExclusivePublication 单线程不会出现该问题）
                        checkForBlockedPublisher(producerPosition, timeNs);
                    }
                    checkCoolDownStatus(timeNs, conductor);
                }
                break;
            }

            case DRAINING:
            {
                // 所有客户端引用已关闭（refCount=0），等待消费者追上 producerPosition
                final long producerPosition = producerPosition();
                publisherPos.setRelease(producerPosition);
                if (isDrained(producerPosition))
                {
                    // 所有订阅者都已读完，可以进入 LINGER 准备资源回收
                    conductor.transitionToLinger(this);
                    state = State.LINGER;
                }
                else if (LogBufferUnblocker.unblock(termBuffers, metaDataBuffer, consumerPosition, termBufferLength))
                {
                    // 有阻塞帧（某 ConcurrentPublication 线程崩溃），强制解除以让消费者继续前进
                    unblockedPublications.incrementRelease();
                }
                break;
            }

            case LINGER:
                // 等待所有 Image（订阅者侧视图）关闭后（refCount=0）才真正清理
                if (0 == refCount)
                {
                    conductor.cleanupIpcPublication(this);
                    reachedEndOfLife = true;
                    state = State.DONE;
                }
                break;

            case DONE:
                break;
        }
    }

    /**
     * {@inheritDoc}
     */
    public boolean hasReachedEndOfLife()
    {
        return reachedEndOfLife;
    }

    void revoke()
    {
        LogBufferDescriptor.isPublicationRevoked(metaDataBuffer, true);
    }

    void incRef()
    {
        ++refCount;
    }

    void decRef()
    {
        if (0 == --refCount)
        {
            final long producerPosition = producerPosition();
            publisherLimit.setRelease(producerPosition);
            LogBufferDescriptor.endOfStreamPosition(metaDataBuffer, producerPosition);

            if (!LogBufferDescriptor.isPublicationRevoked(metaDataBuffer))
            {
                state = State.DRAINING;
            }
        }
    }

    /**
     * 由 Driver Conductor 在其 doWork 中周期性调用，更新 publisherPos 和 publisherLimit。
     *
     * <p>IPC 流控核心逻辑：
     * <ol>
     *   <li>读取所有 subscriberPositions，取 min 作为最慢消费位置（木桶原则）</li>
     *   <li>新 limit = minSubscriberPosition + termWindowLength（确保发布者不超过最慢消费者一个窗口）</li>
     *   <li>tripLimit 机制：只有 newLimitPosition >= tripLimit 时才真正更新 publisherLimit Counter，
     *       减少 Counter 写操作（Counter 是共享内存，频繁写会导致缓存失效）</li>
     *   <li>无订阅者时，limit 锁定在 consumerPosition，停止发布者前进</li>
     * </ol>
     *
     * @return 1 表示执行了有效工作（触发了 limit 更新），0 表示无工作
     */
    int updatePublisherPositionAndLimit()
    {
        int workCount = 0;

        if (State.ACTIVE == state)
        {
            final long producerPosition = producerPosition();
            publisherPos.setRelease(producerPosition);

            if (subscriberPositions.length > 0)
            {
                long minSubscriberPosition = Long.MAX_VALUE;
                long maxSubscriberPosition = consumerPosition;

                for (final ReadablePosition subscriberPosition : subscriberPositions)
                {
                    final long position = subscriberPosition.getVolatile();
                    minSubscriberPosition = Math.min(minSubscriberPosition, position);
                    maxSubscriberPosition = Math.max(maxSubscriberPosition, position);
                }

                // 用最大消费位置推进 consumerPosition，供 cleanBufferTo 清理已读数据
                if (maxSubscriberPosition > consumerPosition)
                {
                    consumerPosition = maxSubscriberPosition;
                }

                // 新 limit = 最慢消费者位置 + 窗口大小
                final long newLimitPosition = minSubscriberPosition + termWindowLength;
                if (newLimitPosition >= tripLimit)
                {
                    // 清理已被所有订阅者消费的 term 数据（置零，防止消费者读到脏数据）
                    cleanBufferTo(minSubscriberPosition);
                    publisherLimit.setRelease(newLimitPosition);
                    // 步进 tripGain，下次至少消费 tripGain 字节才触发更新
                    tripLimit = newLimitPosition + tripGain;
                    workCount = 1;
                }
            }
            else if (publisherLimit.get() > consumerPosition)
            {
                // 无订阅者：将 limit 压低到 consumerPosition，阻止发布者继续前进
                tripLimit = consumerPosition;
                publisherLimit.setRelease(consumerPosition);
                cleanBufferTo(consumerPosition);
                workCount = 1;
            }
        }

        return workCount;
    }

    long joinPosition()
    {
        long position = consumerPosition;

        for (final ReadablePosition subscriberPosition : subscriberPositions)
        {
            position = Math.min(subscriberPosition.getVolatile(), position);
        }

        return position;
    }

    long producerPosition()
    {
        final long rawTail = rawTailVolatile(metaDataBuffer);
        final int termOffset = termOffset(rawTail, termBufferLength);

        return computePosition(termId(rawTail), termOffset, positionBitsToShift, initialTermId);
    }

    long consumerPosition()
    {
        return consumerPosition;
    }

    State state()
    {
        return state;
    }

    boolean isAcceptingSubscriptions()
    {
        return !inCoolDown && (State.ACTIVE == state || (State.DRAINING == state && !isDrained(producerPosition())));
    }

    long responseCorrelationId()
    {
        return responseCorrelationId;
    }

    private void checkUntetheredSubscriptions(final long nowNs, final DriverConductor conductor)
    {
        final long untetheredWindowLimit = (consumerPosition - termWindowLength) + (termWindowLength >> 2);

        for (int lastIndex = untetheredSubscriptions.size() - 1, i = lastIndex; i >= 0; i--)
        {
            final UntetheredSubscription untethered = untetheredSubscriptions.get(i);
            if (UntetheredSubscription.State.ACTIVE == untethered.state)
            {
                if (untethered.position.getVolatile() > untetheredWindowLimit)
                {
                    untethered.timeOfLastUpdateNs = nowNs;
                }
                else if ((untethered.timeOfLastUpdateNs + untetheredWindowLimitTimeoutNs) - nowNs <= 0)
                {
                    conductor.notifyUnavailableImageLink(registrationId, untethered.subscriptionLink);
                    untethered.state(UntetheredSubscription.State.LINGER, nowNs, streamId, sessionId);
                }
            }
            else if (UntetheredSubscription.State.LINGER == untethered.state)
            {
                if ((untethered.timeOfLastUpdateNs + untetheredLingerTimeoutNs) - nowNs <= 0)
                {
                    subscriberPositions = ArrayUtil.remove(subscriberPositions, untethered.position);
                    if (untethered.subscriptionLink.isRejoin())
                    {
                        untethered.state(UntetheredSubscription.State.RESTING, nowNs, streamId, sessionId);
                    }
                    else
                    {
                        ArrayListUtil.fastUnorderedRemove(untetheredSubscriptions, i, lastIndex--);
                        untethered.position.close();
                    }
                }
            }
            else if (UntetheredSubscription.State.RESTING == untethered.state)
            {
                if ((untethered.timeOfLastUpdateNs + untetheredRestingTimeoutNs) - nowNs <= 0)
                {
                    final long joinPosition = joinPosition();
                    subscriberPositions = ArrayUtil.add(subscriberPositions, untethered.position);
                    conductor.notifyAvailableImageLink(
                        registrationId,
                        sessionId,
                        untethered.subscriptionLink,
                        untethered.position.id(),
                        joinPosition,
                        rawLog.fileName(),
                        CommonContext.IPC_CHANNEL);
                    untethered.state(UntetheredSubscription.State.ACTIVE, nowNs, streamId, sessionId);
                }
            }
        }
    }

    private void updateConnectedStatus(final boolean newStatus)
    {
        if (LogBufferDescriptor.isConnected(metaDataBuffer) != newStatus)
        {
            LogBufferDescriptor.isConnected(metaDataBuffer, newStatus);
        }
    }

    private void checkCoolDownStatus(final long timeNs, final DriverConductor conductor)
    {
        if (inCoolDown && coolDownExpireTimeNs < timeNs)
        {
            inCoolDown = false;

            conductor.linkIpcSubscriptions(this);

            coolDownExpireTimeNs = 0;
        }
    }

    private boolean isDrained(final long producerPosition)
    {
        for (final ReadablePosition subscriberPosition : subscriberPositions)
        {
            if (subscriberPosition.getVolatile() < producerPosition)
            {
                return false;
            }
        }

        return true;
    }

    /**
     * 检测并解除阻塞的 ConcurrentPublication（多线程写入导致的死锁场景）。
     *
     * <p>死锁场景：线程 A 用 getAndAddLong 预留了区间 [100, 200)，但崩溃或长时间延迟未写入。
     * 线程 B 预留 [200, 300) 并写完，但消费者无法越过 [100, 200)（frameLength==0 表示未就绪）。
     * 整个流被卡住。
     *
     * <p>解除机制：
     * <ol>
     *   <li>检测：consumerPosition 长时间不变 且 producerPosition > consumerPosition</li>
     *   <li>超时（unblockTimeoutNs）后调用 LogBufferUnblocker.unblock：
     *       将卡住的帧强制填充为 PADDING 帧，消费者可以跳过</li>
     * </ol>
     */
    private void checkForBlockedPublisher(final long producerPosition, final long timeNs)
    {
        final long consumerPosition = this.consumerPosition;

        if (consumerPosition == lastConsumerPosition && isPossiblyBlocked(producerPosition, consumerPosition))
        {
            if ((timeOfLastConsumerPositionUpdateNs + unblockTimeoutNs) - timeNs < 0)
            {
                // 超时：强制将卡住的帧标记为 padding，解除消费者阻塞
                if (LogBufferUnblocker.unblock(termBuffers, metaDataBuffer, consumerPosition, termBufferLength))
                {
                    unblockedPublications.incrementRelease();
                }
            }
        }
        else
        {
            timeOfLastConsumerPositionUpdateNs = timeNs;
            lastConsumerPosition = consumerPosition;
        }
    }

    /**
     * 判断流是否可能被阻塞（有数据待消费但消费者未前进）。
     *
     * <p>两种阻塞场景：
     * <ol>
     *   <li>activeTermCount > consumerPosition 对应的 termCount：term 已轮转但消费者未跟上</li>
     *   <li>producerPosition > consumerPosition：同一 term 内有未消费数据</li>
     * </ol>
     */
    private boolean isPossiblyBlocked(final long producerPosition, final long consumerPosition)
    {
        final int producerTermCount = activeTermCount(metaDataBuffer);
        final int expectedTermCount = (int)(consumerPosition >> positionBitsToShift);

        if (producerTermCount != expectedTermCount)
        {
            return true;
        }

        return producerPosition > consumerPosition;
    }

    /**
     * 清零已被所有消费者读取的 term 数据区域（从 cleanPosition 到 position）。
     *
     * <p>安全性：只清理 minSubscriberPosition 之前的数据，保证消费者已读完。
     * 清零防止消费者在 term 被复用时读到旧数据。
     *
     * <p>实现细节：先清正文（setMemory），再 putLongRelease 清帧头前 8 字节（frameLength 所在位置），
     * 相当于原子地"撤销"帧发布标记，消费者不会重复读取。
     */
    private void cleanBufferTo(final long position)
    {
        final long cleanPosition = this.cleanPosition;
        if (position > cleanPosition)
        {
            final UnsafeBuffer dirtyTermBuffer = termBuffers[indexByPosition(cleanPosition, positionBitsToShift)];
            final int bytesForCleaning = (int)(position - cleanPosition);
            final int bufferCapacity = termBufferLength;
            final int termOffset = (int)cleanPosition & (bufferCapacity - 1);
            // 每次最多清理到当前 term 末尾（不跨 term，下次调用继续清理下一个 term）
            final int length = Math.min(bytesForCleaning, bufferCapacity - termOffset);

            // 先清帧体，再清帧头（frameLength 字段），顺序保证消费者不会看到半清状态
            dirtyTermBuffer.setMemory(termOffset + SIZE_OF_LONG, length - SIZE_OF_LONG, (byte)0);
            dirtyTermBuffer.putLongRelease(termOffset, 0); // 清 frameLength，标记帧不可读
            this.cleanPosition = cleanPosition + length;
        }
    }

    private static void logRevoke(
        final long revokedPos,
        final int sessionId,
        final int streamId,
        final String channel)
    {
    }
}
