package com.orangemoon.skypool;

import com.orangemoon.skypool.memory.MemorySizeAware;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 测试用“耗时任务”：run 开始时计数 {@code started} 闩，然后阻塞在共享的
 * {@code release} 闩上，释放后把共享完成计数器 +1。
 *
 * <p>通过让多个任务同时阻塞，可以确定性地制造“所有工作线程全忙”的场景，
 * 从而验证线程池的扩容决策。</p>
 */
class BlockableTask implements Runnable, MemorySizeAware {

    private final CountDownLatch started;
    private final CountDownLatch release;
    private final AtomicInteger completed;
    private final long reportedBytes;

    BlockableTask(CountDownLatch started, CountDownLatch release, AtomicInteger completed) {
        this(started, release, completed, 0L);
    }

    BlockableTask(CountDownLatch started, CountDownLatch release, AtomicInteger completed, long reportedBytes) {
        this.started = started;
        this.release = release;
        this.completed = completed;
        this.reportedBytes = reportedBytes;
    }

    @Override
    public void run() {
        started.countDown();
        try {
            if (!release.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("release latch timeout");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("BlockableTask interrupted", e);
        }
        completed.incrementAndGet();
    }

    @Override
    public long estimatedMemoryBytes() {
        return reportedBytes;
    }
}
