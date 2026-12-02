package com.orangemoon.skypool;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 并发提交边界测试：
 * <ul>
 *   <li>精确等于 max+queue 容量的任务由多线程并发提交且全部阻塞时，
 *       不得出现任何误拒绝，且所有任务最终恰好执行一次（竞态救援兜底）；</li>
 *   <li>队列真正满 + 线程到 max 时，拒绝策略必须照常生效；</li>
 *   <li>高吞吐 churn 场景（CallerRunsPolicy 兜底）下任务计数不丢不重。</li>
 * </ul>
 */
class ConcurrencyBoundaryTest {

    @Test
    void concurrentBurstAtExactCapacityNeverRejectsOrLoses() throws Exception {
        int core = 2;
        int max = 5;
        int queueCapacity = 100;
        int total = max + queueCapacity; // 105 = 5 running + 100 queued

        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("conc-boundary")
                .corePoolSize(core)
                .maximumPoolSize(max)
                .queueCapacity(queueCapacity)
                .bindSkyWalkingMetrics(false)
                .build();

        List<RejectedExecutionException> rejections =
                Collections.synchronizedList(new ArrayList<>());
        CountDownLatch fiveRunning = new CountDownLatch(max);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger completed = new AtomicInteger();

        ExecutorService submitters = Executors.newFixedThreadPool(16);
        CountDownLatch submittersDone = new CountDownLatch(16);

        try {
            for (int d = 0; d < 16; d++) {
                final int shard = d;
                submitters.submit(() -> {
                    try {
                        for (int i = shard; i < total; i += 16) {
                            try {
                                pool.execute(new BlockableTask(fiveRunning, release, completed));
                            } catch (RejectedExecutionException e) {
                                rejections.add(e);
                            }
                        }
                    } finally {
                        submittersDone.countDown();
                    }
                });
            }

            assertTrue(submittersDone.await(30, TimeUnit.SECONDS), "all submitters should finish");
            assertTrue(rejections.isEmpty(),
                    "no spurious rejection while capacity exists, got: " + rejections.size()
                            + " first=" + (rejections.isEmpty() ? "" : rejections.get(0).getMessage()));

            assertTrue(fiveRunning.await(15, TimeUnit.SECONDS), "5 workers should be running");
            assertTrue(Await.until(10_000, () -> pool.getPoolSize() == max),
                    "pool should reach max, actual=" + pool.getPoolSize());
            assertTrue(Await.until(10_000, () -> pool.getQueue().size() == queueCapacity),
                    "queue should hold exactly 100 tasks, actual=" + pool.getQueue().size());

            System.out.println("[concurrency] exact-capacity burst accepted all 105 -> " + pool);

            release.countDown();
            assertTrue(Await.until(30_000, () -> completed.get() == total),
                    "all 105 tasks must run exactly once, completed=" + completed.get());

            pool.shutdown();
            assertTrue(pool.awaitTermination(20, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
            submitters.shutdownNow();
        }
        assertEquals(total, completed.get(), "no task lost or duplicated");
    }

    @Test
    void rejectsOnlyWhenQueueTrulyFull() throws Exception {
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("true-full-reject")
                .corePoolSize(1)
                .maximumPoolSize(2)
                .queueCapacity(2)
                .bindSkyWalkingMetrics(false)
                .build();

        CountDownLatch twoRunning = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger completed = new AtomicInteger();

        try {
            // 2 个运行位（core=1，第二个由急迫扩容创建）
            pool.execute(new BlockableTask(twoRunning, release, completed));
            pool.execute(new BlockableTask(twoRunning, release, completed));
            assertTrue(twoRunning.await(15, TimeUnit.SECONDS));
            assertTrue(Await.until(10_000, () -> pool.getPoolSize() == 2));

            // 2 个队列位
            pool.execute(new BlockableTask(twoRunning, release, completed));
            pool.execute(new BlockableTask(twoRunning, release, completed));
            assertTrue(Await.until(5_000, () -> pool.getQueue().size() == 2));

            // 容量 2 running + 2 queue 已满：第 5 个提交必须被拒绝
            assertThrows(RejectedExecutionException.class,
                    () -> pool.execute(new BlockableTask(twoRunning, release, completed)),
                    "expected RejectedExecutionException when pool and queue are both full");

            System.out.println("[concurrency] full pool+queue correctly rejected 5th task -> " + pool);

            release.countDown();
            assertTrue(Await.until(20_000, () -> completed.get() == 4));
            pool.shutdown();
            assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
        assertEquals(4, completed.get());
    }

    @Test
    void highChurnWithCallerRunsPolicyNeverLosesTasks() throws Exception {
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("high-churn")
                .corePoolSize(2)
                .maximumPoolSize(4)
                .queueCapacity(50)
                .keepAliveTime(100, TimeUnit.MILLISECONDS)
                .rejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy())
                .bindSkyWalkingMetrics(false)
                .build();

        int total = 3000;
        AtomicLong counter = new AtomicLong();
        ExecutorService drivers = Executors.newFixedThreadPool(8);
        CountDownLatch driversDone = new CountDownLatch(8);

        try {
            for (int d = 0; d < 8; d++) {
                drivers.submit(() -> {
                    try {
                        for (int i = 0; i < total / 8; i++) {
                            pool.execute(counter::incrementAndGet);
                        }
                    } finally {
                        driversDone.countDown();
                    }
                });
            }
            assertTrue(driversDone.await(60, TimeUnit.SECONDS), "drivers should finish submitting");
            pool.shutdown();
            assertTrue(pool.awaitTermination(60, TimeUnit.SECONDS), "all tasks should drain");
        } finally {
            pool.shutdownNow();
            drivers.shutdownNow();
        }
        assertEquals(total, counter.get(), "every submitted task must run exactly once");
    }
}
