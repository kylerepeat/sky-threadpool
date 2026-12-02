package com.orangemoon.skypool;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证扩容策略改造的核心验收场景：
 * core=2、max=5、queue=100，一次提交 5 个耗时任务，
 * 线程数必须直接涨到 5（而不是停在 2、把 3 个任务晾在队列里）。
 */
class ExpansionPolicyTest {

    @Test
    void fiveSlowTasksGrowPoolStraightToMaximum() throws Exception {
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("accept-expansion")
                .corePoolSize(2)
                .maximumPoolSize(5)
                .queueCapacity(100)
                .bindSkyWalkingMetrics(false)
                .build();

        CountDownLatch allFiveStarted = new CountDownLatch(5);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger completed = new AtomicInteger();

        try {
            for (int i = 0; i < 5; i++) {
                pool.execute(new BlockableTask(allFiveStarted, release, completed));
            }

            // 5 个任务都真正进入工作线程 run 方法（阻塞在 release 上）
            assertTrue(allFiveStarted.await(15, TimeUnit.SECONDS),
                    "all 5 tasks should start running on worker threads");

            // 线程数直接爬到 max=5
            assertTrue(Await.until(10_000, () -> pool.getPoolSize() == 5),
                    "pool size should grow to maximum 5, actual=" + pool.getPoolSize());
            assertEquals(5, pool.getActiveCount(), "all 5 threads should be active");
            assertEquals(0, pool.getQueue().size(),
                    "eager expansion should run all 5 tasks directly, queue should be empty");

            System.out.println("[accept] after submitting 5 slow tasks -> " + pool);
            System.out.println("[accept] poolSize=" + pool.getPoolSize()
                    + " active=" + pool.getActiveCount()
                    + " queueSize=" + pool.getQueue().size());

            // 放行，全部执行完成
            release.countDown();
            assertTrue(Await.until(20_000, () -> completed.get() == 5),
                    "all 5 tasks should complete after release, completed=" + completed.get());

            pool.shutdown();
            assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS), "pool should terminate");
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * 验证顺序确实是“先扩到 max，再进队列”：core=2、max=3、queue=10，
     * 提交 4 个阻塞任务 → 3 个线程运行、1 个在队列。
     */
    @Test
    void expandsToMaximumBeforeQueueing() throws Exception {
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("expand-before-queue")
                .corePoolSize(2)
                .maximumPoolSize(3)
                .queueCapacity(10)
                .bindSkyWalkingMetrics(false)
                .build();

        CountDownLatch threeRunning = new CountDownLatch(3);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger completed = new AtomicInteger();

        try {
            for (int i = 0; i < 4; i++) {
                pool.execute(new BlockableTask(threeRunning, release, completed));
            }

            assertTrue(threeRunning.await(15, TimeUnit.SECONDS), "3 tasks should be running");
            assertTrue(Await.until(10_000, () -> pool.getPoolSize() == 3),
                    "pool should grow to max=3, actual=" + pool.getPoolSize());
            assertEquals(3, pool.getActiveCount());
            assertEquals(1, pool.getQueue().size(), "the 4th task should be queued only after max reached");

            System.out.println("[policy] 4 blocked tasks with core=2/max=3 -> " + pool);

            release.countDown();
            assertTrue(Await.until(20_000, () -> completed.get() == 4));
            pool.shutdown();
            assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }
}
