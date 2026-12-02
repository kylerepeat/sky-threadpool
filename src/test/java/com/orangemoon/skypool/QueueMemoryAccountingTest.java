package com.orangemoon.skypool;

import com.orangemoon.skypool.memory.TaskMemoryEstimator;
import com.orangemoon.skypool.queue.MemoryAccountingQueue;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 队列内存观测测试：
 * <ol>
 *   <li>独立验证队列在 offer/poll/remove/drainTo/clear 各路径下记账严格对称；</li>
 *   <li>复现用户验收场景：5 个耗时任务占满 5 个线程后，塞入带 byte[] 负载的任务，
 *       队列估算字节数随负载上涨，任务消费完后回落归零；</li>
 *   <li>验证默认反射估算器能识别普通任务直接持有的 byte[] 字段。</li>
 * </ol>
 */
class QueueMemoryAccountingTest {

    @Test
    void queueAccountingIsSymmetricAcrossAllRemovalPaths() {
        // 不挂 executor -> 急迫判定不生效，退化为普通有界队列
        MemoryAccountingQueue queue = new MemoryAccountingQueue(10);

        assertTrue(queue.offer(new SizedRunnable(100)));
        assertEquals(100L, queue.getAccountedBytes());
        assertTrue(queue.offer(new SizedRunnable(250)));
        assertEquals(350L, queue.getAccountedBytes());

        // poll 扣减
        Runnable first = queue.poll();
        assertTrue(first instanceof SizedRunnable);
        assertEquals(100L, ((SizedRunnable) first).estimatedMemoryBytes());
        assertEquals(250L, queue.getAccountedBytes());

        // remove 扣减
        SizedRunnable removable = new SizedRunnable(77);
        assertTrue(queue.offer(removable));
        assertEquals(327L, queue.getAccountedBytes());
        assertTrue(queue.remove(removable));
        assertEquals(250L, queue.getAccountedBytes());

        // drainTo 扣减
        queue.offer(new SizedRunnable(10));
        queue.offer(new SizedRunnable(20));
        queue.offer(new SizedRunnable(30));
        assertEquals(310L, queue.getAccountedBytes());
        List<Runnable> drained = new ArrayList<>();
        int n = queue.drainTo(drained);
        assertEquals(4, n); // 剩余的 250 任务 + 10/20/30
        assertEquals(4, drained.size());
        assertEquals(0L, queue.getAccountedBytes());
        assertTrue(queue.isEmpty());

        // clear 扣减
        queue.offer(new SizedRunnable(500));
        queue.offer(new SizedRunnable(500));
        assertEquals(1000L, queue.getAccountedBytes());
        queue.clear();
        assertEquals(0L, queue.getAccountedBytes());
        assertTrue(queue.isEmpty());
    }

    @Test
    void reflectiveEstimatorCountsByteArrayFields() {
        BytePayloadTask task = new BytePayloadTask(new byte[4096], new CountDownLatch(0));
        assertEquals(4096L, TaskMemoryEstimator.DEFAULT.estimate(task));

        BytePayloadTask twoK = new BytePayloadTask(new byte[2048], null);
        assertEquals(2048L, TaskMemoryEstimator.DEFAULT.estimate(twoK));

        assertEquals(0L, TaskMemoryEstimator.DEFAULT.estimate(new SizedRunnable(0)));
        assertEquals(1234L, TaskMemoryEstimator.DEFAULT.estimate(new SizedRunnable(1234)));
    }

    @Test
    void queueMemoryBytesRisesWithPayloadAndReturnsToZeroAfterDrain() throws Exception {
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("accept-memory")
                .corePoolSize(2)
                .maximumPoolSize(5)
                .queueCapacity(100)
                .bindSkyWalkingMetrics(false)
                .build();

        CountDownLatch fiveRunning = new CountDownLatch(5);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger slowCompleted = new AtomicInteger();
        CountDownLatch payloadDone = new CountDownLatch(3);

        try {
            // 1) 先丢 5 个耗时任务，占满 core=2 -> 扩到 max=5
            for (int i = 0; i < 5; i++) {
                pool.execute(new BlockableTask(fiveRunning, release, slowCompleted));
            }
            assertTrue(fiveRunning.await(15, TimeUnit.SECONDS));
            assertTrue(Await.until(10_000, () -> pool.getPoolSize() == 5));

            // 2) 再塞 3 个带 byte[] 负载的任务（此时 5 线程全忙，任务进队列）
            byte[][] payloads = {new byte[4096], new byte[2048], new byte[1024]};
            final long payloadBytes = 4096L + 2048L + 1024L;
            for (byte[] payload : payloads) {
                pool.execute(new BytePayloadTask(payload, payloadDone));
            }

            assertTrue(Await.until(10_000, () -> pool.getQueueMemoryBytes() == payloadBytes),
                    "queue memory should accumulate byte[] payloads, expected=" + payloadBytes
                            + " actual=" + pool.getQueueMemoryBytes());
            assertEquals(3, pool.getQueue().size());

            // 3) 再塞一个显式自报 1234 字节的任务
            pool.execute(new SizedRunnable(1234));
            long expectedTotal = payloadBytes + 1234;
            assertTrue(Await.until(10_000, () -> pool.getQueueMemoryBytes() == expectedTotal),
                    "queue memory should include MemorySizeAware task, expected=" + expectedTotal
                            + " actual=" + pool.getQueueMemoryBytes());

            System.out.println("[accept] queued tasks memory bytes = " + pool.getQueueMemoryBytes()
                    + " (payload " + payloadBytes + " + reported 1234)");
            System.out.println("[accept] pool snapshot before drain -> " + pool);

            // 4) 放行耗时任务，队列被消费，字节数必须回落归零
            release.countDown();
            assertTrue(payloadDone.await(15, TimeUnit.SECONDS), "payload tasks should run");
            assertTrue(Await.until(20_000, () -> slowCompleted.get() == 5));
            assertTrue(Await.until(15_000, () -> pool.getQueueMemoryBytes() == 0L),
                    "queue memory must return to 0 after all tasks consumed, actual="
                            + pool.getQueueMemoryBytes());
            assertEquals(0, pool.getQueue().size());

            System.out.println("[accept] queue memory after drain = " + pool.getQueueMemoryBytes());

            pool.shutdown();
            assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    /**
     * 走 {@code submit(Runnable)} 路径提交 byte[] 任务（经我们重写的 submit 重载，
     * 估算直接作用于原始任务），同样应正确记账并归零。
     * 先用 2 个阻塞任务占满 core=1/max=2 的全部线程，保证 payload 任务确实排队。
     */
    @Test
    void memoryAccountingWorksThroughSubmitRunnable() throws Exception {
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("memory-submit-runnable")
                .corePoolSize(1)
                .maximumPoolSize(2)
                .queueCapacity(10)
                .bindSkyWalkingMetrics(false)
                .build();

        CountDownLatch twoRunning = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger blockerDone = new AtomicInteger();

        try {
            pool.execute(new BlockableTask(twoRunning, release, blockerDone));
            pool.execute(new BlockableTask(twoRunning, release, blockerDone));
            assertTrue(twoRunning.await(15, TimeUnit.SECONDS));
            assertTrue(Await.until(10_000, () -> pool.getPoolSize() == 2));

            CountDownLatch done = new CountDownLatch(2);
            pool.submit(new BytePayloadTask(new byte[8192], done));
            pool.submit(new BytePayloadTask(new byte[1024], done));

            assertTrue(Await.until(10_000, () -> pool.getQueueMemoryBytes() == 9216L),
                    "submit(Runnable) payload accounting expected 9216, actual="
                            + pool.getQueueMemoryBytes());
            assertEquals(2, pool.getQueue().size());

            release.countDown();
            assertTrue(done.await(15, TimeUnit.SECONDS));
            assertTrue(Await.until(15_000, () -> blockerDone.get() == 2));
            assertTrue(Await.until(15_000, () -> pool.getQueueMemoryBytes() == 0L));

            pool.shutdown();
            assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }
}
