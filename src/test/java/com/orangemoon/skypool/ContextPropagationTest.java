package com.orangemoon.skypool;

import org.junit.jupiter.api.Test;

import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证线程池的上下文透传交接链路（传播器 SPI 层面）：
 * 提交线程捕获快照 → 工作线程执行前恢复 → 执行后清理，且捕获发生在提交线程、
 * 任务确实跑在池工作线程上、线程复用时无上下文泄漏。
 *
 * <p>默认的 {@code SkyWalkingTaskContextPropagator} 使用官方 SkyWalking Wrapper，
 * 其包装类型与委托行为在 {@link SkyWalkingIntegrationTest} 中单独验证；
 * 挂载 SkyWalking Agent 后由 Agent 增强完成真实 trace 续接。</p>
 */
class ContextPropagationTest {

    @Test
    void runnableContextCapturedOnSubmitThreadAndRestoredOnWorker() throws Exception {
        RecordingPropagator propagator = new RecordingPropagator();
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("ctx-runnable")
                .corePoolSize(2)
                .maximumPoolSize(3)
                .queueCapacity(10)
                .contextPropagator(propagator)
                .bindSkyWalkingMetrics(false)
                .build();

        try {
            CountDownLatchHolder done = new CountDownLatchHolder();
            AtomicReference<String> seenContext = new AtomicReference<>();
            AtomicReference<String> workerThreadName = new AtomicReference<>();

            propagator.submitContext.set("trace-runnable-001");
            pool.execute(() -> {
                seenContext.set(propagator.workerContext.get());
                workerThreadName.set(Thread.currentThread().getName());
                done.latch.countDown();
            });

            assertTrue(done.latch.await(10, TimeUnit.SECONDS), "runnable should run");
            assertEquals("trace-runnable-001", seenContext.get());
            assertTrue(workerThreadName.get().startsWith("ctx-runnable-worker-"),
                    "task should run on pool worker, actual thread=" + workerThreadName.get());
            assertEquals(Thread.currentThread(), propagator.captureThreads.get(0),
                    "context snapshot must be captured on the submitting thread");
            assertEquals(1, propagator.runnableWraps.get());

            // 模拟下一次提交没有任何上游上下文：先清掉提交线程上的 token，
            // 再提交一个任务，验证工作线程不会残留上一个任务的上下文。
            propagator.submitContext.remove();
            CountDownLatchHolder done2 = new CountDownLatchHolder();
            AtomicReference<String> leaked = new AtomicReference<>("initial");
            pool.execute(() -> {
                leaked.set(propagator.workerContext.get());
                done2.latch.countDown();
            });
            assertTrue(done2.latch.await(10, TimeUnit.SECONDS));
            assertNull(leaked.get(), "worker ThreadLocal context must be cleared after task");

            pool.shutdown();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void submitRunnablePropagatesContext() throws Exception {
        RecordingPropagator propagator = new RecordingPropagator();
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("ctx-submit-runnable")
                .corePoolSize(1)
                .maximumPoolSize(2)
                .queueCapacity(5)
                .contextPropagator(propagator)
                .bindSkyWalkingMetrics(false)
                .build();

        try {
            propagator.submitContext.set("trace-submit-runnable-003");
            Future<?> future = pool.submit(() -> {
                assertEquals("trace-submit-runnable-003", propagator.workerContext.get());
            });
            future.get(10, TimeUnit.SECONDS);
            assertEquals(1, propagator.runnableWraps.get());

            propagator.submitContext.remove();
            pool.shutdown();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void callableContextPropagatesAndResultReturns() throws Exception {
        RecordingPropagator propagator = new RecordingPropagator();
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("ctx-callable")
                .corePoolSize(2)
                .maximumPoolSize(4)
                .queueCapacity(10)
                .contextPropagator(propagator)
                .bindSkyWalkingMetrics(false)
                .build();

        try {
            propagator.submitContext.set("trace-callable-002");
            Callable<String> callable = () ->
                    "result:" + propagator.workerContext.get() + ":" + Thread.currentThread().getName();

            Future<String> future = pool.submit(callable);
            String result = future.get(10, TimeUnit.SECONDS);

            assertTrue(result.startsWith("result:trace-callable-002:ctx-callable-worker-"),
                    "callable should execute on worker with propagated context, result=" + result);
            assertEquals(1, propagator.callableWraps.get());
            assertEquals(Thread.currentThread(), propagator.captureThreads.get(0));

            propagator.submitContext.remove();
            pool.shutdown();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    /** 小辅助：让测试代码里的 lambda 可以直接访问闩（避免 final 语义啰嗦）。 */
    private static class CountDownLatchHolder {
        final java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(1);
    }
}
