package com.orangemoon.skypool;

import com.orangemoon.skypool.context.SkyWalkingTaskContextPropagator;
import org.apache.skywalking.apm.toolkit.trace.CallableWrapper;
import org.apache.skywalking.apm.toolkit.trace.RunnableWrapper;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SkyWalking 集成验证：
 * <ul>
 *   <li>默认传播器产出的就是官方 {@link RunnableWrapper}/{@link CallableWrapper}，
 *       且包装后任务照常执行、Callable 返回值正常；</li>
 *   <li>线程池在提交点自动完成包装——队列中的 PoolTask 其委托正是 SkyWalking Wrapper，
 *       业务代码无需手动包；</li>
 *   <li>SkyWalking Meter Gauge 能注册并实时读取线程池指标（见
 *       {@link MetricsReportingTest} 的数值断言）。</li>
 * </ul>
 *
 * <p>说明：9.4.0 的 toolkit Wrapper 在未挂载 SkyWalking Agent 时是薄委托
 * （TraceContext 桩返回空串），真实 trace 续接由 Agent 字节码增强完成；
 * 本测试验证的是我们模块的自动接入与包装逻辑，跨线程上下文交接链路本身由
 * {@link ContextPropagationTest} 用等价契约的录制传播器在真实池线程上验证。</p>
 */
class SkyWalkingIntegrationTest {

    @Test
    void defaultPropagatorUsesOfficialSkyWalkingWrappers() throws Exception {
        SkyWalkingTaskContextPropagator propagator = SkyWalkingTaskContextPropagator.INSTANCE;

        AtomicBoolean runnableRan = new AtomicBoolean(false);
        Runnable wrappedRunnable = propagator.wrapRunnable(() -> runnableRan.set(true));
        assertInstanceOf(RunnableWrapper.class, wrappedRunnable);
        wrappedRunnable.run();
        assertTrue(runnableRan.get(), "wrapped Runnable must still execute the delegate");

        AtomicBoolean callableRan = new AtomicBoolean(false);
        java.util.concurrent.Callable<String> wrappedCallable =
                propagator.wrapCallable(() -> {
                    callableRan.set(true);
                    return "skywalking-ok";
                });
        assertInstanceOf(CallableWrapper.class, wrappedCallable);
        assertEquals("skywalking-ok", wrappedCallable.call());
        assertTrue(callableRan.get());
    }

    @Test
    void poolAutomaticallyWrapsQueuedTaskWithSkyWalkingRunnableWrapper() throws Exception {
        // core=1 max=2 q=5：前两个阻塞任务分别占核心线程与急迫扩容线程，
        // 第三个任务进入队列，便于检查队列元素的包装委托。
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("sw-auto-wrap")
                .corePoolSize(1)
                .maximumPoolSize(2)
                .queueCapacity(5)
                .bindSkyWalkingMetrics(false)
                // 不显式设置 propagator -> 默认 SkyWalkingTaskContextPropagator
                .build();

        CountDownLatch twoRunning = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger completed = new AtomicInteger();

        try {
            pool.execute(new BlockableTask(twoRunning, release, completed));
            pool.execute(new BlockableTask(twoRunning, release, completed));
            assertTrue(twoRunning.await(15, TimeUnit.SECONDS));
            assertTrue(Await.until(10_000, () -> pool.getPoolSize() == 2));

            CountDownLatch queuedRan = new CountDownLatch(1);
            pool.execute(queuedRan::countDown);

            assertTrue(Await.until(5_000, () -> pool.getQueue().size() == 1),
                    "third task should be queued");

            Runnable queuedElement = pool.getQueue().iterator().next();
            assertInstanceOf(PoolTask.class, queuedElement);
            Runnable delegate = ((PoolTask) queuedElement).delegate();
            assertInstanceOf(RunnableWrapper.class, delegate,
                    "pool must auto-wrap tasks with SkyWalking RunnableWrapper, actual delegate="
                            + delegate.getClass().getName());

            release.countDown();
            assertTrue(Await.until(20_000, () -> completed.get() == 2));
            assertTrue(queuedRan.await(10, TimeUnit.SECONDS));

            pool.shutdown();
            assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void noopPropagatorIsAvailableForDisablingContextWrapping() {
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("noop-prop")
                .corePoolSize(1)
                .maximumPoolSize(1)
                .queueCapacity(1)
                .contextPropagator(com.orangemoon.skypool.context.NoopTaskContextPropagator.INSTANCE)
                .bindSkyWalkingMetrics(false)
                .build();
        try {
            Runnable raw = () -> { };
            Runnable wrapped = pool.getContextPropagator().wrapRunnable(raw);
            assertEquals(raw, wrapped, "noop propagator must return the exact same instance");
        } finally {
            pool.shutdownNow();
        }
    }
}
