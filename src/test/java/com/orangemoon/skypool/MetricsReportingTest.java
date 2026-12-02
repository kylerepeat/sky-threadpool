package com.orangemoon.skypool;

import com.orangemoon.skypool.metrics.JdkLoggingMetricsSink;
import com.orangemoon.skypool.metrics.MetricsReporter;
import com.orangemoon.skypool.metrics.MetricsSink;
import com.orangemoon.skypool.metrics.PoolMetrics;
import com.orangemoon.skypool.metrics.SkyWalkingMetricsBinder;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 指标上报测试：
 * <ul>
 *   <li>{@link PoolMetrics} 快照、{@link RecordingMetricsSink} 回调与
 *       SkyWalking {@link org.apache.skywalking.apm.toolkit.meter.Gauge}
 *       三者读到的活跃数/线程数/队列长度/队列内存字节数完全一致且随负载变化、归零；</li>
 *   <li>{@link MetricsReporter} 周期上报确实多次回调 Sink；</li>
 *   <li>JDK 日志 Sink 可正常输出不抛异常。</li>
 * </ul>
 */
class MetricsReportingTest {

    @Test
    void snapshotSinkAndSkyWalkingGaugesReportSameLiveValues() throws Exception {
        RecordingMetricsSink sink = new RecordingMetricsSink();
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("metrics-demo")
                .corePoolSize(2)
                .maximumPoolSize(5)
                .queueCapacity(100)
                .addMetricsSink(sink)
                .bindSkyWalkingMetrics(false) // 手动用固定前缀绑定，便于按名断言
                .build();

        SkyWalkingMetricsBinder binder = SkyWalkingMetricsBinder.bind(pool, "test_metrics_demo");

        CountDownLatch fiveRunning = new CountDownLatch(5);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger slowCompleted = new AtomicInteger();
        CountDownLatch payloadDone = new CountDownLatch(2);

        try {
            for (int i = 0; i < 5; i++) {
                pool.execute(new BlockableTask(fiveRunning, release, slowCompleted));
            }
            assertTrue(fiveRunning.await(15, TimeUnit.SECONDS));
            assertTrue(Await.until(10_000, () -> pool.getPoolSize() == 5));

            pool.execute(new BytePayloadTask(new byte[4096], payloadDone));
            pool.execute(new BytePayloadTask(new byte[2048], payloadDone));
            assertTrue(Await.until(10_000, () -> pool.getQueueMemoryBytes() == 6144L));

            PoolMetrics metrics = pool.publishMetrics();
            PoolMetrics viaSink = sink.last();
            assertNotNull(viaSink);

            assertEquals("metrics-demo", metrics.getPoolName());
            assertEquals(5, metrics.getActiveCount());
            assertEquals(5, metrics.getPoolSize());
            assertEquals(2, metrics.getCorePoolSize());
            assertEquals(5, metrics.getMaximumPoolSize());
            assertEquals(2, metrics.getQueueSize());
            assertEquals(98, metrics.getQueueRemainingCapacity());
            assertEquals(6144L, metrics.getQueueMemoryBytes());

            // Sink 收到的快照与直接采集一致
            assertEquals(metrics.getActiveCount(), viaSink.getActiveCount());
            assertEquals(metrics.getQueueMemoryBytes(), viaSink.getQueueMemoryBytes());

            // SkyWalking Gauge 拉取值一致（挂载 Agent 后即由 Agent 周期上报 OAP）
            assertEquals(4, binder.gauges().size());
            assertEquals(5.0, binder.value("test_metrics_demo_active_count"), 0.0);
            assertEquals(5.0, binder.value("test_metrics_demo_pool_size"), 0.0);
            assertEquals(2.0, binder.value("test_metrics_demo_queue_size"), 0.0);
            assertEquals(6144.0, binder.value("test_metrics_demo_queue_memory_bytes"), 0.0);

            System.out.println("[metrics] " + metrics);
            // 用绑定器自己记录的指标名遍历；toolkit 桩 Gauge#getName() 在无 Agent 时不可靠
            for (String metricName : binder.metricNames()) {
                System.out.println("[metrics][skywalking-gauge] " + metricName + " = "
                        + binder.value(metricName));
            }

            // 消费完后全部回落
            release.countDown();
            assertTrue(payloadDone.await(15, TimeUnit.SECONDS));
            assertTrue(Await.until(20_000, () -> slowCompleted.get() == 5));
            assertTrue(Await.until(15_000, () -> pool.getQueueMemoryBytes() == 0L));
            assertTrue(Await.until(10_000, () -> pool.getCompletedTaskCount() >= 7));

            PoolMetrics after = pool.publishMetrics();
            assertEquals(0, after.getQueueSize());
            assertEquals(0L, after.getQueueMemoryBytes());
            assertEquals(0.0, binder.value("test_metrics_demo_queue_memory_bytes"), 0.0);
            assertEquals(0.0, binder.value("test_metrics_demo_queue_size"), 0.0);

            pool.shutdown();
            assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void periodicReporterPublishesSnapshotsToSink() throws Exception {
        RecordingMetricsSink sink = new RecordingMetricsSink();
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("periodic-metrics")
                .corePoolSize(1)
                .maximumPoolSize(2)
                .queueCapacity(10)
                .bindSkyWalkingMetrics(false)
                .build();

        try (MetricsReporter reporter = MetricsReporter.start(pool, Duration.ofMillis(50), sink)) {
            pool.execute(() -> { });
            assertTrue(Await.until(3_000, () -> sink.reports.size() >= 3),
                    "periodic reporter should publish multiple snapshots, got " + sink.reports.size());
            assertEquals(sink.reports.size(), sink.all().size());
        }

        pool.shutdown();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    void jdkLoggingSinkReportsWithoutThrowing() {
        ObservableThreadPoolExecutor pool = SkyPool.builder()
                .name("logging-sink")
                .corePoolSize(1)
                .maximumPoolSize(1)
                .queueCapacity(4)
                .bindSkyWalkingMetrics(false)
                .build();
        try {
            MetricsSink loggingSink = new JdkLoggingMetricsSink("test.com.orangemoon.skypool.metrics");
            loggingSink.report(pool.snapshotMetrics());
            pool.publishMetrics(); // 无 Sink 也不报错
        } finally {
            pool.shutdownNow();
        }
    }
}
