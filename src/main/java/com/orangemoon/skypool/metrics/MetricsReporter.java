package com.orangemoon.skypool.metrics;

import com.orangemoon.skypool.ObservableThreadPoolExecutor;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * 周期性把线程池 {@link PoolMetrics} 快照推送给已注册的 {@link MetricsSink}。
 *
 * <p>内部使用一个守护线程的单线程调度器，不占用业务线程池。典型用法：</p>
 * <pre>{@code
 * pool.addMetricsSink(new JdkLoggingMetricsSink());
 * try (MetricsReporter reporter = MetricsReporter.start(pool, Duration.ofSeconds(10))) {
 *     // ... 业务运行 ...
 * }
 * }</pre>
 *
 * <p>注意：SkyWalking Gauge 是拉模式绑定（见 {@link SkyWalkingMetricsBinder}），
 * 不需要通过本上报器推送；本上报器用于日志/自研监控等 Push 型 Sink。</p>
 */
public final class MetricsReporter implements AutoCloseable {

    private static final Logger log = Logger.getLogger(MetricsReporter.class.getName());

    private final ScheduledExecutorService scheduler;
    private final ScheduledFuture<?> scheduledTask;

    private MetricsReporter(ObservableThreadPoolExecutor pool, Duration interval) {
        long periodMillis = interval.toMillis();
        if (periodMillis <= 0) {
            throw new IllegalArgumentException("interval must be positive");
        }
        String threadName = pool.getPoolName() + "-metrics-reporter";
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, threadName);
            t.setDaemon(true);
            return t;
        });
        this.scheduledTask = scheduler.scheduleAtFixedRate(
                () -> {
                    try {
                        pool.publishMetrics();
                    } catch (Throwable t) {
                        log.log(Level.WARNING, "periodic metrics publish failed for pool " + pool.getPoolName(), t);
                    }
                },
                periodMillis, periodMillis, TimeUnit.MILLISECONDS);
    }

    /**
     * 启动周期上报。
     *
     * @param pool    目标线程池
     * @param interval 上报间隔
     * @param sinks   额外注册的 Sink（会注册到线程池，随 {@code publishMetrics()} 回调）
     */
    public static MetricsReporter start(ObservableThreadPoolExecutor pool, Duration interval, MetricsSink... sinks) {
        if (pool == null) {
            throw new IllegalArgumentException("pool must not be null");
        }
        if (sinks != null) {
            for (MetricsSink sink : sinks) {
                pool.addMetricsSink(sink);
            }
        }
        return new MetricsReporter(pool, interval);
    }

    @Override
    public void close() {
        scheduledTask.cancel(false);
        scheduler.shutdownNow();
    }
}
