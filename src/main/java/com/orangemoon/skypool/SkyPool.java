package com.orangemoon.skypool;

import com.orangemoon.skypool.context.SkyWalkingTaskContextPropagator;
import com.orangemoon.skypool.context.TaskContextPropagator;
import com.orangemoon.skypool.memory.TaskMemoryEstimator;
import com.orangemoon.skypool.metrics.MetricsSink;
import com.orangemoon.skypool.metrics.SkyWalkingMetricsBinder;
import com.orangemoon.skypool.queue.MemoryAccountingQueue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * {@link ObservableThreadPoolExecutor} 的便捷工厂与 Builder。
 *
 * <p>最简单的用法（默认配置即 core=2、max=5、queue=100，与典型验证场景一致）：</p>
 * <pre>{@code
 * ObservableThreadPoolExecutor pool = SkyPool.create(2, 5, 100);
 * pool.execute(() -> { ... });
 * pool.submit(callable);
 * }</pre>
 *
 * <p>需要定制线程工厂、拒绝策略、传播器、估算器或指标 Sink 时使用 {@link #builder()}。
 * Builder 默认会用 {@link SkyWalkingMetricsBinder} 把四个核心指标注册为
 * SkyWalking Gauge（可用 {@code bindSkyWalkingMetrics(false)} 关闭）。</p>
 */
public final class SkyPool {

    private SkyPool() {
    }

    /**
     * 使用默认 keepAlive(60s)、AbortPolicy（带竞态救援）、SkyWalking 传播器、
     * 默认反射内存估算器创建线程池，并自动绑定 SkyWalking 指标。
     */
    public static ObservableThreadPoolExecutor create(int corePoolSize, int maximumPoolSize, int queueCapacity) {
        return builder()
                .corePoolSize(corePoolSize)
                .maximumPoolSize(maximumPoolSize)
                .queueCapacity(queueCapacity)
                .build();
    }

    /**
     * 带池名称的便捷创建（名称用于线程名前缀、日志与 SkyWalking 指标 tag/前缀）。
     */
    public static ObservableThreadPoolExecutor create(String name, int corePoolSize, int maximumPoolSize, int queueCapacity) {
        return builder()
                .name(name)
                .corePoolSize(corePoolSize)
                .maximumPoolSize(maximumPoolSize)
                .queueCapacity(queueCapacity)
                .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * 线程池构建器。参数默认值：name 自动唯一、core=2、max=5、queueCapacity=100、
     * keepAlive=60s、AbortPolicy、SkyWalking 传播器、默认反射估算器、
     * {@link NamedThreadFactory}、自动绑定 SkyWalking 指标。
     */
    public static final class Builder {

        private String name = "sky-threadpool-" + Integer.toHexString(System.identityHashCode(this));
        private int corePoolSize = 2;
        private int maximumPoolSize = 5;
        private int queueCapacity = 100;
        private long keepAliveTime = 60L;
        private TimeUnit timeUnit = TimeUnit.SECONDS;
        private MemoryAccountingQueue queue;
        private RejectedExecutionHandler handler = new ThreadPoolExecutor.AbortPolicy();
        private TaskContextPropagator propagator = SkyWalkingTaskContextPropagator.INSTANCE;
        private TaskMemoryEstimator estimator = TaskMemoryEstimator.DEFAULT;
        private ThreadFactory threadFactory;
        private boolean bindSkyWalkingMetrics = true;
        private String skyWalkingMetricPrefix = SkyWalkingMetricsBinder.DEFAULT_PREFIX;
        private final List<MetricsSink> metricsSinks = new ArrayList<>();

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder corePoolSize(int corePoolSize) {
            this.corePoolSize = corePoolSize;
            return this;
        }

        public Builder maximumPoolSize(int maximumPoolSize) {
            this.maximumPoolSize = maximumPoolSize;
            return this;
        }

        public Builder queueCapacity(int queueCapacity) {
            this.queueCapacity = queueCapacity;
            return this;
        }

        public Builder keepAliveTime(long keepAliveTime, TimeUnit unit) {
            this.keepAliveTime = keepAliveTime;
            this.timeUnit = unit;
            return this;
        }

        /** 直接指定队列（必须是 {@link MemoryAccountingQueue}）；设置后忽略 queueCapacity。 */
        public Builder queue(MemoryAccountingQueue queue) {
            this.queue = queue;
            return this;
        }

        public Builder rejectedExecutionHandler(RejectedExecutionHandler handler) {
            this.handler = handler;
            return this;
        }

        public Builder contextPropagator(TaskContextPropagator propagator) {
            this.propagator = propagator;
            return this;
        }

        public Builder memoryEstimator(TaskMemoryEstimator estimator) {
            this.estimator = estimator;
            return this;
        }

        public Builder threadFactory(ThreadFactory threadFactory) {
            this.threadFactory = threadFactory;
            return this;
        }

        /** 是否自动注册 SkyWalking Gauge 指标，默认 true。 */
        public Builder bindSkyWalkingMetrics(boolean bind) {
            this.bindSkyWalkingMetrics = bind;
            return this;
        }

        /** 自定义 SkyWalking 指标名前缀（默认 {@code sky_threadpool}）。 */
        public Builder skyWalkingMetricPrefix(String prefix) {
            this.skyWalkingMetricPrefix = prefix;
            return this;
        }

        /** 追加一个指标 Sink（构建后可随时再 {@code addMetricsSink}）。 */
        public Builder addMetricsSink(MetricsSink sink) {
            this.metricsSinks.add(sink);
            return this;
        }

        public ObservableThreadPoolExecutor build() {
            if (corePoolSize < 0) {
                throw new IllegalArgumentException("corePoolSize must be >= 0");
            }
            if (maximumPoolSize <= 0 || maximumPoolSize < corePoolSize) {
                throw new IllegalArgumentException("maximumPoolSize must be > 0 and >= corePoolSize");
            }
            if (queueCapacity <= 0) {
                throw new IllegalArgumentException("queueCapacity must be > 0");
            }

            MemoryAccountingQueue actualQueue = queue != null
                    ? queue
                    : new MemoryAccountingQueue(queueCapacity, estimator);
            if (queue != null && queue.getAccountedBytes() < 0) {
                // 防御：队列不应处于异常状态
                throw new IllegalStateException("queue accounting is negative");
            }

            ThreadFactory actualThreadFactory = threadFactory != null
                    ? threadFactory
                    : new NamedThreadFactory(name + "-worker-");

            ObservableThreadPoolExecutor pool = new ObservableThreadPoolExecutor(
                    name,
                    corePoolSize,
                    maximumPoolSize,
                    keepAliveTime,
                    timeUnit,
                    actualQueue,
                    handler,
                    propagator,
                    estimator,
                    actualThreadFactory);

            for (MetricsSink sink : metricsSinks) {
                pool.addMetricsSink(sink);
            }

            if (bindSkyWalkingMetrics) {
                SkyWalkingMetricsBinder.bind(pool, skyWalkingMetricPrefix);
            }
            return pool;
        }
    }
}
