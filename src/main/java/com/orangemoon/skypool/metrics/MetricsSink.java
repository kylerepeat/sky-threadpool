package com.orangemoon.skypool.metrics;

/**
 * 线程池指标接收端。实现方可以把 {@link PoolMetrics} 推送到日志、监控系统、
 * Micrometer、自研采集通道等。线程池在 {@code publishMetrics()} 或定时上报时
 * 逐个回调已注册的 Sink。
 */
@FunctionalInterface
public interface MetricsSink {

    /**
     * 接收一份指标快照。实现不应抛出异常；线程池会对单个 Sink 的异常做隔离。
     */
    void report(PoolMetrics metrics);
}
