package com.orangemoon.skypool.metrics;

import com.orangemoon.skypool.ObservableThreadPoolExecutor;

/**
 * 线程池在某一时刻的可观测快照（不可变）。
 *
 * <p>包含线程维度（活跃数、当前线程数、核心/最大线程数）、队列维度
 * （队列长度、剩余容量、估算占用字节数）以及累计完成任务数。</p>
 */
public final class PoolMetrics {

    private final String poolName;
    private final long timestampMillis;
    private final int activeCount;
    private final int poolSize;
    private final int corePoolSize;
    private final int maximumPoolSize;
    private final int queueSize;
    private final int queueRemainingCapacity;
    private final long queueMemoryBytes;
    private final long completedTaskCount;
    private final long taskCount;

    public PoolMetrics(String poolName,
                       long timestampMillis,
                       int activeCount,
                       int poolSize,
                       int corePoolSize,
                       int maximumPoolSize,
                       int queueSize,
                       int queueRemainingCapacity,
                       long queueMemoryBytes,
                       long completedTaskCount,
                       long taskCount) {
        this.poolName = poolName;
        this.timestampMillis = timestampMillis;
        this.activeCount = activeCount;
        this.poolSize = poolSize;
        this.corePoolSize = corePoolSize;
        this.maximumPoolSize = maximumPoolSize;
        this.queueSize = queueSize;
        this.queueRemainingCapacity = queueRemainingCapacity;
        this.queueMemoryBytes = queueMemoryBytes;
        this.completedTaskCount = completedTaskCount;
        this.taskCount = taskCount;
    }

    /** 从线程池实时采集一份快照。 */
    public static PoolMetrics snapshot(ObservableThreadPoolExecutor pool) {
        return new PoolMetrics(
                pool.getPoolName(),
                System.currentTimeMillis(),
                pool.getActiveCount(),
                pool.getPoolSize(),
                pool.getCorePoolSize(),
                pool.getMaximumPoolSize(),
                pool.getQueue().size(),
                pool.getQueue().remainingCapacity(),
                pool.getQueueMemoryBytes(),
                pool.getCompletedTaskCount(),
                pool.getTaskCount());
    }

    public String getPoolName() {
        return poolName;
    }

    public long getTimestampMillis() {
        return timestampMillis;
    }

    public int getActiveCount() {
        return activeCount;
    }

    public int getPoolSize() {
        return poolSize;
    }

    public int getCorePoolSize() {
        return corePoolSize;
    }

    public int getMaximumPoolSize() {
        return maximumPoolSize;
    }

    public int getQueueSize() {
        return queueSize;
    }

    public int getQueueRemainingCapacity() {
        return queueRemainingCapacity;
    }

    /** 队列中任务负载的估算字节数（入队累加、出队扣减）。 */
    public long getQueueMemoryBytes() {
        return queueMemoryBytes;
    }

    public long getCompletedTaskCount() {
        return completedTaskCount;
    }

    public long getTaskCount() {
        return taskCount;
    }

    /** 便于日志输出的单行表示。 */
    public String toLogLine() {
        return "ThreadPoolMetrics{name=" + poolName
                + ", active=" + activeCount
                + ", poolSize=" + poolSize + "/" + corePoolSize + "-" + maximumPoolSize
                + ", queueSize=" + queueSize + ", remainingCapacity=" + queueRemainingCapacity
                + ", queueBytes=" + queueMemoryBytes
                + ", completed=" + completedTaskCount
                + ", submitted=" + taskCount
                + '}';
    }

    @Override
    public String toString() {
        return toLogLine();
    }
}
