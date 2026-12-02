package com.orangemoon.skypool;

import com.orangemoon.skypool.memory.MemorySizeAware;

/**
 * 线程池内部的任务载体。
 *
 * <p>每个进入线程池的任务都会被包装成一个 {@code PoolTask}：</p>
 * <ul>
 *   <li>{@link #estimatedBytes} 是提交时估算并固定的队列内存字节数，
 *       队列入队累加/出队扣减都用它，保证记账对称；</li>
 *   <li>{@code delegate} 已经过 {@link com.orangemoon.skypool.context.TaskContextPropagator}
 *       包装（默认是 SkyWalking Wrapper），工作线程执行它即完成上下文续接。</li>
 * </ul>
 */
final class PoolTask implements Runnable, MemorySizeAware {

    private final Runnable delegate;
    private final long estimatedBytes;

    PoolTask(Runnable delegate, long estimatedBytes) {
        this.delegate = delegate;
        this.estimatedBytes = Math.max(0L, estimatedBytes);
    }

    @Override
    public void run() {
        delegate.run();
    }

    @Override
    public long estimatedMemoryBytes() {
        return estimatedBytes;
    }

    /** 供同包测试验证 SkyWalking 包装是否确实生效。 */
    Runnable delegate() {
        return delegate;
    }

    @Override
    public String toString() {
        return "PoolTask{bytes=" + estimatedBytes + ", delegate=" + delegate + '}';
    }
}
