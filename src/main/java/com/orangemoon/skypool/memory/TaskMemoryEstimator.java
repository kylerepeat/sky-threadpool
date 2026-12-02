package com.orangemoon.skypool.memory;

/**
 * 任务队列内存估算器。
 *
 * <p>估算值是<b>启发式</b>的：线程池不做昂贵的全对象图深尺寸计算，
 * 默认实现只统计任务自身（含其解包后的真实任务）直接持有的基本类型数组字节数，
 * 这足以覆盖最常见的 {@code byte[]} / {@code char[]} / {@code int[]} 等负载场景。
 * 若业务任务实现了 {@link MemorySizeAware}，则以任务自报值为准。</p>
 *
 * <p>注意：入队累加与出队扣减使用的是<b>同一个估算结果</b>（该值在包装任务时
 * 固定下来），所以队列内存计数器的增减严格对称，任务全部消费后必然归零。</p>
 */
@FunctionalInterface
public interface TaskMemoryEstimator {

    /**
     * 默认估算器：反射扫描基本类型数组，无额外固定开销。
     */
    TaskMemoryEstimator DEFAULT = new ReflectiveTaskMemoryEstimator(0L);

    /**
     * 估算一个待入队任务的字节数。
     *
     * @param task 原始提交任务（可能是用户 Runnable、{@code FutureTask} 或 Callable）
     * @return 估算字节数，非负
     */
    long estimate(Object task);

    /**
     * 创建一个带每任务固定开销的反射估算器。
     *
     * @param perTaskOverheadBytes 每个任务额外计入的对象头/包装开销（字节），&gt;= 0
     */
    static TaskMemoryEstimator reflective(long perTaskOverheadBytes) {
        return new ReflectiveTaskMemoryEstimator(perTaskOverheadBytes);
    }
}
