package com.orangemoon.skypool.memory;

/**
 * 由任务实现，显式声明自身负载在队列中占用的估算字节数。
 *
 * <p>线程池在入队时会读取该值并累加到队列内存计数器，出队时按同一个值扣减，
 * 因此无论估算口径如何，计数器都能精确地“入队涨、出队落”，消费完回到 0。</p>
 *
 * <p>如果任务没有实现该接口，{@link TaskMemoryEstimator} 会通过反射扫描任务
 * 直接持有的基本类型数组（最典型的就是 {@code byte[]} 负载）来估算。</p>
 */
public interface MemorySizeAware {

    /**
     * @return 该任务在队列中占用的估算字节数，不应为负数
     */
    long estimatedMemoryBytes();
}
