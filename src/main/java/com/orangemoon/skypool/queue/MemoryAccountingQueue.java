package com.orangemoon.skypool.queue;

import com.orangemoon.skypool.ObservableThreadPoolExecutor;
import com.orangemoon.skypool.memory.MemorySizeAware;
import com.orangemoon.skypool.memory.TaskMemoryEstimator;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 带队列内存记账与“急迫扩容（eager expansion）”策略的有界队列。
 *
 * <h2>扩容策略改造</h2>
 * <p>原生 {@link java.util.concurrent.ThreadPoolExecutor} 的顺序是：
 * 核心线程未满先建核心线程 → 否则入队 → <b>队列满</b>才建非核心线程直到 max。
 * 这导致 core=2/max=5/queue=100 时，一次提交 5 个耗时任务只会有 2 个线程运行，
 * 其余 3 个晾在队列里。</p>
 *
 * <p>本队列重写 {@link #offer(Runnable)}：当线程池当前线程数还小于
 * {@code maximumPoolSize} 时，<b>刻意拒绝入队</b>（返回 {@code false} 且不记账），
 * 迫使 {@code ThreadPoolExecutor.execute} 走 {@code addWorker(command, false)}
 * 直接新建工作线程运行该任务；只有线程数已顶到 max 时才真正入队。于是资源分配顺序
 * 变为：核心线程 → 继续扩到 max → 入队缓冲 → 队列满 → 拒绝策略。</p>
 *
 * <h2>并发边界</h2>
 * <p>“offer 时读到 poolSize &lt; max”与随后 {@code addWorker} 的名额 CAS 之间存在
 * 竞态：多个提交线程可能同时看到未满，只有一个能抢到最后一个线程名额，其余
 * {@code addWorker} 失败会进入拒绝流程。此时由
 * {@code EagerExpansionRejectionHandler} 调用 {@link #enqueueDirect(Runnable)}
 * 绕过急迫判定直接入队兜底（队列此时必然还有容量）；只有直入队也失败（队列真满）
 * 才委托用户配置的拒绝策略。因此不会误触发拒绝，也不会丢任务。</p>
 *
 * <h2>内存记账</h2>
 * <p>入队成功时按任务携带的固定估算值累加 {@link #getAccountedBytes()}；
 * 出队（poll/take）、移除（remove）、批量转移（drainTo）、清空（clear）时
 * 按同一估算值扣减。每个任务的估算值在提交包装时已固定（见 {@code PoolTask}），
 * 所以增减严格对称，任务全部消费后计数器归零。</p>
 */
public class MemoryAccountingQueue extends LinkedBlockingQueue<Runnable> {

    private static final long serialVersionUID = 1L;

    private final AtomicLong accountedBytes = new AtomicLong(0L);
    private final TaskMemoryEstimator estimator;

    /** 线程池反向引用，用于读取 poolSize / max；构造后由线程池注入。 */
    private volatile ObservableThreadPoolExecutor executor;

    /** 是否启用“未满 max 先扩线程”的急迫入队策略，默认开启。 */
    private volatile boolean eagerExpansion = true;

    public MemoryAccountingQueue(int capacity) {
        this(capacity, TaskMemoryEstimator.DEFAULT);
    }

    public MemoryAccountingQueue(int capacity, TaskMemoryEstimator estimator) {
        super(capacity);
        this.estimator = estimator == null ? TaskMemoryEstimator.DEFAULT : estimator;
    }

    /** 由线程池构造完成后注入反向引用。 */
    public void attachExecutor(ObservableThreadPoolExecutor executor) {
        this.executor = executor;
    }

    public void setEagerExpansion(boolean eagerExpansion) {
        this.eagerExpansion = eagerExpansion;
    }

    public boolean isEagerExpansion() {
        return eagerExpansion;
    }

    /** 当前队列中所有任务的估算内存字节数（实时）。 */
    public long getAccountedBytes() {
        return accountedBytes.get();
    }

    /**
     * 队列契约意义上的入队：执行急迫扩容判定。
     * 返回 {@code false} 有两种含义：(1) 策略要求先扩线程而拒绝入队；
     * (2) 队列已满。两种情况都<b>不</b>做内存记账。
     */
    @Override
    public boolean offer(Runnable runnable) {
        if (runnable == null) {
            throw new NullPointerException();
        }
        if (eagerExpansion && shouldExpandBeforeEnqueue()) {
            // 故意拒绝入队，让 TPE 调用 addWorker(command, false) 扩线程。
            return false;
        }
        return enqueueAccounted(runnable);
    }

    /**
     * 绕过急迫判定的真实入队（带记账）。供拒绝处理器的竞态兜底使用。
     *
     * @return true 入队成功；false 队列已满
     */
    public boolean enqueueDirect(Runnable runnable) {
        if (runnable == null) {
            throw new NullPointerException();
        }
        return enqueueAccounted(runnable);
    }

    private boolean shouldExpandBeforeEnqueue() {
        ObservableThreadPoolExecutor e = executor;
        // 线程池已关闭时不再做急迫判定，交给 TPE 的关闭/拒绝流程处理。
        return e != null && !e.isShutdown() && e.getPoolSize() < e.getMaximumPoolSize();
    }

    private boolean enqueueAccounted(Runnable runnable) {
        boolean offered = super.offer(runnable);
        if (offered) {
            accountedBytes.addAndGet(sizeOf(runnable));
        }
        return offered;
    }

    /** 取一个队列元素被记账时使用的字节数。 */
    long sizeOf(Runnable runnable) {
        if (runnable instanceof MemorySizeAware) {
            return Math.max(0L, ((MemorySizeAware) runnable).estimatedMemoryBytes());
        }
        return Math.max(0L, estimator.estimate(runnable));
    }

    // ------------------------------------------------------------------
    // 所有可能导致元素离开队列的路径都必须扣减内存计数
    // ------------------------------------------------------------------

    @Override
    public Runnable poll() {
        Runnable r = super.poll();
        if (r != null) {
            accountedBytes.addAndGet(-sizeOf(r));
        }
        return r;
    }

    @Override
    public Runnable poll(long timeout, TimeUnit unit) throws InterruptedException {
        Runnable r = super.poll(timeout, unit);
        if (r != null) {
            accountedBytes.addAndGet(-sizeOf(r));
        }
        return r;
    }

    @Override
    public Runnable take() throws InterruptedException {
        Runnable r = super.take();
        accountedBytes.addAndGet(-sizeOf(r));
        return r;
    }

    @Override
    public boolean remove(Object o) {
        boolean removed = super.remove(o);
        if (removed && o instanceof Runnable) {
            accountedBytes.addAndGet(-sizeOf((Runnable) o));
        }
        return removed;
    }

    /**
     * 批量转移并扣账。
     *
     * <p>只重写两参版本作为 drain 路径的<b>唯一记账出口</b>：JDK 的一参
     * {@code drainTo(Collection)} 内部会以 {@code invokevirtual} 回调两参版本，
     * 若两个重载都各自记账会导致同一批元素被扣两次。一参版本（以及 {@link #clear()}、
     * {@code ThreadPoolExecutor.shutdownNow()} 的 drainTo 调用）都会经父类委托到这里。</p>
     *
     * <p>先转移到临时列表以拿到被转移的元素逐个扣账，再追加到目标集合；
     * 目标集合可能非空，故不直接在其上统计。</p>
     */
    @Override
    public int drainTo(Collection<? super Runnable> collection, int maxElements) {
        List<Runnable> drained = new ArrayList<>();
        int n = super.drainTo(drained, maxElements);
        if (n > 0) {
            long bytes = 0L;
            for (Runnable r : drained) {
                bytes += sizeOf(r);
            }
            accountedBytes.addAndGet(-bytes);
            collection.addAll(drained);
        }
        return n;
    }

    @Override
    public void clear() {
        // 走本类的 drainTo 以保证扣账；转移出的临时列表随后被丢弃。
        drainTo(new ArrayList<>());
    }
}
