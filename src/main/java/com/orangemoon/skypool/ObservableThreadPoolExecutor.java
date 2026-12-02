package com.orangemoon.skypool;

import com.orangemoon.skypool.context.NoopTaskContextPropagator;
import com.orangemoon.skypool.context.SkyWalkingTaskContextPropagator;
import com.orangemoon.skypool.context.TaskContextPropagator;
import com.orangemoon.skypool.memory.TaskMemoryEstimator;
import com.orangemoon.skypool.metrics.MetricsSink;
import com.orangemoon.skypool.metrics.PoolMetrics;
import com.orangemoon.skypool.queue.MemoryAccountingQueue;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * 基于原生 {@link ThreadPoolExecutor} 的可观测、急迫扩容线程池。
 *
 * <h2>相对原生实现的三点增强</h2>
 * <ol>
 *   <li><b>扩容时机改写</b>：配合 {@link MemoryAccountingQueue} 的急迫入队判定，
 *       资源分配顺序由原生的「核心线程 → 队列满 → 扩 max」改为
 *       「核心线程 → 直接扩到 maximumPoolSize → 再入队 → 队列满才拒绝」。
 *       core=2/max=5/queue=100 时一次性提交 5 个耗时任务，线程数会直接涨到 5，
 *       而不是停在 2、把任务晾在队列里。并发边界由
 *       {@link EagerExpansionRejectionHandler} 兜底，不误拒、不丢任务。</li>
 *   <li><b>SkyWalking 上下文自动透传</b>：所有 {@link #execute(Runnable)} 与
 *       {@link #submit(Callable)} 入口在提交线程上经 {@link TaskContextPropagator}
 *       包装（默认官方 SkyWalking Wrapper），工作线程自动续接 trace 上下文，
 *       业务代码无需手动包 Wrapper。</li>
 *   <li><b>队列内存与指标可观测</b>：{@link #getQueueMemoryBytes()} 实时返回队列
 *       任务估算字节数；{@link #snapshotMetrics()} / {@link #publishMetrics()}
 *       输出活跃线程数、当前线程数、队列长度、队列内存字节数等快照，
 *       并可通过 {@link com.orangemoon.skypool.metrics.SkyWalkingMetricsBinder}
 *       注册为 SkyWalking Gauge。</li>
 * </ol>
 *
 * <p>推荐通过 {@link SkyPool} 工厂或 {@link SkyPool.Builder} 创建实例。</p>
 */
public class ObservableThreadPoolExecutor extends ThreadPoolExecutor {

    private static final Logger log = Logger.getLogger(ObservableThreadPoolExecutor.class.getName());

    private final String poolName;
    private final MemoryAccountingQueue memoryQueue;
    private final TaskContextPropagator propagator;
    private final TaskMemoryEstimator memoryEstimator;
    private final List<MetricsSink> metricsSinks = new CopyOnWriteArrayList<>();

    /**
     * 便捷构造：默认 60s keepAlive、{@link java.util.concurrent.ThreadPoolExecutor.AbortPolicy}
     * （外裹竞态救援处理器）、SkyWalking 传播器、默认反射内存估算器、命名线程工厂。
     *
     * @param corePoolSize    核心线程数
     * @param maximumPoolSize 最大线程数
     * @param queueCapacity   队列容量
     */
    public ObservableThreadPoolExecutor(int corePoolSize, int maximumPoolSize, int queueCapacity) {
        this("sky-threadpool", corePoolSize, maximumPoolSize, 60L, TimeUnit.SECONDS,
                new MemoryAccountingQueue(queueCapacity),
                new AbortPolicy(),
                SkyWalkingTaskContextPropagator.INSTANCE,
                TaskMemoryEstimator.DEFAULT,
                new NamedThreadFactory("sky-threadpool-worker-"));
    }

    /**
     * 全参数构造，供 Builder / 高级使用者定制。
     *
     * @param poolName         池名称（用于日志、指标 tag/前缀、线程名）
     * @param corePoolSize     核心线程数
     * @param maximumPoolSize  最大线程数
     * @param keepAliveTime    非核心线程空闲存活时间
     * @param unit             时间单位
     * @param queue            必须是 {@link MemoryAccountingQueue}
     * @param handler          用户拒绝策略（会被竞态救援处理器包装）
     * @param propagator       上下文传播器，{@code null} 时使用 Noop
     * @param memoryEstimator  内存估算器，{@code null} 时使用默认反射估算器
     * @param threadFactory    线程工厂，{@code null} 时使用 JDK 默认工厂
     */
    public ObservableThreadPoolExecutor(String poolName,
                                        int corePoolSize,
                                        int maximumPoolSize,
                                        long keepAliveTime,
                                        TimeUnit unit,
                                        MemoryAccountingQueue queue,
                                        RejectedExecutionHandler handler,
                                        TaskContextPropagator propagator,
                                        TaskMemoryEstimator memoryEstimator,
                                        ThreadFactory threadFactory) {
        // 注意：ThreadPoolExecutor 全参构造器的末两位顺序是 ThreadFactory 在前、
        // RejectedExecutionHandler 在后。
        super(corePoolSize, maximumPoolSize, keepAliveTime, unit, queue,
                threadFactory != null ? threadFactory : ExecutorsDefaultThreadFactory(),
                new EagerExpansionRejectionHandler(handler));
        if (queue == null) {
            throw new IllegalArgumentException("queue must not be null");
        }
        this.poolName = (poolName == null || poolName.isEmpty()) ? "sky-threadpool" : poolName;
        this.memoryQueue = queue;
        this.propagator = propagator != null ? propagator : NoopTaskContextPropagator.INSTANCE;
        this.memoryEstimator = memoryEstimator != null ? memoryEstimator : TaskMemoryEstimator.DEFAULT;
        queue.attachExecutor(this);
    }

    private static ThreadFactory ExecutorsDefaultThreadFactory() {
        return java.util.concurrent.Executors.defaultThreadFactory();
    }

    public String getPoolName() {
        return poolName;
    }

    /** 队列内存记账对象（包内可见，供拒绝处理器使用）。 */
    MemoryAccountingQueue memoryQueue() {
        return memoryQueue;
    }

    /**
     * 队列中所有任务负载的估算内存字节数（实时、线程安全）。
     * 入队累加、出队扣减，任务全部消费后回归 0。
     */
    public long getQueueMemoryBytes() {
        return memoryQueue.getAccountedBytes();
    }

    public TaskContextPropagator getContextPropagator() {
        return propagator;
    }

    public TaskMemoryEstimator getMemoryEstimator() {
        return memoryEstimator;
    }

    /** 注册指标 Sink；{@link #publishMetrics()} 与周期上报器会回调它。 */
    public void addMetricsSink(MetricsSink sink) {
        if (sink != null) {
            metricsSinks.add(sink);
        }
    }

    public void removeMetricsSink(MetricsSink sink) {
        metricsSinks.remove(sink);
    }

    /** 采集当前指标快照（不触发 Sink 回调）。 */
    public PoolMetrics snapshotMetrics() {
        return PoolMetrics.snapshot(this);
    }

    /**
     * 采集快照并分发给所有已注册 Sink。单个 Sink 抛异常会被隔离，不影响其他 Sink
     * 与线程池正常运行。
     *
     * @return 本次发布的快照
     */
    public PoolMetrics publishMetrics() {
        PoolMetrics metrics = snapshotMetrics();
        for (MetricsSink sink : metricsSinks) {
            try {
                sink.report(metrics);
            } catch (RuntimeException e) {
                log.log(Level.WARNING, "MetricsSink " + sink + " failed while reporting " + metrics, e);
            }
        }
        return metrics;
    }

    // ------------------------------------------------------------------
    // 提交入口：统一做 SkyWalking 上下文包装 + 内存估算 + PoolTask 载体
    // ------------------------------------------------------------------

    /**
     * 提交 Runnable。这是所有提交路径的总闸：
     * 直接调用 {@code execute}、{@code submit(Runnable)}、{@code invokeAll/invokeAny}
     * 最终都会（以原始 Runnable 或 FutureTask 形式）到达这里。
     */
    @Override
    public void execute(Runnable command) {
        if (command == null) {
            throw new NullPointerException("command");
        }
        // 已经是本池包装过的载体（例如 DiscardOldestPolicy 重新驱动被拒任务），
        // 直接交给父类，避免二次包装/二次估算。
        if (command instanceof PoolTask) {
            super.execute(command);
            return;
        }

        long estimatedBytes = memoryEstimator.estimate(command);
        Runnable propagated = propagator.wrapRunnable(command);
        PoolTask poolTask = new PoolTask(propagated, estimatedBytes);
        super.execute(poolTask);
    }

    /**
     * 提交 Runnable 并返回 Future。显式在原始任务上做上下文包装与内存估算
     * （而不是等 FutureTask 包好后再反射解包），随后构造 FutureTask + PoolTask
     * 直接交给父类执行，避免经过本类 {@link #execute(Runnable)} 造成重复包装。
     */
    @Override
    public Future<?> submit(Runnable task) {
        if (task == null) {
            throw new NullPointerException("task");
        }
        Runnable propagated = propagator.wrapRunnable(task);
        FutureTask<Void> futureTask = new FutureTask<>(propagated, null);
        long estimatedBytes = memoryEstimator.estimate(task);
        super.execute(new PoolTask(futureTask, estimatedBytes));
        return futureTask;
    }

    /**
     * 提交 Runnable 并指定结果值，语义同 {@link ThreadPoolExecutor#submit(Runnable, Object)}。
     */
    @Override
    public <T> Future<T> submit(Runnable task, T result) {
        if (task == null) {
            throw new NullPointerException("task");
        }
        Runnable propagated = propagator.wrapRunnable(task);
        FutureTask<T> futureTask = new FutureTask<>(propagated, result);
        long estimatedBytes = memoryEstimator.estimate(task);
        super.execute(new PoolTask(futureTask, estimatedBytes));
        return futureTask;
    }

    /**
     * 提交 Callable。显式使用 SkyWalking {@code CallableWrapper} 在提交点捕获上下文，
     * 再构造 FutureTask 与 {@link PoolTask} 直接交给父类执行（不再经过本类
     * {@link #execute(Runnable)}，避免重复包装）。
     */
    @Override
    public <T> Future<T> submit(Callable<T> task) {
        if (task == null) {
            throw new NullPointerException("task");
        }
        Callable<T> propagated = propagator.wrapCallable(task);
        FutureTask<T> futureTask = new FutureTask<>(propagated);
        long estimatedBytes = memoryEstimator.estimate(task);
        PoolTask poolTask = new PoolTask(futureTask, estimatedBytes);
        super.execute(poolTask);
        return futureTask;
    }

    @Override
    public String toString() {
        return "ObservableThreadPoolExecutor{name='" + poolName + '\''
                + ", core=" + getCorePoolSize()
                + ", max=" + getMaximumPoolSize()
                + ", poolSize=" + getPoolSize()
                + ", active=" + getActiveCount()
                + ", queueSize=" + getQueue().size()
                + ", queueBytes=" + getQueueMemoryBytes()
                + ", state=" + (isShutdown() ? (isTerminated() ? "TERMINATED" : "SHUTDOWN") : "RUNNING")
                + '}';
    }

    /**
     * 以 {@link BlockingQueue} 类型暴露队列（与父类一致）；实际类型为
     * {@link MemoryAccountingQueue}。
     */
    @Override
    public BlockingQueue<Runnable> getQueue() {
        return memoryQueue;
    }
}
