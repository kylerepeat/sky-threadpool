package com.orangemoon.skypool;

import com.orangemoon.skypool.queue.MemoryAccountingQueue;

import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * 急迫扩容策略的并发边界兜底拒绝处理器。
 *
 * <p>正常情况下，{@link MemoryAccountingQueue#offer(Runnable)} 在池未达 max 时
 * 拒绝入队，TPE 随即 {@code addWorker(command, false)} 扩线程。但“读 poolSize”
 * 与“addWorker 占用名额”是两个独立动作，并发提交时可能出现：</p>
 * <pre>
 *   线程 A：offer 读到 poolSize=max-1 → 返回 false（要求扩线程）
 *   线程 B：抢先 addWorker 占掉最后一个 max 名额
 *   线程 A：addWorker 因 wc &gt;= max 失败 → 进入拒绝流程
 * </pre>
 * <p>此时队列其实还有容量（A 的任务从未入队），若直接走 AbortPolicy 就会
 * <b>误触发拒绝</b>。本处理器先调用
 * {@link MemoryAccountingQueue#enqueueDirect(Runnable)} 把任务直接放进队列
 * （绕过急迫判定，带内存记账），由已存在的工作线程随后消费；只有直入队也失败
 * （队列确实满了）或线程池已关闭时，才委托用户配置的原始拒绝策略。</p>
 *
 * <p>该处理器由 {@link ObservableThreadPoolExecutor} 在构造时包在用户handler之外，
 * 对使用者透明；用户传入的 {@code AbortPolicy}/{@code CallerRunsPolicy}/...
 * 或自定义处理器仍是最终的拒绝决策方。</p>
 */
final class EagerExpansionRejectionHandler implements RejectedExecutionHandler {

    private final RejectedExecutionHandler delegate;

    EagerExpansionRejectionHandler(RejectedExecutionHandler delegate) {
        this.delegate = delegate != null ? delegate : new ThreadPoolExecutor.AbortPolicy();
    }

    @Override
    public void rejectedExecution(Runnable r, ThreadPoolExecutor executor) {
        if (executor instanceof ObservableThreadPoolExecutor && !executor.isShutdown()) {
            ObservableThreadPoolExecutor pool = (ObservableThreadPoolExecutor) executor;
            MemoryAccountingQueue queue = pool.memoryQueue();
            if (queue != null && queue.enqueueDirect(r)) {
                // 竞态兜底成功：任务已入队。此时池已顶到 max（addWorker 失败的原因），
                // 所有工作线程均存活并在 poll 队列，任务会被正常消费，不会丢失。
                return;
            }
        }
        delegate.rejectedExecution(r, executor);
    }

    RejectedExecutionHandler delegate() {
        return delegate;
    }
}
