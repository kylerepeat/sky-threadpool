package com.orangemoon.skypool.context;

import java.util.concurrent.Callable;

/**
 * 任务上下文传播器。
 *
 * <p>线程池在<b>提交线程</b>上调用 {@link #wrapRunnable(Runnable)} /
 * {@link #wrapCallable(Callable)} 完成上下文快照捕获，并把包装后的任务交给线程池；
 * 工作线程执行包装任务时由具体实现完成上下文恢复与清理。业务代码无需再手动包裹
 * SkyWalking 的 {@code RunnableWrapper}/{@code CallableWrapper}。</p>
 *
 * <p>默认实现 {@link SkyWalkingTaskContextPropagator} 基于官方
 * {@code apm-toolkit-trace}；也可以注入自定义实现（例如测试用的线程上下文传播器）。</p>
 */
public interface TaskContextPropagator {

    /**
     * 在提交线程上包装 Runnable，捕获当前上下文。
     */
    Runnable wrapRunnable(Runnable task);

    /**
     * 在提交线程上包装 Callable，捕获当前上下文。
     */
    <V> Callable<V> wrapCallable(Callable<V> task);
}
