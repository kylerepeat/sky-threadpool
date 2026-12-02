package com.orangemoon.skypool.context;

import org.apache.skywalking.apm.toolkit.trace.CallableWrapper;
import org.apache.skywalking.apm.toolkit.trace.RunnableWrapper;

import java.util.Objects;
import java.util.concurrent.Callable;

/**
 * 基于 SkyWalking 官方 toolkit 的跨线程上下文传播器，也是线程池的默认传播器。
 *
 * <p>它把提交的任务统一交给 SkyWalking 的 {@link RunnableWrapper#of(Runnable)} /
 * {@link CallableWrapper#of(Callable)} 包装。这样业务代码直接向线程池提交
 * {@code Runnable} 或 {@code Callable} 即可自动完成 trace 上下文的跨线程透传，
 * 不需要在每个业务点手写 Wrapper。</p>
 *
 * <p><b>运行时说明：</b>{@code apm-toolkit-trace} 中的 Wrapper 在没有挂载
 * SkyWalking Java Agent 时是薄委托（任务照常执行，不产生 trace）；在应用启动参数中
 * 挂载 {@code -javaagent:skywalking-agent.jar} 后，Agent 会对这些 Wrapper 做字节码
 * 增强，自动完成上下文快照捕获、工作线程续接与 span 清理。这正是 SkyWalking 官方
 * 推荐的跨线程传播接入方式。</p>
 */
public final class SkyWalkingTaskContextPropagator implements TaskContextPropagator {

    public static final SkyWalkingTaskContextPropagator INSTANCE = new SkyWalkingTaskContextPropagator();

    public SkyWalkingTaskContextPropagator() {
    }

    @Override
    public Runnable wrapRunnable(Runnable task) {
        return RunnableWrapper.of(Objects.requireNonNull(task, "task"));
    }

    @Override
    public <V> Callable<V> wrapCallable(Callable<V> task) {
        return CallableWrapper.of(Objects.requireNonNull(task, "task"));
    }
}
