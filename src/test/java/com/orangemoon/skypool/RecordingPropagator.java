package com.orangemoon.skypool;

import com.orangemoon.skypool.context.TaskContextPropagator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 测试用上下文传播器：在提交线程捕获一个字符串 token 快照，在工作线程执行前
 * 放入 {@link #workerContext}，执行后清理。用来确定性地证明线程池的
 * “提交点捕获 → 工作线程恢复 → 执行后清理”交接链路（与 SkyWalking Wrapper
 * 在 Agent 增强后的行为契约一致），并验证捕获确实发生在提交线程。
 */
class RecordingPropagator implements TaskContextPropagator {

    /** 测试在提交线程上设置：模拟提交线程的 trace 上下文。 */
    final ThreadLocal<String> submitContext = new ThreadLocal<>();
    /** 工作线程执行任务期间可读取：模拟工作线程恢复后的上下文。 */
    final ThreadLocal<String> workerContext = new ThreadLocal<>();

    final AtomicInteger runnableWraps = new AtomicInteger();
    final AtomicInteger callableWraps = new AtomicInteger();
    final List<Thread> captureThreads = Collections.synchronizedList(new ArrayList<>());

    @Override
    public Runnable wrapRunnable(Runnable task) {
        runnableWraps.incrementAndGet();
        String snapshot = submitContext.get();
        captureThreads.add(Thread.currentThread());
        return new RecordingRunnable(task, snapshot, this);
    }

    @Override
    public <V> Callable<V> wrapCallable(Callable<V> task) {
        callableWraps.incrementAndGet();
        String snapshot = submitContext.get();
        captureThreads.add(Thread.currentThread());
        return new RecordingCallable<>(task, snapshot, this);
    }

    static class RecordingRunnable implements Runnable {
        private final Runnable delegate;
        private final String snapshot;
        private final RecordingPropagator propagator;

        RecordingRunnable(Runnable delegate, String snapshot, RecordingPropagator propagator) {
            this.delegate = delegate;
            this.snapshot = snapshot;
            this.propagator = propagator;
        }

        @Override
        public void run() {
            propagator.workerContext.set(snapshot);
            try {
                delegate.run();
            } finally {
                propagator.workerContext.remove();
            }
        }
    }

    static class RecordingCallable<V> implements Callable<V> {
        private final Callable<V> delegate;
        private final String snapshot;
        private final RecordingPropagator propagator;

        RecordingCallable(Callable<V> delegate, String snapshot, RecordingPropagator propagator) {
            this.delegate = delegate;
            this.snapshot = snapshot;
            this.propagator = propagator;
        }

        @Override
        public V call() throws Exception {
            propagator.workerContext.set(snapshot);
            try {
                return delegate.call();
            } finally {
                propagator.workerContext.remove();
            }
        }
    }
}
