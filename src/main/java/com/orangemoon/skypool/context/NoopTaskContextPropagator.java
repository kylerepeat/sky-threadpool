package com.orangemoon.skypool.context;

import java.util.concurrent.Callable;

/**
 * 空传播器：原样返回任务，不做任何上下文透传。
 * 适用于不依赖链路追踪、或希望完全自行管理上下文的场景。
 */
public final class NoopTaskContextPropagator implements TaskContextPropagator {

    public static final NoopTaskContextPropagator INSTANCE = new NoopTaskContextPropagator();

    private NoopTaskContextPropagator() {
    }

    @Override
    public Runnable wrapRunnable(Runnable task) {
        return task;
    }

    @Override
    public <V> Callable<V> wrapCallable(Callable<V> task) {
        return task;
    }
}
