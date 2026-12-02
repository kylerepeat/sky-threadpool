package com.orangemoon.skypool.memory;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.FutureTask;

/**
 * 基于反射的默认内存估算器。
 *
 * <p>统计口径：</p>
 * <ol>
 *   <li>任务实现 {@link MemorySizeAware} 时直接采用其自报值；</li>
 *   <li>否则先解开提交链路中的包装层（{@link FutureTask} 及其
 *       {@code RunnableAdapter}、SkyWalking toolkit 包装器），定位到真实业务任务；</li>
 *   <li>沿类继承链扫描所有非 static 字段，累加其中<b>基本类型数组</b>的元素字节数
 *       （{@code byte[]} 按 1 字节/元素，{@code long[]}/{@code double[]} 按 8 字节，依此类推）；</li>
 *   <li>可叠加每任务固定开销 {@code perTaskOverheadBytes}。</li>
 * </ol>
 *
 * <p>扫描到的字段按 Class 缓存，避免每次提交都重复反射。所有反射访问均做了
 * 防御性 try/catch，任何无法访问的字段都会被跳过，绝不影响任务提交。</p>
 */
public final class ReflectiveTaskMemoryEstimator implements TaskMemoryEstimator {

    private final long perTaskOverheadBytes;

    /** 每个类需要扫描的数组字段（已 setAccessible）。 */
    private final ConcurrentMap<Class<?>, Field[]> arrayFieldsCache = new ConcurrentHashMap<>();

    /** FutureTask.callable 字段缓存。 */
    private static final Field FUTURE_TASK_CALLABLE = lookupField(FutureTask.class, "callable");
    /** FutureTask$RunnableAdapter.task 字段缓存（JDK 内部适配器，字段名稳定）。 */
    private static final Field RUNNABLE_ADAPTER_TASK =
            lookupFieldName("java.util.concurrent.FutureTask$RunnableAdapter", "task");
    /** SkyWalking RunnableWrapper.runnable / CallableWrapper.callable 字段缓存。 */
    private static final Field SKYWALKING_RUNNABLE =
            lookupFieldName("org.apache.skywalking.apm.toolkit.trace.RunnableWrapper", "runnable");
    private static final Field SKYWALKING_CALLABLE =
            lookupFieldName("org.apache.skywalking.apm.toolkit.trace.CallableWrapper", "callable");

    public ReflectiveTaskMemoryEstimator(long perTaskOverheadBytes) {
        if (perTaskOverheadBytes < 0) {
            throw new IllegalArgumentException("perTaskOverheadBytes must be >= 0");
        }
        this.perTaskOverheadBytes = perTaskOverheadBytes;
    }

    @Override
    public long estimate(Object task) {
        if (task == null) {
            return 0L;
        }
        if (task instanceof MemorySizeAware) {
            return Math.max(0L, ((MemorySizeAware) task).estimatedMemoryBytes());
        }

        Object target = unwrapToBusinessTask(task);
        long bytes = perTaskOverheadBytes;
        for (Field field : arrayFieldsOf(target.getClass())) {
            Object array = readField(field, target);
            if (array != null) {
                bytes += primitiveArrayBytes(array);
            }
        }
        return Math.max(0L, bytes);
    }

    /**
     * 解开提交包装层，尽量定位到持有负载字段的真实业务任务对象。
     * 最多跳 4 层，防止异常包装结构导致死循环。
     */
    private Object unwrapToBusinessTask(Object task) {
        Object current = task;
        for (int hop = 0; hop < 4 && current != null; hop++) {
            // submit(Runnable) / invokeAll 等路径传入的是 FutureTask
            if (current instanceof FutureTask<?> && FUTURE_TASK_CALLABLE != null) {
                Object callable = readField(FUTURE_TASK_CALLABLE, current);
                if (callable == null) {
                    break;
                }
                // submit(Runnable) 时 FutureTask.callable 是 RunnableAdapter，其 task 字段才是用户 Runnable
                if (RUNNABLE_ADAPTER_TASK != null
                        && RUNNABLE_ADAPTER_TASK.getDeclaringClass().isInstance(callable)) {
                    Object userRunnable = readField(RUNNABLE_ADAPTER_TASK, callable);
                    if (userRunnable != null) {
                        current = userRunnable;
                        continue;
                    }
                }
                // submit(Callable) 时 callable 就是用户 Callable（或 SkyWalking CallableWrapper）
                current = callable;
                continue;
            }

            String className = current.getClass().getName();
            if (className.startsWith("org.apache.skywalking.apm.toolkit.trace.")) {
                Field wrapperField = className.endsWith("RunnableWrapper") ? SKYWALKING_RUNNABLE : SKYWALKING_CALLABLE;
                Object inner = wrapperField == null ? null : readField(wrapperField, current);
                if (inner != null) {
                    current = inner;
                    continue;
                }
            }
            break;
        }
        return current;
    }

    private Field[] arrayFieldsOf(Class<?> clazz) {
        Field[] cached = arrayFieldsCache.get(clazz);
        if (cached != null) {
            return cached;
        }
        java.util.List<Field> fields = new java.util.ArrayList<>();
        Class<?> c = clazz;
        while (c != null && c != Object.class) {
            for (Field f : c.getDeclaredFields()) {
                int mods = f.getModifiers();
                if (Modifier.isStatic(mods)) {
                    continue;
                }
                if (f.getType().isArray() && f.getType().getComponentType().isPrimitive()) {
                    try {
                        f.setAccessible(true);
                        fields.add(f);
                    } catch (Throwable ignored) {
                        // 模块系统或安全管理器禁止访问时跳过
                    }
                }
            }
            c = c.getSuperclass();
        }
        Field[] result = fields.toArray(new Field[0]);
        Field[] existing = arrayFieldsCache.putIfAbsent(clazz, result);
        return existing != null ? existing : result;
    }

    private static long primitiveArrayBytes(Object array) {
        if (array instanceof byte[]) {
            return ((byte[]) array).length;
        }
        if (array instanceof boolean[]) {
            return ((boolean[]) array).length;
        }
        if (array instanceof char[]) {
            return (long) ((char[]) array).length * Character.BYTES;
        }
        if (array instanceof short[]) {
            return (long) ((short[]) array).length * Short.BYTES;
        }
        if (array instanceof int[]) {
            return (long) ((int[]) array).length * Integer.BYTES;
        }
        if (array instanceof float[]) {
            return (long) ((float[]) array).length * Float.BYTES;
        }
        if (array instanceof long[]) {
            return (long) ((long[]) array).length * Long.BYTES;
        }
        if (array instanceof double[]) {
            return (long) ((double[]) array).length * Double.BYTES;
        }
        return 0L;
    }

    private static Object readField(Field field, Object target) {
        try {
            return field.get(target);
        } catch (Throwable ignored) {
            return null;
        }
    }

    private static Field lookupField(Class<?> clazz, String name) {
        try {
            Field f = clazz.getDeclaredField(name);
            f.setAccessible(true);
            return f;
        } catch (Throwable t) {
            return null;
        }
    }

    private static Field lookupFieldName(String className, String name) {
        try {
            return lookupField(Class.forName(className, false, ReflectiveTaskMemoryEstimator.class.getClassLoader()), name);
        } catch (Throwable t) {
            return null;
        }
    }
}
