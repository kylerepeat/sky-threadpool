package com.orangemoon.skypool.metrics;

import com.orangemoon.skypool.ObservableThreadPoolExecutor;
import org.apache.skywalking.apm.toolkit.meter.Gauge;
import org.apache.skywalking.apm.toolkit.meter.MeterFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * 把线程池核心指标绑定为 SkyWalking Meter 体系中的 {@link Gauge}。
 *
 * <p>注册的四个指标（名称以 {@code metricPrefix} 为前缀，默认
 * {@code sky_threadpool}）：</p>
 * <ul>
 *   <li>{@code <prefix>_active_count} —— 活跃工作线程数（正在执行任务）</li>
 *   <li>{@code <prefix>_pool_size} —— 当前线程数</li>
 *   <li>{@code <prefix>_queue_size} —— 队列积压任务数</li>
 *   <li>{@code <prefix>_queue_memory_bytes} —— 队列任务估算内存字节数</li>
 * </ul>
 *
 * <p>Gauge 的取值通过 Supplier 实时从线程池读取，属于拉模式指标；应用挂载
 * SkyWalking Agent 后，meter toolkit 会被 Agent 增强并周期性把指标上报到 OAP。
 * 注意 9.4.0 的 toolkit 中 {@link Gauge#get()} 在未挂载 Agent 时是固定返回 0 的桩
 * （Supplier 由 Agent 增强后接管），因此本地/单测校验接线时请使用
 * {@link #value(String)}，它直接调用注册给 SkyWalking 的同一个 Supplier。</p>
 *
 * <p>每个线程池建议使用唯一 prefix（或通过 tag {@code pool} 区分），避免多池
 * 指标在 SkyWalking 侧混淆。</p>
 */
public final class SkyWalkingMetricsBinder {

    public static final String DEFAULT_PREFIX = "sky_threadpool";

    public static final String ACTIVE_COUNT = "active_count";
    public static final String POOL_SIZE = "pool_size";
    public static final String QUEUE_SIZE = "queue_size";
    public static final String QUEUE_MEMORY_BYTES = "queue_memory_bytes";

    private final Map<String, Gauge> gaugesByName = new LinkedHashMap<>();
    /** 与 Gauge 同时注册的实时取值 Supplier；{@link #value(String)} 直接读它。 */
    private final Map<String, Supplier<Double>> suppliersByName = new LinkedHashMap<>();

    private SkyWalkingMetricsBinder() {
    }

    /**
     * 以默认前缀 {@link #DEFAULT_PREFIX} 绑定线程池指标。
     */
    public static SkyWalkingMetricsBinder bind(ObservableThreadPoolExecutor pool) {
        return bind(pool, DEFAULT_PREFIX);
    }

    /**
     * 以指定前缀绑定线程池指标。
     *
     * @param metricPrefix 指标名前缀，只保留字母/数字/下划线/点/连字符，其余字符替换为下划线
     */
    public static SkyWalkingMetricsBinder bind(ObservableThreadPoolExecutor pool, String metricPrefix) {
        if (pool == null) {
            throw new IllegalArgumentException("pool must not be null");
        }
        String prefix = sanitize(metricPrefix);
        String poolName = sanitize(pool.getPoolName());

        SkyWalkingMetricsBinder binder = new SkyWalkingMetricsBinder();
        binder.register(poolName, prefix + "_" + ACTIVE_COUNT,
                () -> (double) pool.getActiveCount());
        binder.register(poolName, prefix + "_" + POOL_SIZE,
                () -> (double) pool.getPoolSize());
        binder.register(poolName, prefix + "_" + QUEUE_SIZE,
                () -> (double) pool.getQueue().size());
        binder.register(poolName, prefix + "_" + QUEUE_MEMORY_BYTES,
                () -> (double) pool.getQueueMemoryBytes());
        return binder;
    }

    private void register(String poolName, String metricName, Supplier<Double> supplier) {
        Gauge gauge = MeterFactory.gauge(metricName, supplier)
                .tag("pool", poolName)
                .build();
        gaugesByName.put(metricName, gauge);
        suppliersByName.put(metricName, supplier);
    }

    /** 已注册的全部 Gauge（按注册顺序）。 */
    public List<Gauge> gauges() {
        return Collections.unmodifiableList(new ArrayList<>(gaugesByName.values()));
    }

    /** 已注册的完整指标名（按注册顺序）。 */
    public Set<String> metricNames() {
        return Collections.unmodifiableSet(suppliersByName.keySet());
    }

    /** 按完整指标名取 SkyWalking Gauge 对象（挂载 Agent 后由 Agent 增强并采集）。 */
    public Gauge gauge(String metricName) {
        return gaugesByName.get(metricName);
    }

    /**
     * 读取指定指标的当前值：直接调用注册给 SkyWalking 的同一个 Supplier 实时采集。
     * 注意：9.4.0 toolkit 中未挂载 Agent 时 {@link Gauge#get()} 是返回 0 的桩，
     * 真实取值/上报由 SkyWalking Agent 字节码增强完成；本方法用于本地校验接线正确性。
     */
    public double value(String metricName) {
        Supplier<Double> supplier = suppliersByName.get(metricName);
        if (supplier == null) {
            throw new IllegalArgumentException("unknown metric: " + metricName);
        }
        Double value = supplier.get();
        return value == null ? 0.0 : value;
    }

    /**
     * 把任意名称规范化为 SkyWalking meter 可接受的形式：
     * 非 {@code [A-Za-z0-9_.-]} 的字符统一替换为下划线。
     */
    static String sanitize(String name) {
        if (name == null || name.isEmpty()) {
            return DEFAULT_PREFIX;
        }
        StringBuilder sb = new StringBuilder(name.length());
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-') {
                sb.append(c);
            } else {
                sb.append('_');
            }
        }
        return sb.length() == 0 ? DEFAULT_PREFIX : sb.toString();
    }
}
