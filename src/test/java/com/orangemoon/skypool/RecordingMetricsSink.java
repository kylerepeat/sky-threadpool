package com.orangemoon.skypool;

import com.orangemoon.skypool.metrics.MetricsSink;
import com.orangemoon.skypool.metrics.PoolMetrics;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** 测试用指标 Sink：记录所有收到的快照。 */
class RecordingMetricsSink implements MetricsSink {

    final List<PoolMetrics> reports = new CopyOnWriteArrayList<>();

    @Override
    public void report(PoolMetrics metrics) {
        reports.add(metrics);
    }

    PoolMetrics last() {
        return reports.isEmpty() ? null : reports.get(reports.size() - 1);
    }

    List<PoolMetrics> all() {
        return Collections.unmodifiableList(reports);
    }
}
