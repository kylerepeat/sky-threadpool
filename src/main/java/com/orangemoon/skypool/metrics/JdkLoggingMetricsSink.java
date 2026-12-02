package com.orangemoon.skypool.metrics;

import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * 基于 JDK {@link Logger} 的默认指标 Sink，把每次快照输出为一行 INFO 日志。
 * 不引入任何第三方日志依赖，业务侧可通过桥接（如 jul-to-slf4j）接入自己的日志体系。
 */
public final class JdkLoggingMetricsSink implements MetricsSink {

    private final Logger logger;
    private final Level level;

    public JdkLoggingMetricsSink() {
        this(JdkLoggingMetricsSink.class.getName(), Level.INFO);
    }

    public JdkLoggingMetricsSink(String loggerName) {
        this(loggerName, Level.INFO);
    }

    public JdkLoggingMetricsSink(String loggerName, Level level) {
        this.logger = Logger.getLogger(loggerName);
        this.level = level == null ? Level.INFO : level;
    }

    @Override
    public void report(PoolMetrics metrics) {
        if (logger.isLoggable(level)) {
            logger.log(level, metrics.toLogLine());
        }
    }
}
