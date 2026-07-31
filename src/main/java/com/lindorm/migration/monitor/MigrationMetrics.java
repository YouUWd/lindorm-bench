package com.lindorm.migration.monitor;

import java.util.concurrent.atomic.LongAdder;

/**
 * 全局高性能并发迁移指标累加器（基于 LongAdder，消除了高并发下 CAS 锁竞争）
 */
public class MigrationMetrics {
    public static final LongAdder RAW_INFLUX_ROWS = new LongAdder();
    public static final LongAdder PRODUCER_POINTS = new LongAdder();
    public static final LongAdder CONSUMER_POINTS = new LongAdder();
}
