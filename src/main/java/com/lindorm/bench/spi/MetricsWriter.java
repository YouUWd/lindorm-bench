package com.lindorm.bench.spi;

import java.util.Map;

public interface MetricsWriter {
    /**
     * Write numerical metrics to TSDB.
     * 
     * @param deviceId The device ID
     * @param timestamp The timestamp of the event
     * @param metrics The numerical metrics to write
     */
    void writeMetrics(String deviceId, long timestamp, Map<String, Object> metrics);

    /**
     * Write raw InfluxDB Line Protocol string to TSDB.
     * 
     * @param lineProtocol The line protocol string
     */
    default void writeLineProtocol(String lineProtocol) {
        // default no-op for backward compatibility
    }
}
