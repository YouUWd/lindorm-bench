package com.lindorm.bench.spi;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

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

    /**
     * Write raw InfluxDB Line Protocol string to TSDB and return a future that completes when the write is acknowledged.
     * 
     * @param lineProtocol The line protocol string
     * @return CompletableFuture that completes on successful delivery
     */
    default CompletableFuture<Void> writeLineProtocolAsync(String lineProtocol) {
        writeLineProtocol(lineProtocol);
        return CompletableFuture.completedFuture(null);
    }
    
    /**
     * Write a batch of InfluxDB Line Protocol strings directly to TSDB, bypassing queues.
     * 
     * @param batch The list of line protocol strings
     * @return CompletableFuture that completes on successful delivery
     */
    default CompletableFuture<Void> writeBatchAsync(List<String> batch) {
        return CompletableFuture.completedFuture(null);
    }
}
