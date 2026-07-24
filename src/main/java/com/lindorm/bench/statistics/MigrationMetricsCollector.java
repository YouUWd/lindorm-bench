package com.lindorm.bench.statistics;

import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * 线程安全的迁移统计监控与指标收集器。
 * <p>
 * 实时累计点数、传输字节数、空切片数、成功/失败切片数及分表数据分布，
 * 并提供 MB/s、Points/s 与 ETA 动态计算能力。
 */
@Component
public class MigrationMetricsCollector {

    private final LongAdder totalPoints = new LongAdder();
    private final LongAdder totalBytes = new LongAdder();
    private final LongAdder emptyChunks = new LongAdder();
    private final LongAdder completedChunks = new LongAdder();
    private final LongAdder failedChunks = new LongAdder();
    
    private final ConcurrentHashMap<String, LongAdder> measurementPoints = new ConcurrentHashMap<>();
    private volatile int totalChunks = 0;

    public void reset() {
        totalPoints.reset();
        totalBytes.reset();
        emptyChunks.reset();
        completedChunks.reset();
        failedChunks.reset();
        measurementPoints.clear();
        totalChunks = 0;
    }

    public void setTotalChunks(int totalChunks) {
        this.totalChunks = totalChunks;
    }

    public void recordWritten(String measurement, long points, long bytes) {
        totalPoints.add(points);
        totalBytes.add(bytes);
        if (measurement != null) {
            measurementPoints.computeIfAbsent(measurement, k -> new LongAdder()).add(points);
        }
    }

    public void recordCompletedChunk() {
        completedChunks.increment();
    }

    public void recordEmptyChunk() {
        emptyChunks.increment();
    }

    public void recordFailedChunk() {
        failedChunks.increment();
    }

    public long getTotalPoints() {
        return totalPoints.sum();
    }

    public long getTotalBytes() {
        return totalBytes.sum();
    }

    public long getEmptyChunks() {
        return emptyChunks.sum();
    }

    public long getCompletedChunks() {
        return completedChunks.sum();
    }

    public long getFailedChunks() {
        return failedChunks.sum();
    }

    public int getTotalChunks() {
        return totalChunks;
    }

    public Map<String, LongAdder> getMeasurementPoints() {
        return Collections.unmodifiableMap(measurementPoints);
    }

    public double getPointsPerSec(long elapsedMs) {
        if (elapsedMs <= 0) return 0;
        return (totalPoints.sum() * 1000.0) / elapsedMs;
    }

    public double getMbPerSec(long elapsedMs) {
        if (elapsedMs <= 0) return 0;
        return (totalBytes.sum() / (1024.0 * 1024.0)) / (elapsedMs / 1000.0);
    }

    public String getFormattedETA(long elapsedMs) {
        long done = completedChunks.sum() + emptyChunks.sum() + failedChunks.sum();
        if (done == 0 || totalChunks == 0 || done >= totalChunks || elapsedMs <= 0) {
            return "00m 00s";
        }
        double msPerChunk = (double) elapsedMs / done;
        long remainingChunks = totalChunks - done;
        long remainingMs = (long) (remainingChunks * msPerChunk);
        long sec = remainingMs / 1000;
        return String.format("%02dm %02ds", sec / 60, sec % 60);
    }
}
