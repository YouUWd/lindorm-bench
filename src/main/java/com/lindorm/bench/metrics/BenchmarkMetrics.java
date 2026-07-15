package com.lindorm.bench.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.LongAdder;

@Component
public class BenchmarkMetrics {
    private final MeterRegistry registry;
    
    private final LongAdder successfulBatches = new LongAdder();
    private final LongAdder successfulRows = new LongAdder();
    private final LongAdder successfulBytes = new LongAdder();
    private final LongAdder failedBatches = new LongAdder();
    private final LongAdder failedRows = new LongAdder();
    private final LongAdder totalLatencyNanos = new LongAdder();

    public BenchmarkMetrics(MeterRegistry registry) {
        this.registry = registry;
        
        // 绑定本地计数器到 Micrometer 仪表，以便通过 Prometheus 或 Actuator 监控
        registry.gauge("bench.write.batches.success", successfulBatches, LongAdder::doubleValue);
        registry.gauge("bench.write.rows.success", successfulRows, LongAdder::doubleValue);
        registry.gauge("bench.write.bytes.success", successfulBytes, LongAdder::doubleValue);
        registry.gauge("bench.write.batches.failed", failedBatches, LongAdder::doubleValue);
        registry.gauge("bench.write.rows.failed", failedRows, LongAdder::doubleValue);
        registry.gauge("bench.write.latency.total_nanos", totalLatencyNanos, LongAdder::doubleValue);
    }

    public void recordSuccess(int rows, long bytes, long latencyNanos) {
        successfulBatches.increment();
        successfulRows.add(rows);
        successfulBytes.add(bytes);
        totalLatencyNanos.add(latencyNanos);
    }

    public void recordFailure(int rows) {
        failedBatches.increment();
        failedRows.add(rows);
    }

    public long getSuccessfulBatches() { return successfulBatches.sum(); }
    public long getSuccessfulRows() { return successfulRows.sum(); }
    public long getSuccessfulBytes() { return successfulBytes.sum(); }
    public long getFailedBatches() { return failedBatches.sum(); }
    public long getFailedRows() { return failedRows.sum(); }
    public long getTotalLatencyNanos() { return totalLatencyNanos.sum(); }
    
    public double getAverageLatencyMs() {
        long successBatches = successfulBatches.sum();
        if (successBatches == 0) return 0;
        return (double) totalLatencyNanos.sum() / successBatches / 1_000_000.0;
    }
}
