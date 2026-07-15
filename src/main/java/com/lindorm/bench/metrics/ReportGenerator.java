package com.lindorm.bench.metrics;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.File;
import java.util.HashMap;
import java.util.Map;

@Component
public class ReportGenerator {
    private static final Logger log = LoggerFactory.getLogger(ReportGenerator.class);
    private final BenchmarkMetrics metrics;
    private final ObjectMapper mapper;

    public ReportGenerator(BenchmarkMetrics metrics) {
        this.metrics = metrics;
        this.mapper = new ObjectMapper();
    }

    public void generateReport(String filename, int durationSeconds) {
        Map<String, Object> report = new HashMap<>();

        long successfulRows = metrics.getSuccessfulRows();
        long successfulBytes = metrics.getSuccessfulBytes();
        long failedRows = metrics.getFailedRows();
        long totalRows = successfulRows + failedRows;

        double successRate = totalRows == 0 ? 0.0 : ((double) successfulRows / totalRows) * 100.0;
        double speedMBps = durationSeconds == 0 ? 0.0 : ((double) successfulBytes / (1024.0 * 1024.0)) / durationSeconds;
        double totalGB = (double) successfulBytes / (1024.0 * 1024.0 * 1024.0);

        report.put("duration_seconds", durationSeconds);
        report.put("successful_batches", metrics.getSuccessfulBatches());
        report.put("successful_rows", successfulRows);
        report.put("failed_batches", metrics.getFailedBatches());
        report.put("failed_rows", failedRows);
        report.put("total_bytes_written", successfulBytes);
        report.put("total_gb_written", totalGB);
        report.put("success_rate_percent", successRate);
        report.put("average_throughput_mb_s", speedMBps);
        report.put("average_latency_ms", metrics.getAverageLatencyMs());

        try {
            File f = new File(filename);
            mapper.writerWithDefaultPrettyPrinter().writeValue(f, report);
            log.info("Benchmark report generated at {}", f.getAbsolutePath());
        } catch (Exception e) {
            log.error("Failed to generate report", e);
        }
    }
}
