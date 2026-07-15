package com.lindorm.bench.runner;

import com.lindorm.bench.config.BenchmarkProperties;
import com.lindorm.bench.metrics.BenchmarkMetrics;
import com.lindorm.bench.metrics.ReportGenerator;
import com.lindorm.bench.schema.SchemaInitializer;
import com.lindorm.bench.write.WriteBenchmark;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
public class BenchmarkRunner implements CommandLineRunner {
    private static final Logger log = LoggerFactory.getLogger(BenchmarkRunner.class);

    private final BenchmarkProperties properties;
    private final SchemaInitializer schemaInitializer;
    private final WriteBenchmark writeBenchmark;
    private final BenchmarkMetrics metrics;
    private final ReportGenerator reportGenerator;

    public BenchmarkRunner(BenchmarkProperties properties, 
                           SchemaInitializer schemaInitializer, 
                           WriteBenchmark writeBenchmark, 
                           BenchmarkMetrics metrics,
                           ReportGenerator reportGenerator) {
        this.properties = properties;
        this.schemaInitializer = schemaInitializer;
        this.writeBenchmark = writeBenchmark;
        this.metrics = metrics;
        this.reportGenerator = reportGenerator;
    }

    @Override
    public void run(String... args) throws Exception {
        log.info("Starting Lindorm Bandwidth Benchmarking Tool...");

        // 1. 初始化 Schema
        schemaInitializer.initialize();

        // 2. 启动每秒控制台监控上报线程
        Thread reporterThread = Thread.ofVirtual().start(() -> {
            long startTime = System.currentTimeMillis();
            long lastBytes = 0;
            long lastRows = 0;
            long lastTime = startTime;

            try {
                while (!Thread.currentThread().isInterrupted()) {
                    Thread.sleep(1000);
                    long now = System.currentTimeMillis();
                    long elapsed = (now - startTime) / 1000;
                    long currentBytes = metrics.getSuccessfulBytes();
                    long currentRows = metrics.getSuccessfulRows();

                    double timeSec = (now - lastTime) / 1000.0;
                    if (timeSec <= 0) timeSec = 1.0;
                    double speedMB = ((currentBytes - lastBytes) / (1024.0 * 1024.0)) / timeSec;
                    double qps = (currentRows - lastRows) / timeSec;

                    int queueSize = writeBenchmark.getQueueSize();
                    double avgLatency = metrics.getAverageLatencyMs();
                    long errors = metrics.getFailedRows();

                    log.info("Elapsed: {}s | Queue: {} | Speed: {} MB/s ({} rows/s) | Avg Latency: {} ms | Errors: {}",
                            elapsed, queueSize, String.format("%.2f", speedMB), String.format("%.0f", qps), String.format("%.2f", avgLatency), errors);

                    lastBytes = currentBytes;
                    lastRows = currentRows;
                    lastTime = now;
                }
            } catch (InterruptedException ignored) {
            }
        });

        // 3. 开始执行写入压测
        try {
            writeBenchmark.start();
        } catch (Exception e) {
            log.error("Error during benchmarking", e);
        } finally {
            // 4. 压测结束，停止并清理监控线程
            reporterThread.interrupt();
            try {
                reporterThread.join();
            } catch (InterruptedException ignored) {}
        }

        // 5. 生成报告
        log.info("Benchmarking completed. Generating final report...");
        reportGenerator.generateReport("lindorm_bench_report.json", properties.getDurationSeconds());
        log.info("Application completed successfully.");
        System.exit(0);
    }
}
