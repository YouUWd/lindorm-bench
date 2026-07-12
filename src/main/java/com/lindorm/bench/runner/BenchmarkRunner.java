package com.lindorm.bench.runner;

import com.lindorm.bench.config.BenchmarkProperties;
import com.lindorm.bench.metrics.ReportGenerator;
import com.lindorm.bench.model.DeviceRegistry;
import com.lindorm.bench.query.QueryBenchmark;
import com.lindorm.bench.schema.SchemaInitializer;
import com.lindorm.bench.write.WriteBenchmark;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Component
public class BenchmarkRunner implements CommandLineRunner {
    private static final Logger log = LoggerFactory.getLogger(BenchmarkRunner.class);

    private final BenchmarkProperties properties;
    private final DeviceRegistry registry;
    private final SchemaInitializer schemaInitializer;
    private final WriteBenchmark writeBenchmark;
    private final QueryBenchmark queryBenchmark;
    private final ReportGenerator reportGenerator;

    public BenchmarkRunner(BenchmarkProperties properties, DeviceRegistry registry, 
                           SchemaInitializer schemaInitializer, WriteBenchmark writeBenchmark, 
                           QueryBenchmark queryBenchmark, ReportGenerator reportGenerator) {
        this.properties = properties;
        this.registry = registry;
        this.schemaInitializer = schemaInitializer;
        this.writeBenchmark = writeBenchmark;
        this.queryBenchmark = queryBenchmark;
        this.reportGenerator = reportGenerator;
    }

    @Override
    public void run(String... args) throws Exception {
        log.info("Initializing device registry...");
        registry.initialize(properties);

        log.info("Initializing schema...");
        schemaInitializer.initialize();

        log.info("Starting benchmarks...");

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            CountDownLatch latch = new CountDownLatch(2);
            
            executor.submit(() -> {
                try {
                    writeBenchmark.start();
                } catch (Exception e) {
                    log.error("Write benchmark error", e);
                } finally {
                    latch.countDown();
                }
            });

            executor.submit(() -> {
                try {
                    queryBenchmark.start();
                } catch (Exception e) {
                    log.error("Query benchmark error", e);
                } finally {
                    latch.countDown();
                }
            });

            latch.await();
        }

        log.info("All benchmarks finished. Generating report...");
        reportGenerator.generateReport("lindorm_bench_report.json");
        log.info("Application complete.");
    }
}
