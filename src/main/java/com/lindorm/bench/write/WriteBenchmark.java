package com.lindorm.bench.write;

import com.google.common.util.concurrent.RateLimiter;
import com.lindorm.bench.config.BenchmarkProperties;
import com.lindorm.bench.metrics.BenchmarkMetrics;
import com.lindorm.bench.model.DeviceInstance;
import com.lindorm.bench.model.DeviceRegistry;
import com.lindorm.bench.model.DeviceType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class WriteBenchmark {
    private static final Logger log = LoggerFactory.getLogger(WriteBenchmark.class);

    private final DataSource dataSource;
    private final DeviceRegistry registry;
    private final BenchmarkProperties properties;
    private final BenchmarkMetrics metrics;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public WriteBenchmark(DataSource dataSource, DeviceRegistry registry, BenchmarkProperties properties, BenchmarkMetrics metrics) {
        this.dataSource = dataSource;
        this.registry = registry;
        this.properties = properties;
        this.metrics = metrics;
    }

    public void start() throws InterruptedException {
        BenchmarkProperties.WriteConfig writeConfig = properties.getWrite();
        if (writeConfig == null || !writeConfig.isEnabled()) {
            log.info("Write benchmark is disabled.");
            return;
        }

        List<DeviceInstance> localDevices = registry.getLocalDevices();
        if (localDevices.isEmpty()) {
            log.info("No local devices assigned to this node for writing.");
            return;
        }

        log.info("Starting write benchmark with {} devices...", localDevices.size());
        
        int durationSeconds = writeConfig.getDurationSeconds();
        int batchSize = writeConfig.getBatchSize();
        double qpsPerDevice = writeConfig.getQpsPerDevice();
        int consumerThreads = writeConfig.getConsumerThreads();

        running.set(true);
        Map<DeviceType, BatchInsertExecutor> executors = new HashMap<>();

        // 1. Calculate raw required threads for all types
        Map<DeviceType, Integer> rawRequiredThreads = new HashMap<>();
        Map<DeviceType, Integer> actualBatchSizes = new HashMap<>();
        Map<DeviceType, Double> targetQpsMap = new HashMap<>();
        int totalRawThreads = 0;
        for (DeviceType type : registry.getAllTypes()) {
            long devicesForType = localDevices.stream().filter(d -> d.deviceType().equals(type)).count();
            double targetQps = devicesForType * qpsPerDevice;
            int maxSafeBatch = Math.max(1, 100000 / type.getFieldCount());
            int actualBatchSize = Math.min(batchSize, maxSafeBatch);
            int totalParams = actualBatchSize * type.getFieldCount();
            // VPC Latency Model: 1ms network base RTT + 0.0001ms per parameter (extremely fast in-VPC serialization/writing)
            double estimatedLatencyMs = (totalParams * 0.0001) + 1.0;
            double batchesPerSecond = 1000.0 / estimatedLatencyMs;
            
            double threadCapacity = actualBatchSize * batchesPerSecond;
            int required = 1;
            if (threadCapacity > 0) {
                required = (int) Math.ceil(targetQps / threadCapacity);
            }
            
            rawRequiredThreads.put(type, required);
            actualBatchSizes.put(type, actualBatchSize);
            targetQpsMap.put(type, targetQps);
            totalRawThreads += required;
        }

        // 2. Scale down proportionally if exceeding the safe global limit (32)
        int maxGlobalThreads = 32;
        double scaleFactor = totalRawThreads > maxGlobalThreads ? ((double) maxGlobalThreads / totalRawThreads) : 1.0;

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (DeviceType type : registry.getAllTypes()) {
                int actBatchSize = actualBatchSizes.get(type);
                BatchInsertExecutor batchExec = new BatchInsertExecutor(type, dataSource, metrics, actBatchSize);
                executors.put(type, batchExec);
                
                int rawRequired = rawRequiredThreads.get(type);
                int finalThreads = Math.max(1, (int) Math.round(rawRequired * scaleFactor));
                
                log.info("Type {} ({} fields): Target QPS={}, BatchSize={}, Allocated Threads={} (Raw Required: {})", 
                         type.getTypeId(), type.getFieldCount(), targetQpsMap.get(type), actBatchSize, finalThreads, rawRequired);
                
                for (int i = 0; i < finalThreads; i++) {
                    executor.submit(batchExec);
                }
            }

            CountDownLatch latch = new CountDownLatch(localDevices.size());
            for (DeviceInstance device : localDevices) {
                executor.submit(() -> {
                    metrics.incrementActiveWriteDevices();
                    RateLimiter rateLimiter = RateLimiter.create(qpsPerDevice);
                    BatchInsertExecutor batchExec = executors.get(device.deviceType());
                    int fieldCount = device.deviceType().getFieldCount();
                    
                    int targetRows = (int) (durationSeconds * qpsPerDevice);
                    try {
                        for (int count = 0; count < targetRows; count++) {
                            if (Thread.currentThread().isInterrupted()) break;
                            rateLimiter.acquire();
                            double[] fields = new double[fieldCount];
                            for (int i = 0; i < fieldCount; i++) {
                                fields[i] = ThreadLocalRandom.current().nextDouble(0, 100.0);
                            }
                            WriteRow row = new WriteRow(device.deviceId(), device.region(), System.currentTimeMillis(), fields);
                            batchExec.submit(row);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        metrics.decrementActiveWriteDevices();
                        latch.countDown();
                    }
                });
            }

            log.info("Write benchmark running... Producers will generate exactly {} rows per device.", (int)(durationSeconds * qpsPerDevice));
            
            latch.await();
            log.info("All producers finished generating data. Waiting for consumers to flush queues...");
            
            running.set(false);
            
            for (BatchInsertExecutor batchExec : executors.values()) {
                batchExec.stop();
            }
            
            log.info("Write benchmark stopped gracefully.");
        }
    }
}
