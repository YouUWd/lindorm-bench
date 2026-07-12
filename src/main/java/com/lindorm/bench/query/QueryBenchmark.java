package com.lindorm.bench.query;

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
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class QueryBenchmark {
    private static final Logger log = LoggerFactory.getLogger(QueryBenchmark.class);

    private final DataSource dataSource;
    private final DeviceRegistry registry;
    private final BenchmarkProperties properties;
    private final BenchmarkMetrics metrics;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public QueryBenchmark(DataSource dataSource, DeviceRegistry registry, BenchmarkProperties properties, BenchmarkMetrics metrics) {
        this.dataSource = dataSource;
        this.registry = registry;
        this.properties = properties;
        this.metrics = metrics;
    }

    public void start() throws InterruptedException {
        BenchmarkProperties.QueryConfig queryConfig = properties.getQuery();
        if (queryConfig == null || !queryConfig.isEnabled()) {
            log.info("Query benchmark is disabled.");
            return;
        }

        List<DeviceInstance> localDevices = registry.getLocalDevices();
        if (localDevices.isEmpty()) {
            log.info("No local devices available for querying.");
            return;
        }

        int concurrentUsers = queryConfig.getConcurrentUsers();
        double qps = queryConfig.getQps();
        int durationSeconds = queryConfig.getDurationSeconds();
        List<QueryTemplate> templates = buildTemplates(queryConfig.getTemplates());

        if (templates.isEmpty()) {
            log.warn("No query templates configured.");
            return;
        }

        log.info("Starting query benchmark with {} concurrent users, target QPS: {}", concurrentUsers, qps);
        
        running.set(true);
        RateLimiter globalLimiter = RateLimiter.create(qps);
        CountDownLatch latch = new CountDownLatch(concurrentUsers);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < concurrentUsers; i++) {
                executor.submit(() -> {
                    metrics.incrementActiveQueryUsers();
                    try (Connection conn = dataSource.getConnection();
                         Statement stmt = conn.createStatement()) {
                         
                        while (running.get() && !Thread.currentThread().isInterrupted()) {
                            globalLimiter.acquire();
                            
                            QueryTemplate template = templates.get(ThreadLocalRandom.current().nextInt(templates.size()));
                            DeviceInstance device = localDevices.get(ThreadLocalRandom.current().nextInt(localDevices.size()));
                            
                            String sql = generateSql(template, device);
                            long startNanos = System.nanoTime();
                            
                            try {
                                try (ResultSet rs = stmt.executeQuery(sql)) {
                                    while (rs.next()) { }
                                }
                                long latency = System.nanoTime() - startNanos;
                                metrics.recordQuery(template.name(), device.deviceType().getTypeId(), latency, true);
                            } catch (Exception e) {
                                metrics.recordQuery(template.name(), device.deviceType().getTypeId(), 0, false);
                                log.debug("Query error: {}", sql, e);
                            }
                        }
                    } catch (Exception e) {
                        log.error("Failed to connect for querying", e);
                    } finally {
                        metrics.decrementActiveQueryUsers();
                        latch.countDown();
                    }
                });
            }

            log.info("Query benchmark running for {} seconds...", durationSeconds);
            Thread.sleep(durationSeconds * 1000L);
            log.info("Stopping query benchmark...");
            
            running.set(false);
            latch.await();
            log.info("Query benchmark stopped gracefully.");
        }
    }

    private List<QueryTemplate> buildTemplates(List<BenchmarkProperties.TemplateWeight> weights) {
        List<QueryTemplate> list = new ArrayList<>();
        if (weights != null) {
            for (BenchmarkProperties.TemplateWeight tw : weights) {
                QueryTemplate type;
                try {
                    type = QueryTemplate.valueOf(tw.getType());
                } catch (IllegalArgumentException e) {
                    continue;
                }
                for (int i = 0; i < tw.getWeight(); i++) {
                    list.add(type);
                }
            }
        }
        return list;
    }

    private String generateSql(QueryTemplate template, DeviceInstance device) {
        DeviceType type = device.deviceType();
        String table = type.getTableName();
        String devId = device.deviceId();
        long now = System.currentTimeMillis();
        long oneHourAgo = now - 3600 * 1000L;

        return switch (template) {
            case POINT_QUERY -> String.format("SELECT * FROM %s WHERE device_id = '%s' AND time >= %d AND time < %d LIMIT 100", 
                                                table, devId, oneHourAgo, now);
            case DOWNSAMPLE -> String.format("SELECT device_id, AVG(field_1), MAX(field_1) FROM %s WHERE region = '%s' SAMPLE BY 1m", 
                                                table, device.region());
            case LATEST -> String.format("SELECT device_id, LAST(field_1) FROM %s GROUP BY device_id", table);
            case RANGE_AGGREGATE -> String.format("SELECT MIN(field_1), MAX(field_1), AVG(field_1) FROM %s WHERE device_id = '%s' AND time >= %d AND time < %d", 
                                                table, devId, oneHourAgo, now);
        };
    }
}
