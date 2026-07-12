package com.lindorm.bench.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class BenchmarkMetrics {
    private final MeterRegistry registry;
    private final AtomicInteger activeWriteDevices;
    private final AtomicInteger activeQueryUsers;
    
    private final ConcurrentHashMap<String, Timer> writeTimers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Timer> queryTimers = new ConcurrentHashMap<>();

    public BenchmarkMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.activeWriteDevices = registry.gauge("bench.write.devices.active", new AtomicInteger(0));
        this.activeQueryUsers = registry.gauge("bench.query.users.active", new AtomicInteger(0));
    }

    public void incrementActiveWriteDevices() {
        activeWriteDevices.incrementAndGet();
    }

    public void decrementActiveWriteDevices() {
        activeWriteDevices.decrementAndGet();
    }

    public void incrementActiveQueryUsers() {
        activeQueryUsers.incrementAndGet();
    }

    public void decrementActiveQueryUsers() {
        activeQueryUsers.decrementAndGet();
    }

    public void recordWrite(String deviceType, long latencyNanos, boolean success, int rows) {
        String status = success ? "success" : "error";
        registry.counter("bench.write.requests", "device_type", deviceType, "status", status).increment();
        registry.counter("bench.write.rows", "device_type", deviceType, "status", status).increment(rows);
        if (success) {
            Timer timer = writeTimers.computeIfAbsent(deviceType, dt -> 
                Timer.builder("bench.write.latency")
                     .tag("device_type", dt)
                     .publishPercentiles(0.5, 0.95, 0.99)
                     .register(registry)
            );
            timer.record(latencyNanos, TimeUnit.NANOSECONDS);
        }
    }

    public void recordQuery(String queryType, String deviceType, long latencyNanos, boolean success) {
        String status = success ? "success" : "error";
        registry.counter("bench.query.requests", "query_type", queryType, "device_type", deviceType, "status", status).increment();
        if (success) {
            String key = queryType + "|" + deviceType;
            Timer timer = queryTimers.computeIfAbsent(key, k -> 
                Timer.builder("bench.query.latency")
                     .tag("query_type", queryType)
                     .tag("device_type", deviceType)
                     .publishPercentiles(0.5, 0.95, 0.99)
                     .register(registry)
            );
            timer.record(latencyNanos, TimeUnit.NANOSECONDS);
        }
    }
}
