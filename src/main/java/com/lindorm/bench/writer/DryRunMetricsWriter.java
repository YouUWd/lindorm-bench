package com.lindorm.bench.writer;

import com.lindorm.bench.spi.MetricsWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.scheduling.annotation.Scheduled;
import jakarta.annotation.PreDestroy;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

@Component
@ConditionalOnProperty(name = "app.lindorm.tsdb.writer-type", havingValue = "dry-run")
public class DryRunMetricsWriter implements MetricsWriter {

    private static final Logger log = LoggerFactory.getLogger(DryRunMetricsWriter.class);

    // Outer map: Field Name. Inner map: Type Name -> Count
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, LongAdder>> fieldTypeStats = new ConcurrentHashMap<>();
    private final LongAdder totalPoints = new LongAdder();

    @Override
    public void writeMetrics(String deviceId, long timestamp, Map<String, Object> metrics) {
        if (metrics == null || metrics.isEmpty()) {
            return;
        }
        totalPoints.increment();
        for (Map.Entry<String, Object> entry : metrics.entrySet()) {
            String fieldName = entry.getKey();
            Object value = entry.getValue();
            String typeName = value == null ? "null" : value.getClass().getSimpleName();

            fieldTypeStats.computeIfAbsent(fieldName, k -> new ConcurrentHashMap<>())
                    .computeIfAbsent(typeName, k -> new LongAdder())
                    .increment();
        }
    }

    @Override
    public CompletableFuture<Void> writeBatchAsync(List<String> batch) {
        if (batch != null) {
            totalPoints.add(batch.size());
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> writePayloadAsync(String payload, int pointsCount) {
        totalPoints.add(pointsCount);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public long getTotalWritten() {
        return totalPoints.sum();
    }

    @Scheduled(fixedDelay = 5000)
    public void printStats() {
        long points = totalPoints.sum();
        if (points == 0) {
            return;
        }
        log.info("================ DRY-RUN STATISTICS (Running) ================");
        log.info("Total points processed: {}", points);
        log.info("==============================================================");
    }

    @PreDestroy
    public void printFinalReport() {
        log.info("=======================================================================");
        log.info("           DRY-RUN COMPLETE - FINAL FIELD TYPE REPORT                  ");
        log.info("=======================================================================");
        log.info("Total points processed: {}", totalPoints.sum());
        
        java.util.List<String> pureInteger = new java.util.ArrayList<>();
        java.util.List<String> pureDouble = new java.util.ArrayList<>();
        java.util.List<String> mixedNumeric = new java.util.ArrayList<>();
        java.util.List<String> otherTypes = new java.util.ArrayList<>();
        
        fieldTypeStats.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    String field = entry.getKey();
                    Map<String, LongAdder> types = entry.getValue();
                    boolean hasInteger = types.containsKey("Integer");
                    boolean hasDouble = types.containsKey("Double");
                    
                    if (types.size() == 1) {
                        if (hasInteger) {
                            pureInteger.add(field);
                        } else if (hasDouble) {
                            pureDouble.add(field);
                        } else {
                            otherTypes.add(field + " (" + types.keySet().toString() + ")");
                        }
                    } else if (types.size() == 2 && hasInteger && hasDouble) {
                        mixedNumeric.add(field);
                    } else {
                        otherTypes.add(field + " (" + types.keySet().toString() + ")");
                    }
                });
                
        log.info("1. Pure Integer Fields (Count: {}):", pureInteger.size());
        log.info("   {}", pureInteger);
        
        log.info("2. Pure Double Fields (Count: {}):", pureDouble.size());
        log.info("   {}", pureDouble);
        
        log.info("3. Mixed Integer/Double Fields (Count: {}):", mixedNumeric.size());
        log.info("   {}", mixedNumeric);
        
        if (!otherTypes.isEmpty()) {
            log.info("4. Other/Mixed Fields (Count: {}):", otherTypes.size());
            log.info("   {}", otherTypes);
        }
        log.info("=======================================================================");
    }
}
