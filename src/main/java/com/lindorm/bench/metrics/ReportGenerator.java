package com.lindorm.bench.metrics;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.File;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Component
public class ReportGenerator {
    private static final Logger log = LoggerFactory.getLogger(ReportGenerator.class);
    private final MeterRegistry registry;
    private final ObjectMapper mapper;

    public ReportGenerator(MeterRegistry registry) {
        this.registry = registry;
        this.mapper = new ObjectMapper();
    }

    public void generateReport(String filename) {
        Map<String, Object> report = new HashMap<>();
        
        Map<String, Object> writeStats = new HashMap<>();
        for (Timer timer : registry.find("bench.write.latency").timers()) {
            String type = timer.getId().getTag("device_type");
            Map<String, Object> tStats = new HashMap<>();
            tStats.put("batch_count", timer.count());
            
            // Get total rows written
            double totalRows = 0;
            var rowCounter = registry.find("bench.write.rows").tag("device_type", type).tag("status", "success").counter();
            if (rowCounter != null) {
                totalRows = rowCounter.count();
            }
            tStats.put("total_rows", (long) totalRows);
            
            tStats.put("mean_ms", timer.mean(TimeUnit.MILLISECONDS));
            tStats.put("max_ms", timer.max(TimeUnit.MILLISECONDS));
            writeStats.put(type, tStats);
        }
        report.put("write_latency", writeStats);

        Map<String, Object> queryStats = new HashMap<>();
        for (Timer timer : registry.find("bench.query.latency").timers()) {
            String type = timer.getId().getTag("query_type");
            Map<String, Object> tStats = new HashMap<>();
            tStats.put("count", timer.count());
            tStats.put("mean_ms", timer.mean(TimeUnit.MILLISECONDS));
            tStats.put("max_ms", timer.max(TimeUnit.MILLISECONDS));
            queryStats.put(type, tStats);
        }
        report.put("query_latency", queryStats);

        try {
            File f = new File(filename);
            mapper.writerWithDefaultPrettyPrinter().writeValue(f, report);
            log.info("Benchmark report generated at {}", f.getAbsolutePath());
        } catch (Exception e) {
            log.error("Failed to generate report", e);
        }
    }
}
