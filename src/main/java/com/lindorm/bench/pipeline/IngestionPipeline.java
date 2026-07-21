package com.lindorm.bench.pipeline;

import com.lindorm.bench.parser.MqttLogParser;
import com.lindorm.bench.parser.ParsedPayload;
import com.lindorm.bench.spi.MetricsWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class IngestionPipeline {

    private static final Logger log = LoggerFactory.getLogger(IngestionPipeline.class);

    private final MqttLogParser parser;
    private final MetricsWriter metricsWriter;
    
    // Diagnostic tracking for TSDB points count (lightweight counter, no memory leak)
    private final AtomicLong tsdbPointCount = new AtomicLong(0);
    private final AtomicLong metricFieldsCount = new AtomicLong(0);

    public IngestionPipeline(MqttLogParser parser,
                             MetricsWriter metricsWriter) {
        this.parser = parser;
        this.metricsWriter = metricsWriter;
    }

    public void processPayload(String jsonPayload) {
        try {
            ParsedPayload parsed = parser.parse(jsonPayload);
            if (parsed == null) {
                return;
            }

            String deviceId = parsed.deviceId();
            long timestamp = parsed.timestamp();

            // 1. Process Metrics
            Map<String, Object> metrics = parsed.metrics();
            if (metrics != null && !metrics.isEmpty()) {
                tsdbPointCount.incrementAndGet();
                metricFieldsCount.addAndGet(metrics.size());
                metricsWriter.writeMetrics(deviceId, timestamp, metrics);
            }
        } catch (Exception e) {
            log.error("Error processing payload", e);
        }
    }
    
    public long getTsdbPointsCount() {
        return tsdbPointCount.get();
    }

    public long getMetricFieldsCount() {
        return metricFieldsCount.get();
    }
}
