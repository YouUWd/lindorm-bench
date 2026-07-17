package com.lindorm.bench.writer;

import com.aliyun.lindorm.tsdb.client.ClientOptions;
import com.aliyun.lindorm.tsdb.client.LindormTSDBClient;
import com.aliyun.lindorm.tsdb.client.LindormTSDBFactory;
import com.aliyun.lindorm.tsdb.client.model.Record;
import com.lindorm.bench.spi.MetricsWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;
import java.util.Map;

@Component
@ConditionalOnProperty(name = "app.lindorm.tsdb.writer-type", havingValue = "native")
public class LindormTsdbNativeWriter implements MetricsWriter {

    private static final Logger log = LoggerFactory.getLogger(LindormTsdbNativeWriter.class);

    private final LindormTSDBClient lindormTSDBClient;
    private final String database;

    public LindormTsdbNativeWriter(
            @Value("${app.lindorm.tsdb.url}") String tsdbUrl,
            @Value("${app.lindorm.tsdb.database}") String database,
            @Value("${app.lindorm.tsdb.username}") String username,
            @Value("${app.lindorm.tsdb.password}") String password) {
            
        this.database = database;
        
        ClientOptions options = ClientOptions.newBuilder(tsdbUrl)
                .setUsername(username)
                .setPassword(password)
                .build();
                
        this.lindormTSDBClient = LindormTSDBFactory.connect(options);
        log.info("Initialized LindormTsdbNativeWriter connected to {}", tsdbUrl);
    }

    @Override
    public void writeMetrics(String deviceId, long timestamp, Map<String, Object> metrics) {
        if (metrics == null || metrics.isEmpty()) {
            return;
        }

        try {
            Record.Builder builder = Record.table("device_metrics")
                    .addTag("id", deviceId)
                    .time(timestamp);
                    
            for (Map.Entry<String, Object> entry : metrics.entrySet()) {
                Object val = entry.getValue();
                if (val instanceof Integer i) {
                    builder.addField(entry.getKey(), i);
                } else if (val instanceof Long l) {
                    builder.addField(entry.getKey(), l);
                } else if (val instanceof Double d) {
                    builder.addField(entry.getKey(), d);
                } else if (val instanceof Float f) {
                    builder.addField(entry.getKey(), f);
                } else if (val instanceof Boolean b) {
                    builder.addField(entry.getKey(), b);
                } else if (val instanceof String s) {
                    builder.addField(entry.getKey(), s);
                } else if (val != null) {
                    builder.addField(entry.getKey(), val.toString());
                }
            }

            // Client internally batches records and writes them asynchronously
            lindormTSDBClient.write(builder.build());
            
        } catch (Exception e) {
            log.error("Failed to write to Lindorm TSDB via Native Client", e);
        }
    }

    @PreDestroy
    public void stop() {
        if (this.lindormTSDBClient != null) {
            this.lindormTSDBClient.shutdown();
        }
    }
}
