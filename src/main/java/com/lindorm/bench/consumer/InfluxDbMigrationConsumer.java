package com.lindorm.bench.consumer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lindorm.bench.spi.MetricsWriter;
import com.lindorm.bench.spi.MqttMessageConsumer;
import org.influxdb.InfluxDB;
import org.influxdb.InfluxDBFactory;
import org.influxdb.dto.Query;
import org.influxdb.dto.QueryResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import okhttp3.OkHttpClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "app.consumer.type", havingValue = "influxdb")
public class InfluxDbMigrationConsumer implements MqttMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(InfluxDbMigrationConsumer.class);

    private final String url;
    private final String username;
    private final String password;
    private final String database;
    private final String measurementsConfig;
    private final String targetTable;
    private final Instant globalStartTime;
    private final Instant globalEndTime;
    private final int chunkDurationHours;
    private final String checkpointFile;
    
    private final MetricsWriter metricsWriter;
    private final ConfigurableApplicationContext context;
    private final Thread workerThread;
    
    private volatile boolean running = false;
    private InfluxDB influxDB;
    private final ObjectMapper mapper = new ObjectMapper();
    private Map<String, String> checkpoints = new HashMap<>();
    private final Set<String> missingDeviceIdMeasurements = Collections.synchronizedSet(new HashSet<>());

    public InfluxDbMigrationConsumer(
            @Value("${app.influxdb.url}") String url,
            @Value("${app.influxdb.username}") String username,
            @Value("${app.influxdb.password}") String password,
            @Value("${app.influxdb.database}") String database,
            @Value("${app.influxdb.migration.measurements:*}") String measurementsConfig,
            @Value("${app.lindorm.tsdb.table:device_metrics}") String targetTable,
            @Value("${app.influxdb.migration.start-time}") String startTimeStr,
            @Value("${app.influxdb.migration.end-time}") String endTimeStr,
            @Value("${app.influxdb.migration.chunk-duration-hours:24}") int chunkDurationHours,
            @Value("${app.influxdb.migration.checkpoint-file:migration_checkpoint.json}") String checkpointFile,
            MetricsWriter metricsWriter,
            ConfigurableApplicationContext context) {

        this.url = url;
        this.username = username;
        this.password = password;
        this.database = database;
        this.measurementsConfig = measurementsConfig;
        this.targetTable = targetTable;
        this.globalStartTime = Instant.parse(startTimeStr);
        this.globalEndTime = Instant.parse(endTimeStr);
        this.chunkDurationHours = chunkDurationHours;
        this.checkpointFile = checkpointFile;
        this.metricsWriter = metricsWriter;
        this.context = context;

        this.workerThread = Thread.ofVirtual().name("MigrationThread").unstarted(this::migrate);
    }

    @Override
    public void start() {
        this.running = true;
        this.workerThread.start();
        log.info("Started InfluxDbMigrationConsumer.");
    }

    @Override
    public void stop() {
        this.running = false;
        try {
            this.workerThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (influxDB != null) {
            influxDB.close();
        }
    }

    private void loadCheckpoints() {
        File file = new File(checkpointFile);
        if (file.exists()) {
            try {
                checkpoints = mapper.readValue(file, new TypeReference<Map<String, String>>() {});
                log.info("Loaded checkpoints from {}: {}", checkpointFile, checkpoints);
            } catch (IOException e) {
                log.error("Failed to load checkpoints. Starting fresh.", e);
            }
        }
    }

    private void saveCheckpoints() {
        File file = new File(checkpointFile);
        try {
            mapper.writerWithDefaultPrettyPrinter().writeValue(file, checkpoints);
        } catch (IOException e) {
            log.error("Failed to save checkpoints to {}", checkpointFile, e);
        }
    }

    private void migrate() {
        try {
            loadCheckpoints();
            log.info("Connecting to InfluxDB at {} ...", url);
            OkHttpClient.Builder clientBuilder = new OkHttpClient.Builder()
                    .connectTimeout(60, TimeUnit.SECONDS)
                    .readTimeout(300, TimeUnit.SECONDS)
                    .writeTimeout(60, TimeUnit.SECONDS);
            influxDB = InfluxDBFactory.connect(url, username, password, clientBuilder);
            influxDB.setDatabase(database);
            
            // Allow response sizes to be large, or handle pagination
            
            List<String> measurements = new ArrayList<>();
            if ("*".equals(measurementsConfig)) {
                QueryResult rs = influxDB.query(new Query("SHOW MEASUREMENTS", database));
                for (QueryResult.Result res : rs.getResults()) {
                    if (res.getSeries() != null) {
                        for (QueryResult.Series series : res.getSeries()) {
                            for (List<Object> val : series.getValues()) {
                                measurements.add(val.get(0).toString());
                            }
                        }
                    }
                }
            } else {
                measurements.addAll(Arrays.asList(measurementsConfig.split(",")));
            }

            log.info("Target measurements: {}", measurements);
            log.info("Target Lindorm Table: {}", targetTable);

            for (String measurement : measurements) {
                if (!running) break;
                migrateMeasurement(measurement);
            }
            
            log.info("Migration complete!");
        } catch (Exception e) {
            log.error("Error during InfluxDB migration", e);
        } finally {
            log.info("Initiating graceful shutdown...");
            context.close();
        }
    }

    private void migrateMeasurement(String measurement) {
        log.info("Starting migration for measurement: {}", measurement);
        
        // 1. Get tag keys to differentiate tags and fields
        Set<String> tagKeys = new HashSet<>();
        QueryResult tagRs = influxDB.query(new Query("SHOW TAG KEYS FROM \"" + measurement + "\"", database));
        for (QueryResult.Result res : tagRs.getResults()) {
            if (res.getSeries() != null) {
                for (QueryResult.Series series : res.getSeries()) {
                    for (List<Object> val : series.getValues()) {
                        tagKeys.add(val.get(0).toString());
                    }
                }
            }
        }

        // 2. Determine start time
        Instant currentStart = globalStartTime;
        if (checkpoints.containsKey(measurement)) {
            Instant savedStart = Instant.parse(checkpoints.get(measurement));
            if (savedStart.isAfter(currentStart)) {
                currentStart = savedStart;
                log.info("Resuming {} from checkpoint: {}", measurement, currentStart);
            }
        }

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

        // 3. Process in chunks
        while (currentStart.isBefore(globalEndTime) && running) {
            Instant chunkEnd = currentStart.plus(chunkDurationHours, ChronoUnit.HOURS);
            if (chunkEnd.isAfter(globalEndTime)) {
                chunkEnd = globalEndTime;
            }

            String startStr = formatter.format(currentStart);
            String endStr = formatter.format(chunkEnd);
            
            String queryStr = String.format("SELECT * FROM \"%s\" WHERE time >= '%s' AND time < '%s'", measurement, startStr, endStr);
            log.info("Executing query: {}", queryStr);
            
            QueryResult dataRs = influxDB.query(new Query(queryStr, database), TimeUnit.NANOSECONDS);
            
            int pointCount = 0;
            for (QueryResult.Result res : dataRs.getResults()) {
                if (res.getSeries() != null) {
                    for (QueryResult.Series series : res.getSeries()) {
                        List<String> columns = series.getColumns();
                        for (List<Object> values : series.getValues()) {
                            List<String> lineProtocols = buildLineProtocols(measurement, tagKeys, columns, values);
                            for (String lp : lineProtocols) {
                                metricsWriter.writeLineProtocol(lp);
                                pointCount++;
                            }
                        }
                    }
                }
            }
            
            log.info("Processed chunk {} to {} - Points: {}", startStr, endStr, pointCount);
            
            currentStart = chunkEnd;
            checkpoints.put(measurement, formatter.format(currentStart));
            saveCheckpoints();
            
            // Sleep slightly to avoid overwhelming source or target
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private List<String> buildLineProtocols(String measurement, Set<String> tagKeys, List<String> columns, List<Object> values) {
        StringBuilder commonTags = new StringBuilder();
        String timeStr = null;

        // Extract time and common tags
        for (int i = 0; i < columns.size(); i++) {
            String col = columns.get(i);
            Object val = values.get(i);
            
            if (val == null) continue;
            
            if ("time".equals(col)) {
                if (val instanceof Double) {
                    timeStr = String.format("%.0f", (Double) val);
                } else if (val instanceof String) {
                     timeStr = (String) val;
                } else {
                    timeStr = val.toString();
                }
            } else if (tagKeys.contains(col)) {
                String targetCol = col;
                if ("id".equals(col)) {
                    targetCol = "device_id";
                }
                commonTags.append(",").append(escapeKey(targetCol)).append("=").append(escapeKey(val.toString()));
            }
        }
        
        List<String> protocols = new ArrayList<>();
        
        // Ensure device_id exists if Lindorm table requires it
        if (commonTags.indexOf("device_id=") == -1) {
            if (missingDeviceIdMeasurements.add(measurement)) {
                log.warn("🚨 ATTENTION: Measurement '{}' is missing 'device_id' tag in its data! Filling with 'unknown_{}'.", measurement, measurement);
            }
            commonTags.append(",device_id=unknown_").append(escapeKey(measurement));
        }
        
        // Extract fields and generate a narrow table line for each field
        for (int i = 0; i < columns.size(); i++) {
            String col = columns.get(i);
            Object val = values.get(i);
            
            if (val == null) continue;
            if ("time".equals(col) || tagKeys.contains(col)) continue;
            
            // Generate narrow protocol: targetTable,commonTags,metric_name=col field=val time
            StringBuilder lp = new StringBuilder(escapeKey(targetTable));
            lp.append(commonTags); // common tags start with a comma if they exist
            
            // Add metric_name tag (omitting the redundant measurement tag)
            lp.append(",metric_name=").append(escapeKey(col))
              .append(" ");
              
            // Determine field name and value
            if (val instanceof Number) {
                if (val instanceof Double || val instanceof Float) {
                    lp.append("d=").append(val);
                } else {
                    lp.append("i=").append(val).append("i");
                }
            } else if (val instanceof Boolean) {
                lp.append("b=").append(val);
            } else {
                lp.append("s=\"").append(escapeString(val.toString())).append("\"");
            }
            
            if (timeStr != null) {
                lp.append(" ").append(timeStr);
            }
            
            protocols.add(lp.toString());
        }
        
        return protocols;
    }

    private String escapeKey(String key) {
        return key.replace(",", "\\,").replace(" ", "\\ ").replace("=", "\\=");
    }
    
    private String escapeString(String str) {
        return str.replace("\"", "\\\"");
    }
}
