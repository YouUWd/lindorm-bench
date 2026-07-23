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

import com.lindorm.bench.repository.CheckpointRepository;
import com.lindorm.bench.repository.CheckpointRepository.MigrationChunk;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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
    private final String deviceTag;
    private final LocalDateTime globalStartTime;
    private final LocalDateTime globalEndTime;
    private final int chunkDurationHours;
    
    private final MetricsWriter metricsWriter;
    private final ConfigurableApplicationContext context;
    private final Thread workerThread;
    
    private volatile boolean running = false;
    private InfluxDB influxDB;
    
    private final CheckpointRepository checkpointRepository;
    
    // Concurrency control: limit concurrent queries to source InfluxDB
    private final Semaphore maxConcurrentQueries;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public InfluxDbMigrationConsumer(
            @Value("${app.influxdb.url}") String url,
            @Value("${app.influxdb.username}") String username,
            @Value("${app.influxdb.password}") String password,
            @Value("${app.influxdb.database}") String database,
            @Value("${app.influxdb.migration.measurements:*}") String measurementsConfig,
            @Value("${app.influxdb.migration.device-tag:id}") String deviceTag,
            @Value("${app.lindorm.tsdb.table:device_metrics}") String targetTable,
            @Value("${app.influxdb.migration.start-time}") String startTimeStr,
            @Value("${app.influxdb.migration.end-time}") String endTimeStr,
            @Value("${app.influxdb.migration.chunk-duration-hours:24}") int chunkDurationHours,
            @Value("${app.influxdb.migration.max-concurrent-queries:50}") int maxConcurrentQueries,
            MetricsWriter metricsWriter,
            ConfigurableApplicationContext context,
            CheckpointRepository checkpointRepository) {

        this.url = url;
        this.username = username;
        this.password = password;
        this.database = database;
        this.measurementsConfig = measurementsConfig;
        this.deviceTag = deviceTag;
        this.targetTable = targetTable;
        this.globalStartTime = parseLocalDateTime(startTimeStr);
        this.globalEndTime = parseLocalDateTime(endTimeStr);
        this.chunkDurationHours = chunkDurationHours;
        this.maxConcurrentQueries = new Semaphore(maxConcurrentQueries);
        this.metricsWriter = metricsWriter;
        this.context = context;
        this.checkpointRepository = checkpointRepository;

        this.workerThread = Thread.ofVirtual().name("MigrationThread").unstarted(this::migrate);
    }

    @Override
    public void start() {
        this.running = true;
        this.workerThread.start();
        log.info("Started InfluxDbMigrationConsumer (Fully Parallelized via MySQL Checkpoints).");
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
        executor.shutdownNow();
    }

    private LocalDateTime parseLocalDateTime(String timeStr) {
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
        return LocalDateTime.parse(timeStr, fmt);
    }

    private Instant parseTime(String timeStr) {
        try {
            // First try to parse as ISO Instant (e.g., "2025-01-01T00:00:00Z")
            return Instant.parse(timeStr);
        } catch (DateTimeParseException e) {
            // Then try to parse with explicit offset (e.g., "2025-01-01T08:00:00+08:00")
            try {
                return OffsetDateTime.parse(timeStr).toInstant();
            } catch (DateTimeParseException ex) {
                // Finally fallback to local system timezone (e.g., "2025-01-01 08:00:00")
                DateTimeFormatter fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
                return LocalDateTime.parse(timeStr, fmt)
                        .atZone(ZoneId.of("Asia/Shanghai"))
                        .toInstant();
            }
        }
    }

    private List<String> getMeasurements(InfluxDB influxDB) {
        List<String> result = new ArrayList<>();
        
        // If not a wildcard pattern, just return the explicitly listed measurements
        if (!measurementsConfig.contains("*")) {
            for (String m : measurementsConfig.split(",")) {
                result.add(m.trim());
            }
            return result;
        }

        // If it contains a wildcard, query all measurements and filter them
        QueryResult rs = influxDB.query(new Query("SHOW MEASUREMENTS", database));
        for (QueryResult.Result res : rs.getResults()) {
            if (res.getSeries() != null) {
                for (QueryResult.Series series : res.getSeries()) {
                    for (List<Object> val : series.getValues()) {
                        String measurement = val.get(0).toString();
                        if (matchesWildcard(measurement, measurementsConfig)) {
                            result.add(measurement);
                        }
                    }
                }
            }
        }
        return result;
    }

    private boolean matchesWildcard(String text, String pattern) {
        String regex = pattern.replace("*", ".*");
        return text.matches(regex);
    }

    private void migrate() {
        try {
            log.info("Connecting to InfluxDB at {} ...", url);
            log.info("================ MIGRATION TIME WINDOW ==================");
            log.info("START TIME : {}", globalStartTime);
            log.info("END TIME   : {}", globalEndTime);
            log.info("CHUNK SIZE : {} hours", chunkDurationHours);
            log.info("=========================================================");
            
            OkHttpClient.Builder clientBuilder = new OkHttpClient.Builder()
                    .connectTimeout(60, TimeUnit.SECONDS)
                    .readTimeout(300, TimeUnit.SECONDS)
                    .writeTimeout(60, TimeUnit.SECONDS);
            influxDB = InfluxDBFactory.connect(url, username, password, clientBuilder);
            influxDB.setDatabase(database);
            
            List<String> measurements = getMeasurements(influxDB);

            log.info("Target measurements: {}", measurements);
            log.info("Target Lindorm Table: {}", targetTable);
            log.info("Syncing by MySQL Task Chunks");

            // Phase 1: Pre-compute and insert all chunks
            log.info("PHASE 1: Discovering devices and creating MySQL chunks...");
            for (String measurement : measurements) {
                if (!running) break;
                discoverAndInsertChunks(measurement);
            }
            
            // Phase 2: Pull and execute chunks
            log.info("PHASE 2: Querying uncompleted chunks from MySQL...");
            List<MigrationChunk> uncompletedChunks = checkpointRepository.getUncompletedChunks();
            log.info("Found {} uncompleted chunks.", uncompletedChunks.size());
            
            AtomicInteger completedCount = new AtomicInteger(0);
            int totalChunks = uncompletedChunks.size();
            
            List<CompletableFuture<Void>> allFutures = new ArrayList<>();
            for (MigrationChunk chunk : uncompletedChunks) {
                if (!running) break;
                allFutures.add(executeChunkAsync(chunk, completedCount, totalChunks));
            }
            
            log.info("All chunk threads spawned. Waiting for migration to complete...");
            if (!allFutures.isEmpty()) {
                CompletableFuture.allOf(allFutures.toArray(new CompletableFuture[0])).join();
            }
            
            log.info("Migration complete!");
        } catch (Exception e) {
            log.error("Error during InfluxDB migration", e);
        } finally {
            log.info("Initiating graceful shutdown...");
            context.close();
        }
    }

    private void discoverAndInsertChunks(String measurement) {
        log.info("Discovering devices for measurement: {}", measurement);
        String tagValueQuery = String.format("SHOW TAG VALUES FROM \"%s\" WITH KEY = \"%s\"", measurement, deviceTag);
        QueryResult tagValRs = influxDB.query(new Query(tagValueQuery, database));
        
        Set<String> deviceIds = new HashSet<>();
        for (QueryResult.Result res : tagValRs.getResults()) {
            if (res.getSeries() != null) {
                for (QueryResult.Series series : res.getSeries()) {
                    for (List<Object> val : series.getValues()) {
                        if (val.size() > 1) {
                            deviceIds.add(val.get(1).toString());
                        }
                    }
                }
            }
        }
        
        if (deviceIds.isEmpty()) {
            log.warn("No devices found in measurement {}.", measurement);
            return;
        }
        
        List<MigrationChunk> batch = new ArrayList<>();
        
        for (String devId : deviceIds) {
            LocalDateTime currentStart = globalStartTime;
            while (currentStart.isBefore(globalEndTime)) {
                LocalDateTime chunkEnd = currentStart.plusHours(chunkDurationHours);
                if (chunkEnd.isAfter(globalEndTime)) {
                    chunkEnd = globalEndTime;
                }
                
                MigrationChunk chunk = new MigrationChunk();
                chunk.setMeasurement(measurement);
                chunk.setDeviceId(devId);
                chunk.setStartTime(currentStart);
                chunk.setEndTime(chunkEnd);
                batch.add(chunk);
                
                currentStart = chunkEnd;
            }
        }
        
        if (!batch.isEmpty()) {
            checkpointRepository.batchInsertChunks(batch);
        }
        
        log.info("Successfully populated {} chunks for {} devices in measurement {}", batch.size(), deviceIds.size(), measurement);
    }

    private CompletableFuture<Void> executeChunkAsync(MigrationChunk chunk, AtomicInteger completedCount, int totalChunks) {
        return CompletableFuture.runAsync(() -> {
            try {
                if (!running) return;
                
                DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
                
                // Convert LocalDateTime to UTC Instant for InfluxDB querying
                Instant startInst = chunk.getStartTime().atZone(ZoneId.of("Asia/Shanghai")).toInstant();
                Instant endInst = chunk.getEndTime().atZone(ZoneId.of("Asia/Shanghai")).toInstant();
                
                String startStr = formatter.format(startInst);
                String endStr = formatter.format(endInst);
                
                String queryStr = String.format("SELECT * FROM \"%s\" WHERE \"%s\"='%s' AND time >= '%s' AND time < '%s'", 
                        chunk.getMeasurement(), deviceTag, escapeSqlString(chunk.getDeviceId()), startStr, endStr);
                
                QueryResult dataRs;
                maxConcurrentQueries.acquire();
                try {
                    dataRs = influxDB.query(new Query(queryStr, database), TimeUnit.NANOSECONDS);
                    
                    int pointsWritten = 0;
                    List<CompletableFuture<Void>> writeFutures = new ArrayList<>();
                    List<String> batchBuffer = new ArrayList<>(10000);
                    
                    for (QueryResult.Result res : dataRs.getResults()) {
                        if (res.getSeries() != null) {
                            for (QueryResult.Series series : res.getSeries()) {
                                List<String> columns = series.getColumns();
                                List<String> escapedColumns = new ArrayList<>(columns.size());
                                for (String col : columns) {
                                    escapedColumns.add(escapeKey(col));
                                }
                                String preEscapedDevId = escapeKey(chunk.getDeviceId());
                                
                                for (List<Object> values : series.getValues()) {
                                    List<String> lineProtocols;
                                    if ("device_msg_change".equals(chunk.getMeasurement())) {
                                        lineProtocols = buildNarrowLineProtocols(preEscapedDevId, columns, values);
                                    } else {
                                        lineProtocols = buildLineProtocols(preEscapedDevId, columns, escapedColumns, values);
                                    }
                                    
                                    batchBuffer.addAll(lineProtocols);
                                    if (batchBuffer.size() >= 10000) {
                                        writeFutures.add(metricsWriter.writeBatchAsync(batchBuffer));
                                        pointsWritten += batchBuffer.size();
                                        batchBuffer = new ArrayList<>(10000);
                                        
                                        // Still wait if we accumulate too many futures to avoid using too much memory
                                        if (writeFutures.size() >= 10) {
                                            CompletableFuture.allOf(writeFutures.toArray(new CompletableFuture[0])).join();
                                            writeFutures.clear();
                                        }
                                    }
                                }
                            }
                        }
                    }
                    
                    if (!batchBuffer.isEmpty()) {
                        writeFutures.add(metricsWriter.writeBatchAsync(batchBuffer));
                        pointsWritten += batchBuffer.size();
                    }
                    
                    if (!writeFutures.isEmpty()) {
                        CompletableFuture.allOf(writeFutures.toArray(new CompletableFuture[0])).join();
                    }
                    
                    // SUCCESS: Update MySQL
                    checkpointRepository.markChunkCompleted(chunk.getId());
                    
                    int done = completedCount.incrementAndGet();
                    log.info("Chunk {}|{} ({}->{}) completed! Points: {}. Progress: {}/{}", 
                            chunk.getMeasurement(), chunk.getDeviceId(), chunk.getStartTime(), chunk.getEndTime(), 
                            pointsWritten, done, totalChunks);
                            
                } finally {
                    maxConcurrentQueries.release();
                }
                        
            } catch (Exception e) {
                log.error("Chunk FAILED {}|{} ({}->{})", chunk.getMeasurement(), chunk.getDeviceId(), chunk.getStartTime(), chunk.getEndTime(), e);
                checkpointRepository.markChunkFailed(chunk.getId());
            }
        }, executor);
    }

    private String escapeSqlString(String val) {
        return val.replace("'", "\\'");
    }

    private List<String> buildNarrowLineProtocols(String preEscapedDevId, List<String> columns, List<Object> values) {
        String timeStr = null;
        String codeVal = null;
        Object valVal = null;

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
            } else if ("code".equals(col)) {
                codeVal = escapeKey(val.toString());
            } else if ("value".equals(col)) {
                valVal = val;
            }
        }
        
        if (codeVal == null || valVal == null) {
            return Collections.emptyList();
        }

        String commonTags = ",id=" + preEscapedDevId;
        StringBuilder sb = new StringBuilder(targetTable.length() + commonTags.length() + codeVal.length() + 32);
        sb.append(targetTable);
        sb.append(commonTags);
        sb.append(",metric=").append(codeVal);
        sb.append(" ");
          
        if (valVal instanceof Number) {
            sb.append("v=").append(valVal); 
        } else if (valVal instanceof Boolean) {
            sb.append("v=").append(((Boolean) valVal) ? 1.0 : 0.0);
        } else {
            sb.append("s=\"").append(escapeString(valVal.toString())).append("\"");
        }
        
        if (timeStr != null) {
            sb.append(" ").append(timeStr);
        }
        
        return Collections.singletonList(sb.toString());
    }

    private List<String> buildLineProtocols(String preEscapedDevId, List<String> columns, List<String> escapedColumns, List<Object> values) {
        String timeStr = null;
        
        String commonTags = ",id=" + preEscapedDevId;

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
            }
        }
        
        List<String> protocols = new ArrayList<>();
        
        for (int i = 0; i < columns.size(); i++) {
            String col = columns.get(i);
            Object val = values.get(i);
            
            if (val == null) continue;
            if ("time".equals(col)) continue;
            if (deviceTag.equals(col)) continue; 
            
            String escapedCol = escapedColumns.get(i);
            
            StringBuilder sb = new StringBuilder(targetTable.length() + commonTags.length() + escapedCol.length() + 32);
            sb.append(targetTable);
            sb.append(commonTags);
            sb.append(",metric=").append(escapedCol);
            sb.append(" ");
              
            if (val instanceof Number) {
                sb.append("v=").append(val); 
            } else if (val instanceof Boolean) {
                sb.append("v=").append(((Boolean) val) ? 1.0 : 0.0);
            } else {
                sb.append("s=\"").append(escapeString(val.toString())).append("\"");
            }
            
            if (timeStr != null) {
                sb.append(" ").append(timeStr);
            }
            
            protocols.add(sb.toString());
        }
        
        return protocols;
    }

    private String escapeKey(String key) {
        if (key == null) return "null";
        return key.replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ");
    }
    
    private String escapeString(String s) {
        return s.replace("\"", "\\\"");
    }
}
