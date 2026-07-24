package com.lindorm.bench.consumer;

import com.lindorm.bench.config.InfluxDbProperties;
import com.lindorm.bench.config.LindormTsdbProperties;
import com.lindorm.bench.config.MigrationProperties;
import com.lindorm.bench.spi.MetricsWriter;
import org.influxdb.InfluxDB;
import org.influxdb.InfluxDBFactory;
import org.influxdb.dto.Query;
import org.influxdb.dto.QueryResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import okhttp3.OkHttpClient;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.stereotype.Component;

import com.lindorm.bench.repository.CheckpointRepository;
import com.lindorm.bench.repository.CheckpointRepository.MigrationChunk;
import com.lindorm.bench.statistics.MigrationMetricsCollector;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * InfluxDB -> Lindorm TSDB 数据迁移消费的核心控制引擎。
 * <p>
 * 1. 采用分布式 Task Chunk 切片架构，自动将 Measurement/Device/TimeWindow 拆分为独立切片任务。
 * 2. 结合 MySQL Checkpoint 表实现 100% 幂等的断点续传与失败自动恢复。
 * 3. 采用 Java 21 虚拟线程 (Virtual Threads) 实现多切片的极致并发数据拉取与转化写入。
 */
@Component
public class InfluxDbMigrationConsumer {

    private static final Logger log = LoggerFactory.getLogger(InfluxDbMigrationConsumer.class);
    private static final DateTimeFormatter UTC_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private final MigrationProperties migrationProps;
    private final InfluxDbProperties influxProps;
    private final LindormTsdbProperties lindormProps;

    private final MetricsWriter metricsWriter;
    private final ConfigurableApplicationContext context;
    private final CheckpointRepository checkpointRepository;
    private final MigrationMetricsCollector metricsCollector;

    private final LocalDateTime globalStartTime;
    private final LocalDateTime globalEndTime;
    private final ZoneId zoneId;
    private final Semaphore maxConcurrentQueries;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Thread workerThread;

    private volatile boolean running = false;
    private InfluxDB influxDB;

    public InfluxDbMigrationConsumer(
            MigrationProperties migrationProps,
            InfluxDbProperties influxProps,
            LindormTsdbProperties lindormProps,
            MetricsWriter metricsWriter,
            ConfigurableApplicationContext context,
            CheckpointRepository checkpointRepository,
            MigrationMetricsCollector metricsCollector) {

        this.migrationProps = migrationProps;
        this.influxProps = influxProps;
        this.lindormProps = lindormProps;

        this.globalStartTime = parseLocalDateTime(migrationProps.getStartTime());
        this.globalEndTime = parseLocalDateTime(migrationProps.getEndTime());
        this.zoneId = ZoneId.of(migrationProps.getTimezone());
        this.maxConcurrentQueries = new Semaphore(migrationProps.getMaxConcurrentQueries());

        this.metricsWriter = metricsWriter;
        this.context = context;
        this.checkpointRepository = checkpointRepository;
        this.metricsCollector = metricsCollector;

        this.workerThread = Thread.ofVirtual().name("MigrationThread").unstarted(this::migrate);
    }

    public void start() {
        this.running = true;
        this.workerThread.start();
        log.info("Started InfluxDbMigrationConsumer (Fully Parallelized via MySQL Checkpoints).");
    }

    public void stop() {
        this.running = false;
        try {
            this.workerThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        InfluxDB db = this.influxDB;
        this.influxDB = null;
        if (db != null) {
            db.close();
        }
        executor.shutdownNow();
    }

    public void join() {
        try {
            this.workerThread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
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
        
        String measurementsConfig = migrationProps.getMeasurements();
        // If not a wildcard pattern, just return the explicitly listed measurements
        if (!measurementsConfig.contains("*")) {
            for (String m : measurementsConfig.split(",")) {
                result.add(m.trim());
            }
            return result;
        }

        // If it contains a wildcard, query all measurements and filter them
        QueryResult rs = influxDB.query(new Query("SHOW MEASUREMENTS", influxProps.getDatabase()));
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
            log.info("Connecting to InfluxDB at {} ...", influxProps.getUrl());
            log.info("================ MIGRATION TIME WINDOW ==================");
            log.info("START TIME : {}", globalStartTime);
            log.info("END TIME   : {}", globalEndTime);
            log.info("CHUNK SIZE : {} hours", migrationProps.getChunkDurationHours());
            log.info("=========================================================");
            
            OkHttpClient.Builder clientBuilder = new OkHttpClient.Builder()
                    .connectTimeout(influxProps.getConnectTimeout(), TimeUnit.SECONDS)
                    .readTimeout(influxProps.getReadTimeout(), TimeUnit.SECONDS)
                    .writeTimeout(influxProps.getWriteTimeout(), TimeUnit.SECONDS);
            influxDB = InfluxDBFactory.connect(influxProps.getUrl(), influxProps.getUsername(), influxProps.getPassword(), clientBuilder);
            influxDB.setDatabase(influxProps.getDatabase());
            if (influxProps.isGzip()) {
                influxDB.enableGzip();
            }
            
            List<String> measurements = getMeasurements(influxDB);

            long totalStartTime = System.currentTimeMillis();

            // Phase 1: Pre-compute and insert all chunks
            log.info("PHASE 1: Discovering devices and creating MySQL chunks...");
            long phase1Start = System.currentTimeMillis();
            for (String measurement : measurements) {
                if (!running) break;
                discoverAndInsertChunks(measurement);
            }
            long phase1DurationMs = System.currentTimeMillis() - phase1Start;
            
            // Phase 2: Pull and execute chunks
            log.info("PHASE 2: Querying uncompleted chunks from MySQL...");
            long phase2Start = System.currentTimeMillis();
            List<MigrationChunk> uncompletedChunks = checkpointRepository.getUncompletedChunks();
            log.info("Found {} uncompleted chunks.", uncompletedChunks.size());
            
            AtomicInteger completedCount = new AtomicInteger(0);
            int totalChunks = uncompletedChunks.size();
            metricsCollector.setTotalChunks(totalChunks);
            
            List<CompletableFuture<Void>> allFutures = new ArrayList<>();
            for (MigrationChunk chunk : uncompletedChunks) {
                if (!running) break;
                allFutures.add(executeChunkAsync(chunk, completedCount, totalChunks, phase2Start));
            }
            
            log.info("All chunk threads spawned. Waiting for migration to complete...");
            if (!allFutures.isEmpty()) {
                CompletableFuture.allOf(allFutures.toArray(new CompletableFuture[0])).join();
            }
            long phase2DurationMs = System.currentTimeMillis() - phase2Start;
            long totalDurationMs = System.currentTimeMillis() - totalStartTime;
            
            long totalWrittenPoints = metricsCollector.getTotalPoints();
            if (totalWrittenPoints == 0) {
                totalWrittenPoints = metricsWriter.getTotalWritten();
            }
            long totalWrittenBytes = metricsCollector.getTotalBytes();
            double totalMb = totalWrittenBytes / (1024.0 * 1024.0);
            double pointsPerSec = metricsCollector.getPointsPerSec(totalDurationMs);
            double mbPerSec = metricsCollector.getMbPerSec(totalDurationMs);
            
            long p1Sec = phase1DurationMs / 1000;
            long p2Sec = phase2DurationMs / 1000;
            long totalSecLong = totalDurationMs / 1000;

            System.out.println();
            System.out.println("┌───────────────────────────────────────────────────────────────────────┐");
            System.out.println("│                    INFLUXDB MIGRATION SUMMARY REPORT                  │");
            System.out.println("├───────────────────────────────────────────────────────────────────────┤");
            System.out.printf( "│ Total Points Migrated   : %-43s │%n", String.format("%,d", totalWrittenPoints));
            System.out.printf( "│ Total Data Transferred  : %-43s │%n", String.format("%,d Bytes (%.2f MB)", totalWrittenBytes, totalMb));
            System.out.printf( "│ Total Time Elapsed      : %-43s │%n", String.format("%d ms (%dm %ds)", totalDurationMs, totalSecLong / 60, totalSecLong % 60));
            System.out.printf( "│   - Phase 1 (Chunking)  : %-43s │%n", String.format("%d ms (%dm %ds)", phase1DurationMs, p1Sec / 60, p1Sec % 60));
            System.out.printf( "│   - Phase 2 (Migration) : %-43s │%n", String.format("%d ms (%dm %ds)", phase2DurationMs, p2Sec / 60, p2Sec % 60));
            System.out.printf( "│ Average Write Rate      : %-43s │%n", String.format("%,.2f points/sec (%.2f MB/s)", pointsPerSec, mbPerSec));
            System.out.printf( "│ Completed Chunks        : %-43s │%n", String.format("%d / %d", completedCount.get(), totalChunks));
            System.out.printf( "│   - Valid Data Chunks   : %-43s │%n", String.format("%d", metricsCollector.getCompletedChunks()));
            System.out.printf( "│   - Empty Data Chunks   : %-43s │%n", String.format("%d", metricsCollector.getEmptyChunks()));
            System.out.printf( "│   - Failed Chunks       : %-43s │%n", String.format("%d", metricsCollector.getFailedChunks()));
            System.out.println("└───────────────────────────────────────────────────────────────────────┘");
            System.out.println();
        } catch (Exception e) {
            log.error("Error during InfluxDB migration", e);
        } finally {
            InfluxDB db = this.influxDB;
            this.influxDB = null;
            if (db != null) {
                try {
                    db.close();
                } catch (Exception ignored) {}
            }
            if (metricsWriter != null) {
                try {
                    metricsWriter.close();
                } catch (Exception ignored) {}
            }
            try {
                executor.close();
            } catch (Exception ignored) {}
            log.info("Initiating graceful shutdown...");
            context.close();
        }
    }

    private void discoverAndInsertChunks(String measurement) {
        log.info("Discovering devices for measurement: {}", measurement);
        String deviceTag = migrationProps.getDeviceTag();
        String tagValueQuery = String.format("SHOW TAG VALUES FROM \"%s\" WITH KEY = \"%s\"", measurement, deviceTag);
        QueryResult tagValRs = influxDB.query(new Query(tagValueQuery, influxProps.getDatabase()));
        
        List<String> deviceIds = new ArrayList<>();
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
        
        int devicesPerChunk = Math.max(1, migrationProps.getDevicesPerChunk());
        
        // 按照固定 devicesPerChunk 将 M 个设备切分为独立设备组（解耦并发度，由 HTTP Chunked Streaming 控制流式防爆）
        List<List<String>> deviceGroups = new ArrayList<>();
        for (int i = 0; i < deviceIds.size(); i += devicesPerChunk) {
            int end = Math.min(i + devicesPerChunk, deviceIds.size());
            deviceGroups.add(new ArrayList<>(deviceIds.subList(i, end)));
        }
        
        List<MigrationChunk> batch = new ArrayList<>();
        int chunkDurationHours = migrationProps.getChunkDurationHours();
        
        for (List<String> group : deviceGroups) {
            String groupStr = String.join(",", group);
            LocalDateTime currentStart = globalStartTime;
            while (currentStart.isBefore(globalEndTime)) {
                LocalDateTime chunkEnd = currentStart.plusHours(chunkDurationHours);
                if (chunkEnd.isAfter(globalEndTime)) {
                    chunkEnd = globalEndTime;
                }
                
                MigrationChunk chunk = new MigrationChunk();
                chunk.setMeasurement(measurement);
                chunk.setDeviceId(groupStr);
                chunk.setStartTime(currentStart);
                chunk.setEndTime(chunkEnd);
                batch.add(chunk);
                
                currentStart = chunkEnd;
            }
        }
        
        if (!batch.isEmpty()) {
            checkpointRepository.batchInsertChunks(batch);
        }
        
        log.info("Successfully populated {} chunks ({} device groups of {} devices/group) for measurement {}", 
                batch.size(), deviceGroups.size(), devicesPerChunk, measurement);
    }

    private CompletableFuture<Void> executeChunkAsync(MigrationChunk chunk, AtomicInteger completedCount, int totalChunks, long phase2StartMs) {
        return CompletableFuture.runAsync(() -> {
            try {
                if (!running) return;
                
                Instant startInst = chunk.getStartTime().atZone(zoneId).toInstant();
                Instant endInst = chunk.getEndTime().atZone(zoneId).toInstant();
                
                String startStr = UTC_FORMATTER.format(startInst);
                String endStr = UTC_FORMATTER.format(endInst);
                
                String deviceTag = migrationProps.getDeviceTag();
                boolean isNarrow = migrationProps.isNarrowMeasurement(chunk.getMeasurement());
                int batchSize = lindormProps.getBatchSize();
                int queryChunkSize = influxProps.getQueryChunkSize();

                String[] devArray = chunk.getDeviceId().split(",");
                StringBuilder tagFilterStr = new StringBuilder("(");
                for (int i = 0; i < devArray.length; i++) {
                    if (i > 0) tagFilterStr.append(" OR ");
                    tagFilterStr.append("\"").append(deviceTag).append("\"='").append(escapeSqlString(devArray[i])).append("'");
                }
                tagFilterStr.append(")");
                
                String queryStr = String.format("SELECT * FROM \"%s\" WHERE %s AND time >= '%s' AND time < '%s'", 
                        chunk.getMeasurement(), tagFilterStr, startStr, endStr);
                Query query = new Query(queryStr, influxProps.getDatabase());
                AtomicInteger pointsWritten = new AtomicInteger(0);
                List<CompletableFuture<Void>> writeFutures = new ArrayList<>();
                
                maxConcurrentQueries.acquire();
                try {
                    StringBuilder payloadBuffer = new StringBuilder(64 * 1024);
                    AtomicInteger bufferedPoints = new AtomicInteger(0);
                    CompletableFuture<Void> queryFuture = new CompletableFuture<>();

                    influxDB.query(query, queryChunkSize, 
                        (cancellable, queryResult) -> {
                            if (queryResult != null && queryResult.getResults() != null) {
                                for (QueryResult.Result res : queryResult.getResults()) {
                                    if (res.getSeries() != null) {
                                        for (QueryResult.Series series : res.getSeries()) {
                                            String seriesDevId = null;
                                            if (series.getTags() != null && series.getTags().containsKey(deviceTag)) {
                                                seriesDevId = series.getTags().get(deviceTag);
                                            }
                                            if (seriesDevId == null) {
                                                seriesDevId = devArray[0];
                                            }
                                            String preEscapedDevId = escapeKey(seriesDevId);

                                            List<String> columns = series.getColumns();
                                            List<String> escapedColumns = new ArrayList<>(columns.size());
                                            for (String col : columns) {
                                                escapedColumns.add(escapeKey(col));
                                            }

                                            for (List<Object> values : series.getValues()) {
                                                int added;
                                                if (isNarrow) {
                                                    added = appendNarrowLineProtocol(payloadBuffer, preEscapedDevId, columns, values);
                                                } else {
                                                    added = appendLineProtocols(payloadBuffer, preEscapedDevId, columns, escapedColumns, values);
                                                }
                                                int totalBuffered = bufferedPoints.addAndGet(added);

                                                if (totalBuffered >= batchSize) {
                                                    String payload = payloadBuffer.toString();
                                                    payloadBuffer.setLength(0);
                                                    bufferedPoints.set(0);
                                                    CompletableFuture<Void> fut = metricsWriter.writePayloadAsync(payload, totalBuffered);
                                                    writeFutures.add(fut);
                                                    pointsWritten.addAndGet(totalBuffered);

                                                    // 流量反压 (Backpressure): 如果单切片在途 Lindorm HTTP 写入数积压超过 16 批，
                                                    // 阻塞当前 OkHttp 回调，等待 Lindorm 消费释放内存，防止拉爆 Heap
                                                    if (writeFutures.size() > 16) {
                                                        writeFutures.removeIf(CompletableFuture::isDone);
                                                        if (writeFutures.size() > 16) {
                                                            try {
                                                                writeFutures.get(0).join();
                                                            } catch (Exception ignored) {}
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        },
                        () -> queryFuture.complete(null),
                        throwable -> queryFuture.completeExceptionally(throwable)
                    );

                    // 阻塞当前虚拟线程，直到 InfluxDB 该分片流式响应完全接收并完成
                    queryFuture.get();

                    if (payloadBuffer.length() > 0) {
                        int count = bufferedPoints.get();
                        String payload = payloadBuffer.toString();
                        payloadBuffer.setLength(0);
                        bufferedPoints.set(0);
                        writeFutures.add(metricsWriter.writePayloadAsync(payload, count));
                        pointsWritten.addAndGet(count);
                    }

                    if (!writeFutures.isEmpty()) {
                        CompletableFuture.allOf(writeFutures.toArray(new CompletableFuture[0])).join();
                    }

                    int totalPts = pointsWritten.get();
                    if (totalPts == 0) {
                        checkpointRepository.markChunkEmpty(chunk.getId());
                        metricsCollector.recordEmptyChunk();
                    } else {
                        checkpointRepository.markChunkCompleted(chunk.getId());
                        metricsCollector.recordCompletedChunk();
                    }

                    int done = completedCount.incrementAndGet();
                    long elapsedMs = System.currentTimeMillis() - phase2StartMs;
                    double pct = (done * 100.0) / totalChunks;
                    double rate = metricsCollector.getPointsPerSec(elapsedMs);
                    double mbSec = metricsCollector.getMbPerSec(elapsedMs);
                    String pctStr = String.format("%.1f%%", pct);
                    String rateStr = String.format("%,.0f", rate);
                    String mbSecStr = String.format("%.2f", mbSec);
                    String eta = metricsCollector.getFormattedETA(elapsedMs);

                    log.info("[PROGRESS] {} | Chunk #{} Completed! Pts: {} | Completed: {}/{} (Empty: {}, Fail: {}) | Rate: {} pts/s ({} MB/s) | ETA: {}", 
                            pctStr, chunk.getId(), totalPts, done, totalChunks, 
                            metricsCollector.getEmptyChunks(), metricsCollector.getFailedChunks(),
                            rateStr, mbSecStr, eta);

                } finally {
                    maxConcurrentQueries.release();
                }
                        
            } catch (Exception e) {
                log.error("Chunk FAILED #{} {} ({}->{})", chunk.getId(), chunk.getMeasurement(), chunk.getStartTime(), chunk.getEndTime(), e);
                checkpointRepository.markChunkFailed(chunk.getId());
                metricsCollector.recordFailedChunk();
                completedCount.incrementAndGet();
            }
        }, executor);
    }

    private String escapeSqlString(String val) {
        return val.replace("'", "\\'");
    }

    private String formatTime(Object val) {
        if (val == null) return null;
        if (val instanceof Double) {
            return String.format("%.0f", (Double) val);
        } else if (val instanceof Number) {
            return String.valueOf(((Number) val).longValue());
        } else {
            String str = val.toString();
            try {
                Instant instant = parseTime(str);
                long nanos = instant.getEpochSecond() * 1_000_000_000L + instant.getNano();
                return String.valueOf(nanos);
            } catch (Exception e) {
                return str;
            }
        }
    }

    private int appendNarrowLineProtocol(StringBuilder sb, String preEscapedDevId, List<String> columns, List<Object> values) {
        String timeStr = null;
        String codeVal = null;
        Object valVal = null;

        for (int i = 0; i < columns.size(); i++) {
            String col = columns.get(i);
            Object val = values.get(i);
            
            if (val == null) continue;
            
            if ("time".equals(col)) {
                timeStr = formatTime(val);
            } else if ("code".equals(col)) {
                codeVal = escapeKey(val.toString());
            } else if ("value".equals(col)) {
                valVal = val;
            }
        }
        
        if (codeVal == null || valVal == null) {
            return 0;
        }

        String targetTable = lindormProps.getTable();
        sb.append(targetTable).append(",id=").append(preEscapedDevId)
          .append(",metric=").append(codeVal).append(" ");
          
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
        sb.append("\n");
        return 1;
    }

    private int appendLineProtocols(StringBuilder sb, String preEscapedDevId, List<String> columns, List<String> escapedColumns, List<Object> values) {
        String timeStr = null;
        int timeIdx = columns.indexOf("time");
        if (timeIdx >= 0 && timeIdx < values.size() && values.get(timeIdx) != null) {
            timeStr = formatTime(values.get(timeIdx));
        }
        
        String targetTable = lindormProps.getTable();
        String deviceTag = migrationProps.getDeviceTag();
        String commonTags = ",id=" + preEscapedDevId;
        int added = 0;
        
        for (int i = 0; i < columns.size(); i++) {
            if (i == timeIdx) continue;
            String col = columns.get(i);
            if (deviceTag.equals(col)) continue; 

            Object val = values.get(i);
            if (val == null) continue;
            
            String escapedCol = escapedColumns.get(i);
            
            sb.append(targetTable).append(commonTags)
              .append(",metric=").append(escapedCol).append(" ");
              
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
            sb.append("\n");
            added++;
        }
        
        return added;
    }

    private String escapeKey(String key) {
        if (key == null) return "null";
        return key.replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ");
    }
    
    private String escapeString(String s) {
        return s.replace("\"", "\\\"");
    }
}
