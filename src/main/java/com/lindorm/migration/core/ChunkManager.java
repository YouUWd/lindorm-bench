package com.lindorm.migration.core;

import com.lindorm.migration.config.AppProperties;
import com.lindorm.migration.model.MeasurementMeta;
import com.lindorm.migration.model.MigrationChunk;
import com.lindorm.migration.repository.ChunkRepository;
import com.lindorm.migration.producer.InfluxQueryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 负责任务的动态切分与状态持久化管理。
 */
@Service
public class ChunkManager {

    private static final Logger log = LoggerFactory.getLogger(ChunkManager.class);
    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final AppProperties appProperties;
    private final AppProperties.Migration config;
    private final ChunkRepository repository;
    private final InfluxQueryService influxQueryService;

    // 缓存 Measurement 元数据列表（如 FieldTypes 等）
    private final Map<String, MeasurementMeta> metaMap = new ConcurrentHashMap<>();

    public ChunkManager(AppProperties appProperties,
                        ChunkRepository repository,
                        InfluxQueryService influxQueryService) {
        this.appProperties = appProperties;
        this.config = appProperties.getMigration();
        this.repository = repository;
        this.influxQueryService = influxQueryService;
    }

    /**
     * 系统启动时调用：自动建表，重置处于 PROCESSING 的脏数据，
     * 并扫描 InfluxDB 生成动态切片任务落盘 MySQL。
     */
    public void initializeTasks() {
        log.info("Initializing ChunkManager...");
        // 1. 初始化表
        repository.initTable();
        

        // 2. 宕机恢复：重置 PROCESSING -> PENDING
        int resetCount = repository.resetProcessingToPending();
        log.info("Reset {} chunk(s) from PROCESSING to PENDING (Crash Recovery)", resetCount);

        // 3. 扫描 Measurement 元数据
        List<MeasurementMeta> metas = influxQueryService.getMeasurementMetas(
                config.getMeasurements(),
                config.getDeviceTag()
        );
        for (MeasurementMeta meta : metas) {
            metaMap.put(meta.getMeasurement(), meta);
        }
        log.info("Discovered {} measurements matching pattern '{}'", metas.size(), config.getMeasurements());

        LocalDateTime globalStart = LocalDateTime.parse(config.getStartTime(), FMT);
        LocalDateTime globalEnd = LocalDateTime.parse(config.getEndTime(), FMT);

        DateTimeFormatter utcFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'");
        ZoneId tz = ZoneId.of(config.getTimezone());
        String isoStart = globalStart.atZone(tz).withZoneSameInstant(ZoneId.of("UTC")).format(utcFormatter);
        String isoEnd = globalEnd.atZone(tz).withZoneSameInstant(ZoneId.of("UTC")).format(utcFormatter);

        int totalCandidateChunks = 0;
        int totalGenerated = 0;
        int totalDeviceGroups = 0;
        int prunedChunks = 0;
        List<MigrationChunk> batchList = new ArrayList<>();
        
        // 4. 按设备组构建全局探针任务：利用 GROUP BY time(1h/6h) 仅需 1 条 HTTP 查询即可拿到该设备组整个时间范围内所有 100% 准确的活跃 Chunk
        record DeviceGroupProbeTask(MeasurementMeta meta, List<String> subDevices, int hoursPerChunk, int queryChunkSize, String firstField) {}
        List<DeviceGroupProbeTask> groupTasks = new ArrayList<>();

        for (MeasurementMeta meta : metas) {
            long C = meta.getComplexity();
            int devicesPerChunk = calculateDevicesPerChunk(C);
            int hoursPerChunk = calculateHoursPerChunk(C);
            int queryChunkSize = calculateQueryChunkSize(meta.getFieldCount());
            String firstField = meta.getFieldTypes().isEmpty() ? null : meta.getFieldTypes().keySet().iterator().next();

            List<String> devices = meta.getDeviceIds();
            for (int i = 0; i < devices.size(); i += devicesPerChunk) {
                int endIdx = Math.min(i + devicesPerChunk, devices.size());
                List<String> subDevices = devices.subList(i, endIdx);
                totalDeviceGroups++;
                groupTasks.add(new DeviceGroupProbeTask(meta, subDevices, hoursPerChunk, queryChunkSize, firstField));
            }
        }

        log.info("Starting Per-Chunk GROUP BY Probing for {} device-groups across {} measurements...",
                groupTasks.size(), metas.size());

        int probeConcurrency = Math.min(8, config.getConcurrentProducers());
        Semaphore probeSemaphore = new Semaphore(probeConcurrency);
        List<MigrationChunk> validChunksList = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger candidateCounter = new AtomicInteger(0);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (DeviceGroupProbeTask task : groupTasks) {
                futures.add(CompletableFuture.runAsync(() -> {
                    try {
                        probeSemaphore.acquire();
                        Set<Long> activeTimestamps = influxQueryService.getActiveChunkTimeBuckets(
                                task.meta().getMeasurement(), config.getDeviceTag(), task.subDevices(),
                                task.firstField(), task.hoursPerChunk(), isoStart, isoEnd
                        );

                        String deviceGroup = String.join(",", task.subDevices());
                        LocalDateTime currentStart = globalStart;
                        while (currentStart.isBefore(globalEnd)) {
                            LocalDateTime currentEnd = currentStart.plusHours(task.hoursPerChunk());
                            if (currentEnd.isAfter(globalEnd)) {
                                currentEnd = globalEnd;
                            }
                            candidateCounter.incrementAndGet();

                            long sliceStartMs = currentStart.atZone(tz).toInstant().toEpochMilli();
                            long sliceEndMs = currentEnd.atZone(tz).toInstant().toEpochMilli();
                            // 校验 InfluxDB 返回的活跃时间桶中是否有落入当前 Chunk 时间范围内的点
                            boolean hasActiveData = activeTimestamps.stream()
                                    .anyMatch(ts -> ts >= sliceStartMs && ts < sliceEndMs);
                            if (hasActiveData) {
                                validChunksList.add(new MigrationChunk(
                                        task.meta().getMeasurement(), deviceGroup, currentStart, currentEnd, task.queryChunkSize()
                                ));
                            }

                            currentStart = currentEnd;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        probeSemaphore.release();
                    }
                }, executor));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        }

        // 5. 将严格验证通过的有效 Chunk 批量落盘 MySQL
        totalCandidateChunks = candidateCounter.get();
        totalGenerated = validChunksList.size();
        prunedChunks = totalCandidateChunks - totalGenerated;

        for (MigrationChunk chunk : validChunksList) {
            batchList.add(chunk);
            if (batchList.size() >= 5000) {
                repository.batchInsertIgnore(batchList);
                batchList.clear();
            }
        }

        if (!batchList.isEmpty()) {
            repository.batchInsertIgnore(batchList);
            batchList.clear();
        }

        log.info("======================= Chunk Allocation Global Summary =======================");
        log.info("Total Device Groups Scanned  : {}", totalDeviceGroups);
        log.info("Total Candidate Chunks Probed: {}", totalCandidateChunks);
        log.info("Valid Chunks Written to MySQL: {}", totalGenerated);
        log.info("Pruned Empty Chunks (Ignored): {}", prunedChunks);
        log.info("================================================================================");
    }

    /**
     * 获取指定数量的待处理任务。
     */
    public List<MigrationChunk> pollPendingTasks(int limit) {
        return repository.findPendingOrFailedChunks(limit, config.getMaxRetryCount());
    }

    public boolean isAllTasksFinished() {
        Integer count = repository.getJdbcTemplate().queryForObject(
                "SELECT COUNT(*) FROM migration_chunks WHERE status IN ('PENDING', 'PROCESSING') OR (status = 'FAILED' AND retry_count < ?)", 
                Integer.class, config.getMaxRetryCount());
        return count != null && count == 0;
    }

    /**
     * 将任务标记为正在处理。利用数据库乐观锁，返回 true 表示抢占成功。
     */
    public boolean lockTask(Long id) {
        return repository.markAsProcessing(id, config.getMaxRetryCount());
    }

    public void completeTask(Long id, long rowCount) {
        repository.markAsCompleted(id, rowCount);
    }

    public void failTask(Long id, String error, int currentRetry) {
        repository.markAsFailed(id, error, currentRetry, config.getMaxRetryCount());
    }
    
    public void rollbackTask(Long id) {
        repository.rollbackToPending(id);
    }

    public Map<String, String> getFieldTypes(String measurement) {
        MeasurementMeta meta = metaMap.get(measurement);
        return meta != null ? meta.getFieldTypes() : Collections.emptyMap();
    }

    // ─────────────────────────────────────────────────────────────────
    // 动态切分算法
    // ─────────────────────────────────────────────────────────────────

    private int calculateDevicesPerChunk(long complexity) {
        if (complexity > config.getComplexityBaseline() * 2) {
            return config.getMinDevicesPerChunk(); // C 极大，最保守的单设备查
        } else if (complexity < config.getComplexityBaseline() / 2) {
            return config.getMaxDevicesPerChunk(); // C 极小，最大放宽
        }
        return config.getDefaultDevicesPerChunk();
    }

    private int calculateHoursPerChunk(long complexity) {
        if (complexity > config.getComplexityBaseline() * 2) {
            return config.getMinChunkDurationHours(); // 缩小时间窗口
        } else if (complexity < config.getComplexityBaseline() / 2) {
            return config.getMaxChunkDurationHours(); // 放宽时间窗口
        }
        return config.getDefaultChunkDurationHours();
    }
    
    private int calculateQueryChunkSize(int fieldCount) {
        // 动态计算 chunk_size：假设单次返回最多容纳 100,000 个数据点（行数 * field数）
        // 解耦 queueCapacity，上限严格参考 influxdb.query-chunk-size 配置
        int calculated = 100000 / Math.max(1, fieldCount);
        return Math.max(100, Math.min(calculated, appProperties.getInfluxdb().getQueryChunkSize()));
    }
}
