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
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/**
 * 负责任务的动态切分与状态持久化管理。
 */
@Service
public class ChunkManager {

    private static final Logger log = LoggerFactory.getLogger(ChunkManager.class);
    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final AppProperties.Migration config;
    private final ChunkRepository repository;
    private final InfluxQueryService influxQueryService;

    public ChunkManager(AppProperties appProperties,
                        ChunkRepository repository,
                        InfluxQueryService influxQueryService) {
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
                config.getDeviceTag(),
                config.getNarrowMeasurements()
        );
        log.info("Discovered {} measurements matching pattern '{}'", metas.size(), config.getMeasurements());

        LocalDateTime globalStart = LocalDateTime.parse(config.getStartTime(), FMT);
        LocalDateTime globalEnd = LocalDateTime.parse(config.getEndTime(), FMT);

        int totalGenerated = 0;
        List<MigrationChunk> batchList = new ArrayList<>();
        
        // 4. 对每个 Measurement 执行动态切片 (Dynamic Chunk Partitioning)
        for (MeasurementMeta meta : metas) {
            long C = meta.getComplexity();
            
            // 动态计算该表的最佳设备分组大小和时间跨度
            int devicesPerChunk = calculateDevicesPerChunk(C);
            int hoursPerChunk = calculateHoursPerChunk(C);
            
            // 动态计算 InfluxDB 读取时的 chunk_size
            int queryChunkSize = calculateQueryChunkSize(meta.getFieldCount());
            
            log.info("Measurement: {}, Complexity: {} -> Split plan: {} devices/chunk, {} hours/chunk, query_chunk_size: {}",
                    meta.getMeasurement(), C, devicesPerChunk, hoursPerChunk, queryChunkSize);

            List<String> devices = meta.getDeviceIds();
            for (int i = 0; i < devices.size(); i += devicesPerChunk) {
                // 构建设备分组：device1,device2...
                int endIdx = Math.min(i + devicesPerChunk, devices.size());
                String deviceGroup = String.join(",", devices.subList(i, endIdx));
                
                // 时间切片
                LocalDateTime currentStart = globalStart;
                while (currentStart.isBefore(globalEnd)) {
                    LocalDateTime currentEnd = currentStart.plusHours(hoursPerChunk);
                    if (currentEnd.isAfter(globalEnd)) {
                        currentEnd = globalEnd;
                    }
                    
                    MigrationChunk chunk = new MigrationChunk(
                            meta.getMeasurement(), deviceGroup, currentStart, currentEnd, queryChunkSize
                    );
                    
                    batchList.add(chunk);
                    totalGenerated++;
                    
                    // 积攒到 5000 条批量写入一次
                    if (batchList.size() >= 5000) {
                        repository.batchInsertIgnore(batchList);
                        batchList.clear();
                    }
                    
                    currentStart = currentEnd;
                }
            }
        }
        
        // 处理最后一批尾部数据
        if (!batchList.isEmpty()) {
            repository.batchInsertIgnore(batchList);
            batchList.clear();
        }
        log.info("Successfully populated/verified total {} chunk tasks in MySQL.", totalGenerated);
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
        return repository.markAsProcessing(id);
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
        // 在 InfluxQueryService 之前在这里直接计算并持久化到 chunk
        return Math.max(100, Math.min(100000 / Math.max(1, fieldCount), config.getQueueCapacity() * 100)); // 使用合理的默认上限
    }
}
