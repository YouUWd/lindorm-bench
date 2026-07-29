package com.lindorm.migration.core;

import com.lindorm.migration.config.AppProperties;
import com.lindorm.migration.model.MigrationChunk;
import com.lindorm.migration.model.WriteBatch;
import com.lindorm.migration.monitor.MigrationMonitor;
import com.lindorm.migration.producer.InfluxQueryService;
import com.lindorm.migration.producer.LineProtocolConverter;
import com.lindorm.migration.consumer.LindormWriteService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.boot.SpringApplication;
import org.springframework.stereotype.Service;

import jakarta.annotation.PreDestroy;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 迁移编排器：统领生产者与消费者的流转。
 */
@Service
public class MigrationOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(MigrationOrchestrator.class);
    
    // InfluxDB 查询需要 UTC 格式时间戳
    private static final DateTimeFormatter INFLUX_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'");

    private final AppProperties config;
    private final ChunkManager chunkManager;
    private final InfluxQueryService influxQueryService;
    private final LineProtocolConverter lineProtocolConverter;
    private final LindormWriteService lindormWriteService;

    // 虚拟线程池
    private final ExecutorService executorService;
    
    // 并发控制
    private final Semaphore producerSemaphore;
    private final Semaphore consumerSemaphore;
    
    // 数据传输队列
    private final BlockingQueue<WriteBatch> queue;
    
    private final AtomicBoolean running = new AtomicBoolean(true);
    private Thread masterThread;
    
    private final ApplicationContext applicationContext;

    public MigrationOrchestrator(AppProperties config,
                                 ChunkManager chunkManager,
                                 InfluxQueryService influxQueryService,
                                 LineProtocolConverter lineProtocolConverter,
                                 LindormWriteService lindormWriteService,
                                 MigrationMonitor monitor,
                                 ApplicationContext applicationContext) {
        this.config = config;
        this.chunkManager = chunkManager;
        this.influxQueryService = influxQueryService;
        this.lineProtocolConverter = lineProtocolConverter;
        this.lindormWriteService = lindormWriteService;
        this.applicationContext = applicationContext;

        this.executorService = Executors.newVirtualThreadPerTaskExecutor();
        this.producerSemaphore = new Semaphore(config.getMigration().getConcurrentProducers());
        this.consumerSemaphore = new Semaphore(config.getMigration().getConcurrentConsumers());
        this.queue = new LinkedBlockingQueue<>(config.getMigration().getQueueCapacity());

        monitor.registerQueue(this.queue);
    }

    /**
     * 启动主控循环，不断从 MySQL 拉取待执行的 Chunk 分发给 Producer。
     */
    public void start() {
        masterThread = new Thread(this::runMasterLoop, "Migration-Master");
        masterThread.start();
        
        // 启动若干个消费虚拟线程常驻拉取队列
        for (int i = 0; i < config.getMigration().getConcurrentConsumers(); i++) {
            executorService.submit(this::runConsumerLoop);
        }
    }

    private void runMasterLoop() {
        log.info("Migration Master started.");
        while (running.get()) {
            try {
                // 批量拉取
                List<MigrationChunk> chunks = chunkManager.pollPendingTasks(config.getMigration().getConcurrentProducers());
                if (chunks.isEmpty()) {
                    if (chunkManager.isAllTasksFinished()) {
                        log.info("ALL MIGRATION TASKS COMPLETED. Exiting application...");
                        // Trigger async shutdown to allow current loop to break cleanly
                        new Thread(() -> SpringApplication.exit(applicationContext, () -> 0)).start();
                        break;
                    }
                    Thread.sleep(5000); // 没有任务时休息一下
                    continue;
                }
                
                for (MigrationChunk chunk : chunks) {
                    if (!running.get()) break;
                    
                    // 先获取执行许可，获取成功后再抢占锁定数据库任务，防止乱锁脏数据
                    producerSemaphore.acquire();
                    if (chunkManager.lockTask(chunk.getId())) {
                        executorService.submit(() -> processChunk(chunk));
                    } else {
                        producerSemaphore.release();
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Master loop error", e);
                try { Thread.sleep(5000); } catch (InterruptedException ignore) {}
            }
        }
        log.info("Migration Master stopped.");
    }

    /**
     * 生产端逻辑 (执行单个 Chunk 任务)
     */
    private void processChunk(MigrationChunk chunk) {
        try {
            log.debug("Processing chunk [{}] for measurement {} devices {}", 
                     chunk.getId(), chunk.getMeasurement(), chunk.getDeviceId());
                     
            ZoneId zoneId = ZoneId.of(config.getMigration().getTimezone());
            String startTimeUtc = ZonedDateTime.of(chunk.getStartTime(), zoneId)
                                               .withZoneSameInstant(ZoneId.of("UTC"))
                                               .format(INFLUX_FMT);
            String endTimeUtc = ZonedDateTime.of(chunk.getEndTime(), zoneId)
                                             .withZoneSameInstant(ZoneId.of("UTC"))
                                             .format(INFLUX_FMT);
            
            // 构建设备查询条件：对于 InfluxDB，使用 OR 才能完美命中 Tag 倒排索引
            // 正则表达式 (=~ /.../) 可能会导致全表或全量序列扫描，极其缓慢
            String[] devices = chunk.getDeviceId().split(",");
            StringBuilder deviceCond = new StringBuilder("(");
            for (int i = 0; i < devices.length; i++) {
                deviceCond.append(config.getMigration().getDeviceTag()).append(" = '").append(devices[i]).append("'");
                if (i < devices.length - 1) {
                    deviceCond.append(" OR ");
                }
            }
            deviceCond.append(")");
            
            String sql = String.format("SELECT * FROM \"%s\" WHERE %s AND time >= '%s' AND time < '%s'",
                    chunk.getMeasurement(), deviceCond.toString(), startTimeUtc, endTimeUtc);
            
            boolean isNarrow = isNarrowMeasurement(chunk.getMeasurement());
            List<CompletableFuture<Void>> batchFutures = new ArrayList<>();
            
            // 记录解析行数
            long[] parsedRows = new long[1];
            
            // 1. InfluxDB 提取与解析入队
            influxQueryService.queryCsvStream(sql, chunk.getQueryChunkSize(), is -> {
                try {
                    parsedRows[0] = lineProtocolConverter.convertAndEnqueue(
                            is, chunk.getId(), isNarrow, queue, batchFutures);
                } catch (Exception e) {
                    throw new RuntimeException("Convert stream failed", e);
                }
            });
            
            // 2. InfluxDB 提取已完成，立刻释放信号量，允许下一个 Producer 线程预读 InfluxDB 数据！
            producerSemaphore.release();
            
            // 3. 异步监听 Lindorm 消费端写入结果
            if (batchFutures.isEmpty()) {
                chunkManager.completeTask(chunk.getId(), 0);
                log.info("Chunk [{}] completed (Empty data).", chunk.getId());
            } else {
                CompletableFuture.allOf(batchFutures.toArray(new CompletableFuture[0]))
                    .thenRun(() -> {
                        chunkManager.completeTask(chunk.getId(), parsedRows[0]);
                        log.info("Chunk [{}] completed successfully. Rows: {}", chunk.getId(), parsedRows[0]);
                    })
                    .exceptionally(ex -> {
                        log.error("Failed to process chunk [{}]", chunk.getId(), ex);
                        chunkManager.failTask(chunk.getId(), ex.getMessage(), chunk.getRetryCount());
                        return null;
                    });
            }
            
        } catch (Exception e) {
            log.error("Failed to process chunk [{}]", chunk.getId(), e);
            chunkManager.failTask(chunk.getId(), e.getMessage(), chunk.getRetryCount());
            producerSemaphore.release();
        }
    }
    
    private boolean isNarrowMeasurement(String measurement) {
        String narrowStrs = config.getMigration().getNarrowMeasurements();
        if (narrowStrs == null || narrowStrs.isEmpty()) return false;
        
        return Arrays.stream(narrowStrs.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(s -> s.replace("*", ".*"))
                .anyMatch(measurement::matches);
    }

    /**
     * 消费端逻辑 (常驻拉取队列，写入 Lindorm)
     */
    private void runConsumerLoop() {
        long maxBatchBytes = config.getLindorm().getTsdb().getMaxBatchBytes();
        List<WriteBatch> batchList = new ArrayList<>();

        while (true) {
            try {
                // 1. 阻塞获取第一个 WriteBatch (1秒超时，用于感知关机信号)
                WriteBatch firstBatch = queue.poll(1, TimeUnit.SECONDS);
                if (firstBatch == null) {
                    if (!running.get() && queue.isEmpty()) {
                        break;
                    }
                    continue;
                }
                
                if (firstBatch.isPoison()) {
                    queue.put(firstBatch);
                    break;
                }

                batchList.clear();
                batchList.add(firstBatch);
                long currentBytes = firstBatch.getData().length;

                // 2. 动态攒包：在 5ms 窗口内连续抓取后续 Batch，直到累计达到 maxBatchBytes (1.5MB~3MB)
                while (currentBytes < maxBatchBytes) {
                    WriteBatch nextBatch = queue.poll(5, TimeUnit.MILLISECONDS);
                    if (nextBatch == null) {
                        break; // 队列暂时空了，立即打包发送已揽收的数据
                    }
                    if (nextBatch.isPoison()) {
                        queue.put(nextBatch);
                        break;
                    }
                    batchList.add(nextBatch);
                    currentBytes += nextBatch.getData().length;
                }

                // 3. 信号量限制向 Lindorm 发送请求的并发数
                consumerSemaphore.acquire();
                try {
                    lindormWriteService.writeBatchesAggregated(batchList);
                } finally {
                    consumerSemaphore.release();
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /**
     * 优雅停机处理
     */
    @PreDestroy
    public void shutdown() {
        log.info("Shutting down gracefully...");
        running.set(false);
        if (masterThread != null) {
            masterThread.interrupt();
        }
        
        try {
            // 注入毒丸，通知消费者停止
            queue.put(WriteBatch.poisonPill());
        } catch (InterruptedException ignore) {}
        
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(30, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            executorService.shutdownNow();
        }
        log.info("Shutdown complete.");
    }
}
