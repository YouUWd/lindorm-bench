package com.lindorm.migration.monitor;

import com.lindorm.migration.config.AppProperties;
import com.lindorm.migration.model.WriteBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 迁移监控器：统计 MySQL 中的 Chunk 状态和已迁移行数，定时在控制台输出进度。
 */
@Component
public class MigrationMonitor {

    private static final Logger log = LoggerFactory.getLogger(MigrationMonitor.class);
    
    private final AppProperties config;
    private final JdbcTemplate jdbcTemplate;
    private final ScheduledExecutorService scheduler;
    private BlockingQueue<WriteBatch> queue;
    
    private long lastProdPoints = 0;
    private long lastConsPoints = 0;
    private long lastSecMillis = System.currentTimeMillis();

    private long lastTotalRows = 0;
    private long lastTimeMillis = System.currentTimeMillis();

    public MigrationMonitor(AppProperties config, JdbcTemplate jdbcTemplate) {
        this.config = config;
        this.jdbcTemplate = jdbcTemplate;
        this.scheduler = Executors.newScheduledThreadPool(2, r -> new Thread(r, "Monitor-Thread"));
    }

    public void registerQueue(BlockingQueue<WriteBatch> queue) {
        this.queue = queue;
    }

    public void start() {
        // 每秒异步独立打印 Producer/Consumer 实时速率与瓶颈自动诊断
        scheduler.scheduleAtFixedRate(this::reportSecHeartbeat, 1, 1, TimeUnit.SECONDS);

        int interval = config.getMigration().getProgressIntervalSeconds();
        if (interval > 0) {
            scheduler.scheduleAtFixedRate(this::reportProgress, interval, interval, TimeUnit.SECONDS);
        }
    }

    @PreDestroy
    public void stop() {
        scheduler.shutdownNow();
    }

    private void reportSecHeartbeat() {
        try {
            long now = System.currentTimeMillis();
            long prodNow = MigrationMetrics.PRODUCER_POINTS.sum();
            long consNow = MigrationMetrics.CONSUMER_POINTS.sum();

            long prodDelta = prodNow - lastProdPoints;
            long consDelta = consNow - lastConsPoints;
            double secondsPassed = (now - lastSecMillis) / 1000.0;

            if (secondsPassed <= 0) return;

            double prodSpeed = prodDelta / secondsPassed;
            double consSpeed = consDelta / secondsPassed;

            int qSize = queue != null ? queue.size() : 0;
            int qCap = config.getMigration().getQueueCapacity();
            double qRatio = qCap > 0 ? (double) qSize / qCap * 100.0 : 0;

            String bottleneck;
            if (qRatio >= 70.0) {
                bottleneck = "CONSUMER (Lindorm Write)";
            } else if (qRatio <= 20.0 && prodSpeed < consSpeed) {
                bottleneck = "PRODUCER (InfluxDB Read)";
            } else {
                bottleneck = "BALANCED (Pipe Flowing)";
            }

            log.info(String.format("[1s-METRICS] [PRODUCER: %,.0f pts/s] | [CONSUMER: %,.0f pts/s] | Queue: [%d/%d] %.1f%% | Bottleneck: %s",
                    prodSpeed, consSpeed, qSize, qCap, qRatio, bottleneck));

            lastProdPoints = prodNow;
            lastConsPoints = consNow;
            lastSecMillis = now;
        } catch (Exception e) {
            log.debug("Heartbeat report error", e);
        }
    }

    private void reportProgress() {
        try {
            // 获取各状态分布
            List<Map<String, Object>> statusStats = jdbcTemplate.queryForList(
                    "SELECT status, COUNT(*) as cnt, SUM(row_count) as total_rows FROM migration_chunks GROUP BY status"
            );
            
            long totalChunks = 0;
            long completedChunks = 0;
            long failedChunks = 0;
            long pendingChunks = 0;
            long processingChunks = 0;
            long deadChunks = 0;
            long totalRows = 0;
            
            for (Map<String, Object> stat : statusStats) {
                String status = (String) stat.get("status");
                long count = ((Number) stat.get("cnt")).longValue();
                long rows = stat.get("total_rows") != null ? ((Number) stat.get("total_rows")).longValue() : 0;
                
                totalChunks += count;
                totalRows += rows;
                
                switch (status) {
                    case "COMPLETED" -> completedChunks = count;
                    case "PENDING" -> pendingChunks = count;
                    case "PROCESSING" -> processingChunks = count;
                    case "FAILED" -> failedChunks = count;
                    case "DEAD" -> deadChunks = count;
                }
            }
            
            if (totalChunks == 0) {
                log.info("No chunks generated. Waiting for tasks...");
                return;
            }
            
            double progress = (double) completedChunks / totalChunks * 100.0;
            
            long now = System.currentTimeMillis();
            double secondsPassed = (now - lastTimeMillis) / 1000.0;
            long rowsDelta = totalRows - lastTotalRows;
            
            double qps = secondsPassed > 0 ? rowsDelta / secondsPassed : 0;
            
            log.info(String.format("PROGRESS: [%.2f%%] (Done:%,d, Pend:%,d, Run:%,d, Fail:%,d, Dead:%,d) | Rows: %,d | Speed: %,.0f pts/s",
                    progress, completedChunks, pendingChunks, processingChunks, failedChunks, deadChunks, totalRows, qps));
                    
            lastTotalRows = totalRows;
            lastTimeMillis = now;
            
        } catch (Exception e) {
            log.error("Error reporting progress", e);
        }
    }
}
