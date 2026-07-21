package com.lindorm.bench.writer;

import com.lindorm.bench.spi.StateChangeLogger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import jakarta.annotation.PreDestroy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

@Component
public class MysqlStateChangeLogger implements StateChangeLogger {

    private static final Logger log = LoggerFactory.getLogger(MysqlStateChangeLogger.class);
    private final JdbcTemplate jdbcTemplate;
    private final BlockingQueue<StateLogEntry> queue;
    private final Thread workerThread;
    
    private final String writerType;
    private volatile boolean running = true;
    private static final int BATCH_SIZE = 500;

    public MysqlStateChangeLogger(JdbcTemplate jdbcTemplate, 
                                  @org.springframework.beans.factory.annotation.Value("${app.lindorm.tsdb.writer-type:}") String writerType) {
        this.jdbcTemplate = jdbcTemplate;
        this.writerType = writerType;
        this.queue = new LinkedBlockingQueue<>(100000);
        
        if ("dry-run".equalsIgnoreCase(writerType)) {
            this.workerThread = null;
            log.info("Dry-run mode detected. MysqlStateChangeLogger is running in NO-OP mode (no MySQL writes).");
            return;
        }
        
        // Initialize schema
        try {
            jdbcTemplate.execute("CREATE TABLE IF NOT EXISTS device_status_log (" +
                    "id BIGINT AUTO_INCREMENT PRIMARY KEY, " +
                    "device_id VARCHAR(64) NOT NULL, " +
                    "state_key VARCHAR(128) NOT NULL, " +
                    "state_value TEXT, " +
                    "event_time BIGINT NOT NULL, " +
                    "INDEX idx_device (device_id)" +
                    ")");
            
            jdbcTemplate.execute("CREATE TABLE IF NOT EXISTS field_routing_rules (" +
                    "field_name VARCHAR(100) PRIMARY KEY, " +
                    "target_destination VARCHAR(20) NOT NULL, " +
                    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, " +
                    "updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP" +
                    ")");
                    
            jdbcTemplate.execute("CREATE TABLE IF NOT EXISTS salvage_rules (" +
                    "id INT AUTO_INCREMENT PRIMARY KEY, " +
                    "rule_name VARCHAR(100) NOT NULL, " +
                    "target_keyword VARCHAR(100) NOT NULL, " +
                    "search_pattern VARCHAR(255) NOT NULL, " +
                    "replace_pattern VARCHAR(255) NOT NULL, " +
                    "is_regex BOOLEAN NOT NULL DEFAULT TRUE, " +
                    "enabled BOOLEAN NOT NULL DEFAULT TRUE, " +
                    "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, " +
                    "updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP" +
                    ")");

            // Insert default salvage rules
            jdbcTemplate.execute("INSERT IGNORE INTO salvage_rules (id, rule_name, target_keyword, search_pattern, replace_pattern, is_regex, enabled) " +
                    "VALUES (1, 'Replace ]A[ with ],[', ']A[', ']A[', '],[', false, true)");
            jdbcTemplate.execute("INSERT IGNORE INTO salvage_rules (id, rule_name, target_keyword, search_pattern, replace_pattern, is_regex, enabled) " +
                    "VALUES (2, 'Replace negative A decimal with comma', 'A', '([\\\\d\\\\.-]+)A([\\\\d\\\\.-]+)', '$1,$2', true, true)");
            jdbcTemplate.execute("INSERT IGNORE INTO salvage_rules (id, rule_name, target_keyword, search_pattern, replace_pattern, is_regex, enabled) " +
                    "VALUES (3, 'Add quotes to pn values', 'pn:', 'pn:([^\"\\',\\\\}]+)', 'pn:\"$1\"', true, true)");

            log.info("Initialized MySQL tables: device_status_log, field_routing_rules, salvage_rules");
        } catch (Exception e) {
            log.error("Failed to initialize MySQL schema", e);
        }

        this.workerThread = Thread.ofVirtual().name("MysqlWriterThread").start(this::processQueue);
    }

    @Override
    public void logStateChanges(String deviceId, long timestamp, Map<String, Object> changedStates) {
        if ("dry-run".equalsIgnoreCase(writerType) || changedStates == null || changedStates.isEmpty()) {
            return;
        }

        for (Map.Entry<String, Object> entry : changedStates.entrySet()) {
            StateLogEntry logEntry = new StateLogEntry(deviceId, timestamp, entry.getKey(), 
                    entry.getValue() != null ? entry.getValue().toString() : null);
            try {
                // Use put() to apply backpressure. This will BLOCK the parsing/reading thread
                // if MySQL consumption cannot keep up, preventing OOM or dropped messages.
                queue.put(logEntry);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Thread interrupted while waiting to put state log into MySQL queue", e);
            }
        }
    }
    
    private void processQueue() {
        List<StateLogEntry> batch = new ArrayList<>(BATCH_SIZE);
        String sql = "INSERT INTO device_status_log (device_id, event_time, state_key, state_value) VALUES (?, ?, ?, ?)";
        
        while (running || !queue.isEmpty()) {
            try {
                StateLogEntry entry = queue.poll(1, TimeUnit.SECONDS);
                if (entry != null) {
                    batch.add(entry);
                }
                
                queue.drainTo(batch, BATCH_SIZE - batch.size());
                
                if (!batch.isEmpty()) {
                    List<Object[]> batchArgs = new ArrayList<>(batch.size());
                    for (StateLogEntry e : batch) {
                        batchArgs.add(new Object[]{e.deviceId(), e.timestamp(), e.key(), e.value()});
                    }
                    
                    jdbcTemplate.batchUpdate(sql, batchArgs);
                    batch.clear();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Failed to batch insert state logs to MySQL", e);
                batch.clear(); // Drop the batch to avoid infinite loop on bad data
            }
        }
    }
    
    @PreDestroy
    public void stop() {
        if ("dry-run".equalsIgnoreCase(writerType)) {
            return;
        }
        log.info("Shutting down MysqlStateChangeLogger. Queue remaining: {}", queue.size());
        this.running = false;
        try {
            if (this.workerThread != null) {
                this.workerThread.join(10000); // Wait up to 10s to drain remaining items
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("MysqlStateChangeLogger shutdown complete.");
    }

    private record StateLogEntry(String deviceId, long timestamp, String key, String value) {}
}
