package com.lindorm.bench.write;

import com.lindorm.bench.metrics.BenchmarkMetrics;
import com.lindorm.bench.model.DeviceType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class BatchInsertExecutor implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(BatchInsertExecutor.class);

    private final DeviceType type;
    private final DataSource dataSource;
    private final BenchmarkMetrics metrics;
    private final int batchSize;
    private final BlockingQueue<WriteRow> queue;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public BatchInsertExecutor(DeviceType type, DataSource dataSource, BenchmarkMetrics metrics, int configuredBatchSize) {
        this.type = type;
        this.dataSource = dataSource;
        this.metrics = metrics;
        
        // Dynamically reduce batch size if field count is extremely large to prevent payload/parameter limits
        int fields = type.getFieldCount();
        int maxSafeParameters = 100000; // Optimized for VPC internal network (100-500 batch size for wide tables)
        int maxSafeBatch = Math.max(1, maxSafeParameters / fields);
        this.batchSize = Math.min(configuredBatchSize, maxSafeBatch);
        // Use a large queue to decouple producers from consumers completely, eliminating lock contention
        this.queue = new LinkedBlockingQueue<>(50000);
    }

    public void submit(WriteRow row) throws InterruptedException {
        queue.put(row);
    }

    public void stop() {
        running.set(false);
    }

    @Override
    public void run() {
        String sql = type.buildInsertSql();
        int fieldCount = type.getFieldCount();
        String typeId = type.getTypeId();

        List<WriteRow> batch = new ArrayList<>(batchSize);
        Connection conn = null;
        PreparedStatement ps = null;

        try {
            while (running.get() || !queue.isEmpty()) {
                WriteRow row = queue.poll(100, TimeUnit.MILLISECONDS);
                if (row != null) {
                    batch.add(row);
                }

                if (!batch.isEmpty() && (batch.size() >= batchSize || (!running.get() && queue.isEmpty()))) {
                    long startNanos = System.nanoTime();
                    boolean success = false;
                    int retries = 3;
                    Exception lastException = null;

                    while (!success && retries > 0) {
                        try {
                            if (conn == null) { // Optimized: Avoid isClosed() RTT call, rely on exception handling for reconnection
                                conn = dataSource.getConnection();
                                ps = conn.prepareStatement(sql);
                            }

                            for (WriteRow r : batch) {
                                ps.setString(1, r.deviceId());
                                ps.setString(2, r.region());
                                ps.setLong(3, r.time());
                                for (int i = 0; i < fieldCount; i++) {
                                    ps.setDouble(4 + i, r.fields()[i]);
                                }
                                ps.addBatch();
                            }
                            ps.executeBatch();
                            ps.clearBatch(); // Clear batch to prevent memory leak and duplicate insertion
                            success = true;
                            long latency = System.nanoTime() - startNanos;
                            metrics.recordWrite(typeId, latency, true, batch.size());
                        } catch (Exception e) {
                            retries--;
                            lastException = e;
                            log.warn("Batch write failed for type {}, retries left: {}", typeId, retries, e);
                            closeQuietly(ps);
                            closeQuietly(conn);
                            ps = null;
                            conn = null;
                        }
                    }

                    if (!success) {
                        metrics.recordWrite(typeId, 0, false, batch.size());
                        log.error("Batch write permanently failed for type {} after retries", typeId, lastException);
                    }
                    batch.clear();
                }
            }
        } catch (Exception e) {
            log.error("Consumer loop exception for type {}", typeId, e);
        } finally {
            closeQuietly(ps);
            closeQuietly(conn);
        }
    }

    private void closeQuietly(AutoCloseable closeable) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (Exception ignored) {}
        }
    }
}
