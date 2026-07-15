package com.lindorm.bench.write;

import com.google.common.util.concurrent.RateLimiter;
import com.lindorm.bench.config.BenchmarkProperties;
import com.lindorm.bench.metrics.BenchmarkMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class WriteBenchmark {
    private static final Logger log = LoggerFactory.getLogger(WriteBenchmark.class);

    private final DataSource dataSource;
    private final BenchmarkProperties properties;
    private final BenchmarkMetrics metrics;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private BlockingQueue<WriteRow> queue;
    private String[] preGeneratedPayloads;

    public WriteBenchmark(DataSource dataSource, BenchmarkProperties properties, BenchmarkMetrics metrics) {
        this.dataSource = dataSource;
        this.properties = properties;
        this.metrics = metrics;
    }

    public int getQueueSize() {
        return queue != null ? queue.size() : 0;
    }

    public void start() throws InterruptedException {
        BenchmarkProperties.WriteConfig writeConfig = properties.getWrite();
        int durationSeconds = properties.getDurationSeconds();
        int tableCount = properties.getTableCount();

        int producerThreads = writeConfig.getProducerThreads();
        int consumerThreads = writeConfig.getConsumerThreads();
        int batchSize = writeConfig.getBatchSize();
        int payloadSizeBytes = writeConfig.getPayloadSizeBytes();
        int fieldCount = writeConfig.getFieldCount();
        int targetQps = writeConfig.getTargetQps();

        log.info("Initializing Write Benchmark: Producers={}, Consumers={}, BatchSize={}, Payload={}B, Columns={}, TargetQPS={}",
                producerThreads, consumerThreads, batchSize, payloadSizeBytes, fieldCount, targetQps);

        // 1. 初始化 Payload 池，防止本地 CPU 瓶颈
        initPayloadPool(payloadSizeBytes);

        // 2. 初始化队列
        queue = new LinkedBlockingQueue<>(200000);
        running.set(true);

        // 3. 构建速率限制器
        RateLimiter limiter = null;
        if (targetQps > 0) {
            limiter = RateLimiter.create(targetQps);
        }

        // 4. 启动消费者和生产者
        CountDownLatch consumersLatch = new CountDownLatch(consumerThreads);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            
            // 启动消费者
            for (int i = 1; i <= consumerThreads; i++) {
                // 每个消费者轮询写入不同的表，分散 Lindorm 的服务端负载
                int tableIndex = ((i - 1) % tableCount) + 1;
                executor.submit(new Consumer(i, tableIndex, batchSize, fieldCount, consumersLatch));
            }

            // 启动生产者
            for (int i = 1; i <= producerThreads; i++) {
                RateLimiter producerLimiter = null;
                if (limiter != null) {
                    // 分摊目标 QPS
                    producerLimiter = RateLimiter.create((double) targetQps / producerThreads);
                }
                executor.submit(new Producer(i, fieldCount, producerLimiter));
            }

            log.info("Producers and Consumers started. Running stress test for {} seconds...", durationSeconds);
            
            // 等待压测时间结束
            Thread.sleep(durationSeconds * 1000L);
            
            log.info("Duration reached. Stopping producers...");
            running.set(false); // 停止生产者生成数据
            
            log.info("Waiting for queue to drain and consumers to finish...");
            consumersLatch.await();
            log.info("All consumers finished.");
        }
    }

    private void initPayloadPool(int payloadSizeBytes) {
        log.info("Pre-generating 100 random string payloads of size {} bytes...", payloadSizeBytes);
        preGeneratedPayloads = new String[100];
        String alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        java.util.Random random = new java.util.Random();
        for (int i = 0; i < 100; i++) {
            StringBuilder sb = new StringBuilder(payloadSizeBytes);
            for (int j = 0; j < payloadSizeBytes; j++) {
                sb.append(alphabet.charAt(random.nextInt(alphabet.length())));
            }
            preGeneratedPayloads[i] = sb.toString();
        }
    }

    private String buildInsertSql(String tableName, int fieldCount) {
        StringBuilder sql = new StringBuilder();
        sql.append("INSERT INTO ").append(tableName).append(" (id, time");
        for (int i = 1; i <= fieldCount; i++) {
            sql.append(", p").append(i);
        }
        sql.append(") VALUES (?, ?");
        for (int i = 1; i <= fieldCount; i++) {
            sql.append(", ?");
        }
        sql.append(")");
        return sql.toString();
    }

    private void closeQuietly(AutoCloseable closeable) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (Exception ignored) {}
        }
    }

    private class Producer implements Runnable {
        private final int producerId;
        private final int fieldCount;
        private final RateLimiter limiter;

        public Producer(int producerId, int fieldCount, RateLimiter limiter) {
            this.producerId = producerId;
            this.fieldCount = fieldCount;
            this.limiter = limiter;
        }

        @Override
        public void run() {
            log.info("Producer-{} started.", producerId);
            java.util.Random random = new java.util.Random();
            int workerId = producerId;

            try {
                while (running.get()) {
                    if (limiter != null) {
                        limiter.acquire();
                    }

                    String[] rowFields = new String[fieldCount];
                    for (int i = 0; i < fieldCount; i++) {
                        rowFields[i] = preGeneratedPayloads[random.nextInt(preGeneratedPayloads.length)];
                    }

                    String id = "worker_" + workerId + "_dev_" + random.nextInt(100);
                    WriteRow row = new WriteRow(id, System.currentTimeMillis(), rowFields);

                    boolean offered = queue.offer(row, 100, TimeUnit.MILLISECONDS);
                    while (!offered && running.get()) {
                        offered = queue.offer(row, 100, TimeUnit.MILLISECONDS);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                log.info("Producer-{} stopped.", producerId);
            }
        }
    }

    private class Consumer implements Runnable {
        private final int consumerId;
        private final String tableName;
        private final String insertSql;
        private final int batchSize;
        private final int fieldCount;
        private final CountDownLatch latch;

        public Consumer(int consumerId, int tableIndex, int batchSize, int fieldCount, CountDownLatch latch) {
            this.consumerId = consumerId;
            this.tableName = "stress_table_" + tableIndex;
            this.insertSql = buildInsertSql(this.tableName, fieldCount);
            this.batchSize = batchSize;
            this.fieldCount = fieldCount;
            this.latch = latch;
        }

        @Override
        public void run() {
            log.info("Consumer-{} started, writing to {}", consumerId, tableName);
            List<WriteRow> batch = new java.util.ArrayList<>(batchSize);
            Connection conn = null;
            PreparedStatement ps = null;

            try {
                while (running.get() || !queue.isEmpty()) {
                    WriteRow row = queue.poll(10, TimeUnit.MILLISECONDS);
                    if (row != null) {
                        batch.add(row);
                    }

                    if (!batch.isEmpty() && (batch.size() >= batchSize || (!running.get() && queue.isEmpty()))) {
                        int retries = 3;
                        boolean success = false;
                        long totalBytes = 0;
                        for (WriteRow r : batch) {
                            totalBytes += r.id().length() + 8;
                            for (String f : r.fields()) {
                                totalBytes += f.length();
                            }
                        }

                        while (!success && retries > 0) {
                            long startNanos = System.nanoTime();
                            try {
                                if (conn == null) {
                                    conn = dataSource.getConnection();
                                    ps = conn.prepareStatement(insertSql);
                                }

                                for (WriteRow r : batch) {
                                    ps.setString(1, r.id());
                                    ps.setLong(2, r.time());
                                    for (int i = 0; i < fieldCount; i++) {
                                        ps.setString(3 + i, r.fields()[i]);
                                    }
                                    ps.addBatch();
                                }

                                ps.executeBatch();
                                ps.clearBatch();
                                success = true;
                                long latencyNanos = System.nanoTime() - startNanos;
                                metrics.recordSuccess(batch.size(), totalBytes, latencyNanos);
                            } catch (Exception e) {
                                retries--;
                                log.warn("Consumer-{} batch write failed on {}, retries left: {}. Error: {}",
                                        consumerId, tableName, retries, e.getMessage());
                                closeQuietly(ps);
                                closeQuietly(conn);
                                ps = null;
                                conn = null;
                                if (retries > 0) {
                                    Thread.sleep(100);
                                }
                            }
                        }

                        if (!success) {
                            metrics.recordFailure(batch.size());
                            log.error("Consumer-{} batch write permanently failed for {} after retries", consumerId, tableName);
                        }
                        batch.clear();
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                closeQuietly(ps);
                closeQuietly(conn);
                latch.countDown();
                log.info("Consumer-{} stopped.", consumerId);
            }
        }
    }
}
