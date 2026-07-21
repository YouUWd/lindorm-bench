package com.lindorm.bench.writer;

import com.lindorm.bench.spi.MetricsWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import jakarta.annotation.PreDestroy;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.GZIPOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.Base64;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

@Component
@ConditionalOnProperty(name = "app.lindorm.tsdb.writer-type", havingValue = "http", matchIfMissing = true)
public class LindormTsdbHttpWriter implements MetricsWriter {

    private static final Logger log = LoggerFactory.getLogger(LindormTsdbHttpWriter.class);

    private final HttpClient httpClient;
    private final String writeUrl;
    private final String authHeader;
    private final String targetTable;
    
    private final BlockingQueue<String> queue;
    private final Thread workerThread;
    private volatile boolean running = true;
    
    // Concurrency and batching control
    private final Semaphore maxConcurrentRequests;
    private final int batchSize;
    
    // Total written metrics tracker
    private final AtomicLong totalWritten = new AtomicLong(0);

    public LindormTsdbHttpWriter(
            @Value("${app.buffer.queue-size:2000000}") int queueSize,
            @Value("${app.lindorm.tsdb.url}") String tsdbUrl,
            @Value("${app.lindorm.tsdb.database}") String database,
            @Value("${app.lindorm.tsdb.username}") String username,
            @Value("${app.lindorm.tsdb.password}") String password,
            @Value("${app.lindorm.tsdb.max-concurrent-requests:100}") int maxConcurrentRequests,
            @Value("${app.lindorm.tsdb.batch-size:20000}") int batchSize,
            @Value("${app.lindorm.tsdb.table:device_metrics}") String targetTable) {
        this.queue = new LinkedBlockingQueue<>(queueSize); // Backpressure queue
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
        this.writeUrl = tsdbUrl + "/api/v2/write?db=" + database;
        this.targetTable = targetTable;
        if (password == null || password.isEmpty()) {
            this.authHeader = null; // No auth needed or empty
        } else {
            String auth = username + ":" + password;
            this.authHeader = "Basic " + Base64.getEncoder().encodeToString(auth.getBytes());
        }
        this.maxConcurrentRequests = new Semaphore(maxConcurrentRequests);
        this.batchSize = batchSize;
        
        this.workerThread = Thread.ofVirtual().name("TsdbWriterThread").start(this::processQueue);
    }

    @Override
    public void writeMetrics(String deviceId, long timestamp, Map<String, Object> metrics) {
        if (metrics == null || metrics.isEmpty()) {
            return;
        }

        long tsNanos = timestamp * 1_000_000L;
        if (timestamp < 10000000000L) { // Probably seconds
            tsNanos = timestamp * 1_000_000_000L;
        }

        for (Map.Entry<String, Object> entry : metrics.entrySet()) {
            String metricName = entry.getKey();
            Object val = entry.getValue();
            if (val == null) continue;

            StringBuilder sb = new StringBuilder(this.targetTable);
            sb.append(",id=").append(escapeKey(deviceId));
            sb.append(",metric=").append(escapeKey(metricName));
            sb.append(" ");

            if (val instanceof Number) {
                sb.append("v=").append(val);
            } else if (val instanceof Boolean) {
                sb.append("v=").append(((Boolean) val) ? 1.0 : 0.0);
            } else {
                sb.append("s=\"").append(val.toString().replace("\"", "\\\"")).append("\"");
            }
            
            sb.append(" ").append(tsNanos);

            try {
                queue.put(sb.toString()); // Block if queue is full instead of dropping
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted while waiting to enqueue metrics for device: {}", deviceId);
                break;
            }
        }
    }

    private String escapeKey(String key) {
        if (key == null) return "null";
        return key.replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ");
    }

    @Override
    public void writeLineProtocol(String lineProtocol) {
        if (lineProtocol == null || lineProtocol.trim().isEmpty()) {
            return;
        }
        try {
            queue.put(lineProtocol);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting to enqueue line protocol");
        }
    }
    
    private void processQueue() {
        List<String> batch = new ArrayList<>(batchSize);
        
        while (running || !queue.isEmpty()) {
            try {
                String item;
                while (batch.size() < batchSize && (item = queue.poll(1, TimeUnit.SECONDS)) != null) {
                    batch.add(item);
                }
                
                if (!batch.isEmpty()) {
                    StringBuilder payload = new StringBuilder();
                    for (String l : batch) {
                        payload.append(l).append("\n");
                    }
                    
                    byte[] compressedPayload = gzip(payload.toString());
                    
                    HttpRequest.Builder requestBuilder = HttpRequest.newBuilder()
                            .uri(URI.create(writeUrl))
                            .header("Content-Type", "text/plain")
                            .header("Content-Encoding", "gzip")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(compressedPayload));
                    
                    if (authHeader != null) {
                        requestBuilder.header("Authorization", authHeader);
                    }
                            
                    // Capture batch size for logging
                    int currentBatchSize = batch.size();
                    
                    // Acquire a permit to prevent spawning unlimited async requests when the server is unresponsive
                    maxConcurrentRequests.acquire();
                            
                    // Use sendAsync for high concurrency non-blocking I/O
                    httpClient.sendAsync(requestBuilder.build(), HttpResponse.BodyHandlers.ofString())
                            .whenComplete((response, error) -> {
                                maxConcurrentRequests.release(); // Always release permit
                                if (error != null) {
                                    log.error("Async IO Exception while writing to Lindorm TSDB (Check Aliyun Whitelist / Network Reachability)", error);
                                } else if (response != null && response.statusCode() >= 300) {
                                    log.error("Failed to write to Lindorm TSDB: HTTP {} - {}", response.statusCode(), response.body());
                                } else {
                                    long total = totalWritten.addAndGet(currentBatchSize);
                                    log.info("Successfully wrote {} metrics to Lindorm TSDB via HTTP. Queue remaining: {}. Total written so far: {}", currentBatchSize, queue.size(), total);
                                }
                            });
                            
                    batch.clear();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Exception while processing TSDB HTTP queue", e);
                batch.clear();
            }
        }
    }
    
    private byte[] gzip(String data) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream(data.length());
        try (GZIPOutputStream gzip = new GZIPOutputStream(bos)) {
            gzip.write(data.getBytes(StandardCharsets.UTF_8));
        }
        return bos.toByteArray();
    }
    
    @PreDestroy
    public void stop() {
        log.info("Shutting down LindormTsdbHttpWriter. Queue remaining: {}", queue.size());
        this.running = false;
        try {
            this.workerThread.join(10000); // Wait up to 10s to drain remaining items
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("LindormTsdbHttpWriter shutdown complete. Total written: {}", totalWritten.get());
    }
}
