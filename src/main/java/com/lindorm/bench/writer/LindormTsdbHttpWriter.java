package com.lindorm.bench.writer;

import com.lindorm.bench.spi.MetricsWriter;
import com.lindorm.bench.spi.MetricTask;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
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
    
    private final BlockingQueue<MetricTask> queue;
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
                queue.put(new MetricTask(sb.toString(), new CompletableFuture<>())); 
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
        writeLineProtocolAsync(lineProtocol);
    }
    
    @Override
    public CompletableFuture<Void> writeLineProtocolAsync(String lineProtocol) {
        if (lineProtocol == null || lineProtocol.trim().isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            queue.put(new MetricTask(lineProtocol, future));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting to enqueue line protocol");
            future.completeExceptionally(e);
        }
        return future;
    }

    @Override
    public CompletableFuture<Void> writeBatchAsync(List<String> batch) {
        if (batch == null || batch.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        
        return CompletableFuture.supplyAsync(() -> {
            try {
                StringBuilder payload = new StringBuilder();
                for (String l : batch) {
                    payload.append(l).append("\n");
                }
                
                byte[] compressedPayload = gzip(payload.toString());
                
                HttpRequest.Builder requestBuilder = HttpRequest.newBuilder()
                        .uri(URI.create(writeUrl))
                        .header("Content-Type", "text/plain")
                        .header("Content-Encoding", "gzip")
                        .timeout(Duration.ofSeconds(30))
                        .POST(HttpRequest.BodyPublishers.ofByteArray(compressedPayload));
                
                if (authHeader != null) {
                    requestBuilder.header("Authorization", authHeader);
                }
                        
                HttpRequest request = requestBuilder.build();
                maxConcurrentRequests.acquire();
                
                HttpResponse<String> response;
                try {
                    response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                } finally {
                    maxConcurrentRequests.release();
                }
                
                if (response.statusCode() >= 300) {
                    log.error("Failed to write batch to Lindorm TSDB: HTTP {} - {}", response.statusCode(), response.body());
                    throw new RuntimeException("Lindorm HTTP " + response.statusCode() + ": " + response.body());
                }
                
                long total = totalWritten.addAndGet(batch.size());
                log.info("Directly wrote {} metrics to Lindorm TSDB. Total: {}", batch.size(), total);
                return null;
            } catch (Exception e) {
                log.error("Failed to write batch", e);
                throw new RuntimeException(e);
            }
        }, Executors.newVirtualThreadPerTaskExecutor());
    }
    
    private void processQueue() {
        List<MetricTask> batch = new ArrayList<>(batchSize);
        
        while (running || !queue.isEmpty()) {
            try {
                MetricTask item;
                while (batch.size() < batchSize && (item = queue.poll(1, TimeUnit.SECONDS)) != null) {
                    batch.add(item);
                }
                
                if (!batch.isEmpty()) {
                    StringBuilder payload = new StringBuilder();
                    for (MetricTask l : batch) {
                        payload.append(l.getPayload()).append("\n");
                    }
                    
                    byte[] compressedPayload = gzip(payload.toString());
                    
                    HttpRequest.Builder requestBuilder = HttpRequest.newBuilder()
                            .uri(URI.create(writeUrl))
                            .header("Content-Type", "text/plain")
                            .header("Content-Encoding", "gzip")
                            .timeout(Duration.ofSeconds(30))
                            .POST(HttpRequest.BodyPublishers.ofByteArray(compressedPayload));
                    
                    if (authHeader != null) {
                        requestBuilder.header("Authorization", authHeader);
                    }
                            
                    int currentBatchSize = batch.size();
                    HttpRequest request = requestBuilder.build();
                    
                    // Copy batch so we can clear the original for the next loop iteration
                    final List<MetricTask> currentBatch = new ArrayList<>(batch);
                    batch.clear();
                    
                    maxConcurrentRequests.acquire();
                    
                    httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                            .whenComplete((response, error) -> {
                                maxConcurrentRequests.release();
                                
                                if (error != null) {
                                    log.error("Network IO Exception while writing to Lindorm TSDB", error);
                                    failBatch(currentBatch, error);
                                } else if (response.statusCode() >= 300) {
                                    log.error("Failed to write to Lindorm TSDB: HTTP {} - {}", response.statusCode(), response.body());
                                    failBatch(currentBatch, new RuntimeException("Lindorm HTTP " + response.statusCode() + ": " + response.body()));
                                } else {
                                    long total = totalWritten.addAndGet(currentBatchSize);
                                    log.info("Successfully wrote {} metrics to Lindorm TSDB. Total: {}", currentBatchSize, total);
                                    for (MetricTask task : currentBatch) {
                                        if (task.getFuture() != null) {
                                            task.getFuture().complete(null);
                                        }
                                    }
                                }
                            });
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Unexpected exception while processing TSDB HTTP queue", e);
                batch.clear(); // clear bad items on unexpected serialization error
            }
        }
    }
    
    private void failBatch(List<MetricTask> batch, Throwable error) {
        for (MetricTask task : batch) {
            if (task.getFuture() != null) {
                task.getFuture().completeExceptionally(error);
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
