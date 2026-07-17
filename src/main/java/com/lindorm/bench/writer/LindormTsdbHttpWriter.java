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
import java.time.Duration;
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
    
    private final BlockingQueue<String> queue;
    private final Thread workerThread;
    private volatile boolean running = true;
    
    // Concurrency and batching control
    private final Semaphore maxConcurrentRequests;
    private final int batchSize;
    
    // Total written metrics tracker
    private final AtomicLong totalWritten = new AtomicLong(0);

    public LindormTsdbHttpWriter(
            @Value("${app.lindorm.tsdb.url}") String tsdbUrl,
            @Value("${app.lindorm.tsdb.database}") String database,
            @Value("${app.lindorm.tsdb.username}") String username,
            @Value("${app.lindorm.tsdb.password}") String password,
            @Value("${app.lindorm.tsdb.max-concurrent-requests:50}") int maxConcurrentRequests,
            @Value("${app.lindorm.tsdb.batch-size:1000}") int batchSize) {
            
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
                
        this.writeUrl = tsdbUrl + "/api/v2/write?db=" + database;
        if (password == null || password.isEmpty()) {
            this.authHeader = null; // No auth needed or empty
        } else {
            String auth = username + ":" + password;
            this.authHeader = "Basic " + Base64.getEncoder().encodeToString(auth.getBytes());
        }
        this.maxConcurrentRequests = new Semaphore(maxConcurrentRequests);
        this.batchSize = batchSize;
        
        this.queue = new LinkedBlockingQueue<>(100000); // Backpressure queue
        this.workerThread = Thread.ofVirtual().name("TsdbWriterThread").start(this::processQueue);
    }

    @Override
    public void writeMetrics(String deviceId, long timestamp, Map<String, Object> metrics) {
        if (metrics == null || metrics.isEmpty()) {
            return;
        }

        // Build InfluxDB Line Protocol: measurement,tags fields timestamp
        StringBuilder sb = new StringBuilder();
        sb.append("device_metrics").append(",id=").append(deviceId).append(" ");
        
        boolean first = true;
        for (Map.Entry<String, Object> entry : metrics.entrySet()) {
            if (!first) {
                sb.append(",");
            }
            sb.append(entry.getKey()).append("=").append(entry.getValue());
            first = false;
        }
        
        // Line protocol expects nanoseconds or we can specify precision=ms in url, 
        // assuming default ns, we multiply timestamp by 1,000,000 (if timestamp is ms)
        // Wait, lindorm API supports precision=ms. Let's assume the timestamp is in seconds or ms.
        // For safety, just append the raw timestamp. The user's timestamp is in seconds (e.g. 1781187645) 
        // Or ms? 1w.txt had '1781187645', which is seconds. Line protocol needs nanoseconds by default.
        // So let's multiply by 1,000,000,000 if it's seconds. But let's just leave it as is or append precision in URL.
        // If we don't append timestamp, Lindorm will use server time. Let's just use the timestamp * 1000000000.
        // Actually, let's just append the timestamp as is, if the user was using ms, we'd adjust it. 
        // Let's assume ms based on System.currentTimeMillis() fallback. So * 1_000_000.
        
        long tsNanos = timestamp * 1_000_000L;
        if (timestamp < 10000000000L) { // Probably seconds
            tsNanos = timestamp * 1_000_000_000L;
        }
        
        sb.append(" ").append(tsNanos);
        
        try {
            queue.put(sb.toString()); // Block if queue is full instead of dropping
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting to enqueue metrics for device: {}", deviceId);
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
                    
                    HttpRequest.Builder requestBuilder = HttpRequest.newBuilder()
                            .uri(URI.create(writeUrl))
                            .header("Content-Type", "text/plain")
                            .POST(HttpRequest.BodyPublishers.ofString(payload.toString()));
                    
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
