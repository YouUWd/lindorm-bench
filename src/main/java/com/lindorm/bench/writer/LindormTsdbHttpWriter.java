package com.lindorm.bench.writer;

import com.lindorm.bench.config.LindormTsdbProperties;
import com.lindorm.bench.spi.MetricsWriter;
import com.lindorm.bench.statistics.MigrationMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;

/**
 * 目标端 Lindorm TSDB HTTP 批量异步写入实现类。
 * <p>
 * 基于 Java 21 虚拟线程 (Virtual Threads) 和 HttpClient 实现极高吞吐的 Line Protocol 批次异步提交。
 * 支持 GZIP 流量压缩与 Semaphore 高并发控制。
 */
@Component
@ConditionalOnProperty(name = "app.lindorm.tsdb.writer-type", havingValue = "http", matchIfMissing = true)
public class LindormTsdbHttpWriter implements MetricsWriter {

    private static final Logger log = LoggerFactory.getLogger(LindormTsdbHttpWriter.class);

    private final HttpClient httpClient;
    private final String writeUrl;
    private final String authHeader;
    
    private final Semaphore maxConcurrentRequests;
    private final ExecutorService asyncExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicLong totalWritten = new AtomicLong(0);

    private final int readTimeout;
    private final boolean enableGzip;
    private final MigrationMetricsCollector metricsCollector;

    public LindormTsdbHttpWriter(
            LindormTsdbProperties props,
            MigrationMetricsCollector metricsCollector) {
        this.readTimeout = props.getReadTimeout();
        this.enableGzip = props.isGzip();
        this.metricsCollector = metricsCollector;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(props.getConnectTimeout()))
                .build();
        this.writeUrl = props.getUrl() + "/api/v2/write?db=" + props.getDatabase();
        
        if (props.getPassword() == null || props.getPassword().isEmpty()) {
            this.authHeader = null;
        } else {
            String auth = props.getUsername() + ":" + props.getPassword();
            this.authHeader = "Basic " + Base64.getEncoder().encodeToString(auth.getBytes());
        }
        this.maxConcurrentRequests = new Semaphore(props.getMaxConcurrentRequests());
    }

    /**
     * 高性能直接异步提交 Line Protocol 批次包。
     *
     * @param batch 行协议字符串列表
     * @return CompletableFuture 代表写入完成
     */
    @Override
    public CompletableFuture<Void> writeBatchAsync(List<String> batch) {
        if (batch == null || batch.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        String payload = String.join("\n", batch) + "\n";
        return writePayloadAsync(payload, batch.size());
    }

    /**
     * 零分配极速直接异步提交拼接好的 Line Protocol 文本 Payload。
     *
     * @param payload 行协议大字符串
     * @param pointsCount 该 Payload 包含的数据点总数
     * @return CompletableFuture 异步完成句柄
     */
    @Override
    public CompletableFuture<Void> writePayloadAsync(String payload, int pointsCount) {
        if (payload == null || payload.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        
        return CompletableFuture.supplyAsync(() -> {
            try {
                HttpRequest.Builder requestBuilder = HttpRequest.newBuilder()
                        .uri(URI.create(writeUrl))
                        .header("Content-Type", "text/plain")
                        .timeout(Duration.ofSeconds(readTimeout));

                if (enableGzip) {
                    byte[] compressedPayload = gzip(payload);
                    requestBuilder.header("Content-Encoding", "gzip")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(compressedPayload));
                } else {
                    requestBuilder.POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8));
                }
                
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
                
                long total = totalWritten.addAndGet(pointsCount);
                if (metricsCollector != null) {
                    long bytes = payload.length();
                    metricsCollector.recordWritten(null, pointsCount, bytes);
                }
                return null;
            } catch (Exception e) {
                log.error("Failed to write payload to Lindorm TSDB", e);
                throw new RuntimeException(e);
            }
        }, asyncExecutor);
    }

    private byte[] gzip(String data) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream(data.length() / 4);
             GZIPOutputStream gzipOut = new GZIPOutputStream(baos)) {
            gzipOut.write(data.getBytes(StandardCharsets.UTF_8));
            gzipOut.finish();
            return baos.toByteArray();
        } catch (Exception e) {
            throw new RuntimeException("GZIP compression failed", e);
        }
    }

    @Override
    public long getTotalWritten() {
        return totalWritten.get();
    }

    @Override
    public void close() {
        try {
            asyncExecutor.shutdown();
            if (!asyncExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                asyncExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            asyncExecutor.shutdownNow();
        }
    }
}
