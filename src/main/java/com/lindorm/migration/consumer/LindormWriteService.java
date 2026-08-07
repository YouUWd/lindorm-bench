package com.lindorm.migration.consumer;

import com.lindorm.migration.config.AppProperties;
import com.lindorm.migration.model.WriteBatch;
import com.lindorm.migration.monitor.MigrationMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPOutputStream;

/**
 * 负责将 Line Protocol 批次写入 Lindorm TSDB。
 * 强制使用 HTTP/1.1 以打破负载均衡单点瓶颈，并支持 GZIP 压缩。
 */
@Service
public class LindormWriteService {

    private static final Logger log = LoggerFactory.getLogger(LindormWriteService.class);

    private final AppProperties.Lindorm.Tsdb config;
    private final HttpClient httpClient;
    private final String authHeader;
    private final String writeUrl;

    public LindormWriteService(AppProperties appProperties) {
        this.config = appProperties.getLindorm().getTsdb();
        
        // 设置 JDK HttpClient 内置长连接池容量为 64，保证长连接持久复用与热预热
        System.setProperty("jdk.httpclient.connectionPoolSize", "64");
        
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .connectTimeout(Duration.ofSeconds(config.getConnectTimeout()))
                .build();
                
        String auth = config.getUsername() + ":" + config.getPassword();
        this.authHeader = "Basic " + Base64.getEncoder().encodeToString(auth.getBytes(StandardCharsets.UTF_8));
        
        // 确保 URL 正确
        String baseUrl = config.getUrl();
        if (baseUrl.endsWith("/")) {
            baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
        }
        // 遵循阿里云 Lindorm 官方最佳实践，显式指定 &precision= 动态时间精度避免服务端解析开销
        this.writeUrl = baseUrl + "/api/v2/write?db=" + config.getDatabase() + "&precision=" + appProperties.getMigration().getTimePrecision();
    }

    public void writeBatch(WriteBatch batch) {
        if ("dry-run".equalsIgnoreCase(config.getWriterType())) {
            batch.getFuture().complete(null);
            return;
        }
        try {
            writeBytesSync(batch.getData());
            MigrationMetrics.CONSUMER_POINTS.add(batch.getLineCount());
            batch.getFuture().complete(null);
        } catch (Exception e) {
            batch.getFuture().completeExceptionally(e);
        }
    }

    /**
     * 聚合发送多个 WriteBatch（跨 Chunk 批量组合包）
     */
    public void writeBatchesAggregated(List<WriteBatch> batches) {
        if (batches == null || batches.isEmpty()) return;

        if ("dry-run".equalsIgnoreCase(config.getWriterType())) {
            for (WriteBatch b : batches) {
                b.getFuture().complete(null);
            }
            return;
        }

        long totalLines = 0;
        ByteArrayOutputStream combinedStream = new ByteArrayOutputStream();
        try {
            for (WriteBatch b : batches) {
                combinedStream.write(b.getData());
                totalLines += b.getLineCount();
            }
            
            writeBytesSync(combinedStream.toByteArray());
            MigrationMetrics.CONSUMER_POINTS.add(totalLines);
            
            for (WriteBatch b : batches) {
                b.getFuture().complete(null);
            }
        } catch (Exception e) {
            for (WriteBatch b : batches) {
                b.getFuture().completeExceptionally(e);
            }
        }
    }

    private void writeBytesSync(byte[] data) {
        int maxRetries = 10;
        int attempt = 0;
        
        while (attempt < maxRetries) {
            try {
                byte[] payload = data;
                HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
                        .uri(URI.create(writeUrl))
                        .header("Authorization", authHeader)
                        .timeout(Duration.ofSeconds(config.getReadTimeout()));

                if (config.isGzip()) {
                    reqBuilder.header("Content-Encoding", "gzip");
                    payload = gzipCompress(payload);
                }

                HttpRequest request = reqBuilder.POST(HttpRequest.BodyPublishers.ofByteArray(payload)).build();
                HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                
                if (response.statusCode() >= 200 && response.statusCode() < 300) {
                    return; // 成功，退出循环
                } else if (response.statusCode() >= 400 && response.statusCode() < 500) {
                    // 4xx 客户端不可自动恢复异常 (如 400 Bad Request 格式错误 / 401 鉴权失败)，直接抛出不重试
                    log.error("[Lindorm-Write-Fatal] Non-retryable HTTP {} error: {}", response.statusCode(), response.body());
                    throw new RuntimeException("Lindorm write non-retryable error: HTTP " + response.statusCode() + " " + response.body());
                } else if (response.body() != null && (response.body().contains("type conflict") || response.body().contains("Insert failed"))) {
                    // Lindorm TSDB 类型冲突 / Schema 不匹配等逻辑错误虽然返回 HTTP 500，但属于不可恢复逻辑错误，必须立即停止重试
                    log.error("[Lindorm-Write-Fatal] Non-retryable schema error (HTTP {}): {}", response.statusCode(), response.body());
                    throw new RuntimeException("Lindorm write non-retryable error: HTTP " + response.statusCode() + " " + response.body());
                } else {
                    throw new RuntimeException("Lindorm write retryable error: HTTP " + response.statusCode() + " " + response.body());
                }
            } catch (Exception e) {
                if (e.getMessage() != null && e.getMessage().contains("non-retryable")) {
                    throw (e instanceof RuntimeException) ? (RuntimeException) e : new RuntimeException(e);
                }
                attempt++;
                if (attempt >= maxRetries) {
                    throw (e instanceof RuntimeException) ? (RuntimeException) e : new RuntimeException(e);
                }
                // 遇到网络抖动或 Lindorm 瞬时 Flush 时，使用 200ms~500ms 随机抖动退避，防止所有线程同步死睡 10 秒
                log.warn("[Lindorm-Retry] Backing off (attempt {}/{}) due to transient error: {}", attempt, maxRetries, e.getMessage());
                try {
                    long jitterSleep = 200L + ThreadLocalRandom.current().nextInt(300);
                    Thread.sleep(jitterSleep);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(ie);
                }
            }
        }
    }
    
    private byte[] gzipCompress(byte[] data) throws Exception {
        ByteArrayOutputStream bos = new ByteArrayOutputStream(data.length);
        try (GZIPOutputStream gzip = new GZIPOutputStream(bos)) {
            gzip.write(data);
        }
        return bos.toByteArray();
    }
}
