package com.lindorm.migration.producer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lindorm.migration.config.AppProperties;
import com.lindorm.migration.model.MeasurementMeta;
import org.springframework.stereotype.Service;

import java.io.BufferedInputStream;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * InfluxDB HTTP 交互服务，负责执行查询并返回元数据或流式数据。
 */
@Service
public class InfluxQueryService {

    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(InfluxQueryService.class);

    private final AppProperties.InfluxDb config;
    private final String timePrecision;
    private final HttpClient httpClient;
    private final ObjectMapper mapper;
    
    // InfluxDB Basic Auth 头
    private final String authHeader;

    public InfluxQueryService(AppProperties appProperties) {
        this.config = appProperties.getInfluxdb();
        this.timePrecision = appProperties.getMigration().getTimePrecision();
        this.mapper = new ObjectMapper();
        
        // 强制使用 HTTP/1.1 配合 JDK 21 虚拟线程执行器
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .connectTimeout(Duration.ofSeconds(config.getConnectTimeout()))
                .build();
                
        String auth = config.getUsername() + ":" + config.getPassword();
        this.authHeader = "Basic " + Base64.getEncoder().encodeToString(auth.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 获取满足统配符的所有 Measurement 的元数据。
     */
    public List<MeasurementMeta> getMeasurementMetas(String pattern, String deviceTag, String narrowMeasurementsStr) {
        List<MeasurementMeta> metas = new ArrayList<>();
        
        // 支持逗号分隔多个表，或者通配符 *
        String cleanedPattern = pattern.replace(" ", "").replace("*", ".*").replace(",", "|");
        String measureSql = "SHOW MEASUREMENTS WITH MEASUREMENT =~ /^(" + cleanedPattern + ")$/";
        List<String> measurements = executeForSingleColumn(measureSql, "name");
        
        Set<String> narrowPatterns = Arrays.stream(narrowMeasurementsStr.split(","))
                                        .map(String::trim)
                                        .filter(s -> !s.isEmpty())
                                        .map(s -> s.replace("*", ".*"))
                                        .collect(Collectors.toSet());

        for (String measurement : measurements) {
            boolean isNarrow = narrowPatterns.stream().anyMatch(measurement::matches);
            
            // 2. 获取包含的设备 ID
            String deviceSql = "SHOW TAG VALUES FROM \"" + measurement + "\" WITH KEY = \"" + deviceTag + "\"";
            List<String> devices = executeForSingleColumn(deviceSql, "value");
            
            // 3. 获取 Field 列表
            String fieldSql = "SHOW FIELD KEYS FROM \"" + measurement + "\"";
            Map<String, String> fieldTypes = executeForKeyValue(fieldSql, "fieldKey", "fieldType");
            
            if (!devices.isEmpty() && !fieldTypes.isEmpty()) {
                metas.add(new MeasurementMeta(measurement, devices, fieldTypes, isNarrow));
            }
        }
        
        return metas;
    }

    /**
     * 以 CSV 格式发送查询，并提供 InputStream 给回调函数处理（零拷贝解析）。
     * 支持 chunked 下载，通过 queryChunkSize 指定分块大小。
     */
    public void queryCsvStream(String sql, int queryChunkSize, Consumer<InputStream> streamConsumer) throws Exception {
        String encodedQuery = URLEncoder.encode(sql, StandardCharsets.UTF_8);
        String url = config.getUrl() + "/query?db=" + config.getDatabase() 
                     + "&q=" + encodedQuery 
                     + "&chunked=true&chunk_size=" + queryChunkSize
                     + "&epoch=" + timePrecision;
        
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Authorization", authHeader)
                .header("Accept", "application/csv")
                .timeout(Duration.ofSeconds(config.getReadTimeout()))
                .GET()
                .build();
                
        log.debug(">>> [InfluxDB-Query] Executing SQL: {}", sql);
        long startTime = System.currentTimeMillis();
        
        HttpResponse<InputStream> response = httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());
        
        log.debug("<<< [InfluxDB-Response] Status: {}, TimeTaken: {} ms", response.statusCode(), (System.currentTimeMillis() - startTime));
        
        if (response.statusCode() != 200) {
            String err = new String(response.body().readAllBytes(), StandardCharsets.UTF_8);
            throw new RuntimeException("InfluxDB query failed: HTTP " + response.statusCode() + " " + err);
        }
        
        try (InputStream is = new BufferedInputStream(response.body(), 65536)) {
            streamConsumer.accept(is);
        }
    }

    // ─────────────────────────────────────────────────────────────────
    // 内部 JSON 解析助手方法
    // ─────────────────────────────────────────────────────────────────
    
    private List<String> executeForSingleColumn(String sql, String columnName) {
        JsonNode root = executeJsonQuery(sql);
        List<String> results = new ArrayList<>();
        
        if (root.has("results")) {
            for (JsonNode res : root.get("results")) {
                if (res.has("series")) {
                    for (JsonNode series : res.get("series")) {
                        JsonNode columns = series.get("columns");
                        int colIndex = -1;
                        for (int i = 0; i < columns.size(); i++) {
                            if (columnName.equals(columns.get(i).asText())) {
                                colIndex = i;
                                break;
                            }
                        }
                        if (colIndex != -1 && series.has("values")) {
                            for (JsonNode valueRow : series.get("values")) {
                                results.add(valueRow.get(colIndex).asText());
                            }
                        }
                    }
                }
            }
        }
        return results;
    }

    private Map<String, String> executeForKeyValue(String sql, String keyCol, String valCol) {
        JsonNode root = executeJsonQuery(sql);
        Map<String, String> results = new HashMap<>();
        
        if (root.has("results")) {
            for (JsonNode res : root.get("results")) {
                if (res.has("series")) {
                    for (JsonNode series : res.get("series")) {
                        JsonNode columns = series.get("columns");
                        int kIdx = -1, vIdx = -1;
                        for (int i = 0; i < columns.size(); i++) {
                            if (keyCol.equals(columns.get(i).asText())) kIdx = i;
                            if (valCol.equals(columns.get(i).asText())) vIdx = i;
                        }
                        if (kIdx != -1 && vIdx != -1 && series.has("values")) {
                            for (JsonNode valueRow : series.get("values")) {
                                results.put(valueRow.get(kIdx).asText(), valueRow.get(vIdx).asText());
                            }
                        }
                    }
                }
            }
        }
        return results;
    }

    private JsonNode executeJsonQuery(String sql) {
        try {
            String encodedQuery = URLEncoder.encode(sql, StandardCharsets.UTF_8);
            String url = config.getUrl() + "/query?db=" + config.getDatabase() + "&q=" + encodedQuery;
            
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .header("Authorization", authHeader)
                    .header("Accept", "application/json")
                    .timeout(Duration.ofSeconds(config.getReadTimeout()))
                    .GET()
                    .build();
                    
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            
            if (response.statusCode() != 200) {
                throw new RuntimeException("InfluxDB meta query failed: HTTP " + response.statusCode() + " " + response.body());
            }
            return mapper.readTree(response.body());
        } catch (Exception e) {
            throw new RuntimeException("Failed to execute InfluxDB meta query: " + sql, e);
        }
    }
}
