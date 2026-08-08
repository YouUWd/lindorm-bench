package com.lindorm.migration.producer;

import com.lindorm.migration.config.AppProperties;
import com.lindorm.migration.model.WriteBatch;
import com.lindorm.migration.monitor.MigrationMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;

/**
 * 零拷贝（实际上是低拷贝流式解析）CSV -> Line Protocol 转换器。
 * 直接操作 byte[]，避免生成大量的 String 对象，防止 OOM 和 GC 停顿。
 * 适配窄表（直通）和宽表（Unpivot）模式。
 */
@Service
public class LineProtocolConverter {

    private static final Logger log = LoggerFactory.getLogger(LineProtocolConverter.class);

    private final AppProperties.Lindorm config;

    public LineProtocolConverter(AppProperties appProperties) {
        this.config = appProperties.getLindorm();
    }

    /**
     * 将 CSV InputStream 流式解析为 Line Protocol 批次，并推入 BlockingQueue。
     *
     * @param is        InfluxDB 响应的 CSV 输入流
     * @param chunkId   当前 Chunk 的 ID
     * @param queue     目标阻塞队列
     * @param futures   记录所有产生的批次的 Future 列表
     * @return 解析的总行数
     */
    public long convertAndEnqueue(InputStream is, long chunkId, Map<String, String> fieldTypes,
                                  BlockingQueue<WriteBatch> queue,
                                  List<CompletableFuture<Void>> futures) throws Exception {
        
        long totalParsedRows = 0;
        long totalRawCsvRows = 0;
        int currentBatchLines = 0;
        ByteArrayOutputStream batchBuffer = new ByteArrayOutputStream(65536);
        
        BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8), 65536);
        String headerLine = reader.readLine();
        if (headerLine == null || headerLine.isEmpty()) {
            return 0; // Empty result
        }
        
        String[] headers = parseCsvLine(headerLine);
        
        String dataLine;
        while ((dataLine = reader.readLine()) != null) {
            if (dataLine.isEmpty()) continue;
            totalRawCsvRows++;
            
            String[] values = parseCsvLine(dataLine);
            if (values.length < 3) continue;
            
            // 保持原生 schema 直通映射
            byte[] lpLine = buildDirectLine(headers, values, fieldTypes);
            if (lpLine != null) {
                batchBuffer.write(lpLine);
                batchBuffer.write('\n');
                currentBatchLines++;
                totalParsedRows++;
            }
            
            // 生产者极速流式推列：满 256KB 即打包推入 BlockingQueue，由 Consumer 端做 1.5MB~3MB 动态聚包发送
            if (batchBuffer.size() >= 262144) {
                
                CompletableFuture<Void> future = new CompletableFuture<>();
                futures.add(future);
                
                WriteBatch batch = new WriteBatch(batchBuffer.toByteArray(), currentBatchLines, chunkId, future);
                queue.put(batch); // 阻塞推入
                
                // 重置缓冲区
                batchBuffer.reset();
                currentBatchLines = 0;
            }
        }
        
        // 扫尾剩余数据
        if (currentBatchLines > 0) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            futures.add(future);
            
            WriteBatch batch = new WriteBatch(batchBuffer.toByteArray(), currentBatchLines, chunkId, future);
            queue.put(batch);
        }
        
        if (totalRawCsvRows > 0) {
            MigrationMetrics.RAW_INFLUX_ROWS.add(totalRawCsvRows);
        }

        if (totalParsedRows > 0) {
            MigrationMetrics.PRODUCER_POINTS.add(totalParsedRows);
            log.debug("[Producer-Complete] Chunk [{}] InfluxDB streaming finished. Total enqueued lines: {}", chunkId, totalParsedRows);
        }
        
        return totalParsedRows;
    }
    
    private byte[] buildDirectLine(String[] headers, String[] values, Map<String, String> fieldTypes) {
        try {
            String time = null;
            String measurementName = null;
            
            // 优先提取 time 和 measurement 名称 (在 InfluxDB CSV 中，第一列 name 通常即为 measurement 名)
            for (int i = 0; i < headers.length; i++) {
                if (i >= values.length || values[i].isEmpty()) continue;
                String h = headers[i];
                if ("time".equals(h)) {
                    time = values[i];
                } else if ("name".equals(h)) {
                    measurementName = values[i];
                }
            }
            
            if (time == null || measurementName == null || measurementName.isEmpty()) return null;
            
            StringBuilder sb = new StringBuilder(512);
            sb.append(measurementName);
            
            // 1. 动态提取 Tag 字段 (非保留列 且 不在 fieldTypes 中的列属于 Tag)
            for (int i = 0; i < headers.length; i++) {
                if (i >= values.length || values[i].isEmpty()) continue;
                String h = headers[i];
                if ("time".equals(h) || "name".equals(h) || "tags".equals(h)) continue;
                
                boolean isTag;
                if (fieldTypes != null && !fieldTypes.isEmpty()) {
                    isTag = !fieldTypes.containsKey(h);
                } else {
                    isTag = "id".equals(h);
                }
                
                if (isTag) {
                    String val = values[i];
                    sb.append(",").append(h).append("=")
                      .append(val.replace(" ", "\\ ").replace(",", "\\,").replace("=", "\\="));
                }
            }
            
            sb.append(" ");
            
            // 2. 动态提取 Field 字段 (非保留列 且 在 fieldTypes 中的列属于 Field)
            boolean firstField = true;
            for (int i = 0; i < headers.length; i++) {
                if (i >= values.length || values[i].isEmpty()) continue;
                String h = headers[i];
                if ("time".equals(h) || "name".equals(h) || "tags".equals(h)) continue;
                
                boolean isField;
                if (fieldTypes != null && !fieldTypes.isEmpty()) {
                    isField = fieldTypes.containsKey(h);
                } else {
                    isField = !"id".equals(h);
                }
                
                if (isField) {
                    String val = values[i];
                    if (!firstField) {
                        sb.append(",");
                    }
                    
                    sb.append(h).append("=");
                    
                    // 优先根据来自 InfluxDB SHOW FIELD KEYS 的权威元数据物理类型判断
                    String declaredType = fieldTypes != null ? fieldTypes.get(h) : null;
                    if ("string".equalsIgnoreCase(declaredType)) {
                        sb.append("\"").append(val.replace("\"", "\\\"")).append("\"");
                    } else if ("integer".equalsIgnoreCase(declaredType)) {
                        sb.append(formatInteger(val));
                    } else if ("float".equalsIgnoreCase(declaredType) || "double".equalsIgnoreCase(declaredType)) {
                        sb.append(cleanNumeric(val));
                    } else {
                        if (isNumeric(val)) {
                            sb.append(cleanNumeric(val));
                        } else {
                            sb.append("\"").append(val.replace("\"", "\\\"")).append("\"");
                        }
                    }
                    firstField = false;
                }
            }
            
            // 如果该行没有有效 Field 字段，丢弃
            if (firstField) return null;
            
            sb.append(" ").append(time);
            return sb.toString().getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            return null;
        }
    }
    
   
    
    private boolean isNumeric(String str) {
        if (str == null || str.isEmpty()) return false;
        int len = str.length();
        int start = (str.charAt(0) == '-' || str.charAt(0) == '+') ? 1 : 0;
        if (start >= len) return false;
        
        // 关键防护：如果纯数字长度超过 15 位（如 89861121252034670000 类型的 ICCID 卡号/字符串 ID），
        // 属于业务标志编号而并非测量数值，必须作为 STRING 处理并加双引号包裹！
        if (!str.contains(".") && !str.contains("e") && !str.contains("E")) {
            if ((len - start) > 15) {
                return false;
            }
        }
        
        boolean hasDot = false;
        boolean hasExp = false;
        for (int i = start; i < len; i++) {
            char c = str.charAt(i);
            if (c == '.') {
                if (hasDot || hasExp) return false;
                hasDot = true;
            } else if (c == 'e' || c == 'E') {
                if (hasExp || i == start || i == len - 1) return false;
                hasExp = true;
                if (str.charAt(i + 1) == '+' || str.charAt(i + 1) == '-') {
                    i++; // 跳过指数正负号
                    if (i == len - 1) return false;
                }
            } else if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    private String cleanNumeric(String str) {
        if (str == null || str.isEmpty()) return str;
        try {
            // 如果含有 'e' 或 'E' 科学计数法，原样保留避免解析开销
            if (str.indexOf('e') >= 0 || str.indexOf('E') >= 0) {
                return str;
            }
            int len = str.length();
            boolean negative = str.charAt(0) == '-';
            int start = negative ? 1 : 0;
            
            int firstNonZero = start;
            while (firstNonZero < len && str.charAt(firstNonZero) == '0') {
                firstNonZero++;
            }
            
            if (firstNonZero == len) {
                return "0";
            }
            if (str.charAt(firstNonZero) == '.') {
                firstNonZero--;
            }
            
            if (firstNonZero == start) {
                return str;
            }
            
            return negative ? ("-" + str.substring(firstNonZero)) : str.substring(firstNonZero);
        } catch (Exception e) {
            return str;
        }
    }

    private String formatInteger(String str) {
        if (str == null || str.isEmpty()) return "0i";
        if (str.endsWith("i") || str.endsWith("I")) return str;
        try {
            if (str.contains(".") || str.contains("e") || str.contains("E")) {
                long l = (long) Double.parseDouble(str);
                return l + "i";
            }
            return str + "i";
        } catch (Exception e) {
            return str + "i";
        }
    }

    /**
     * 引号感知的 CSV 行解析器，避免由于 tags 字段 (如 "[code=98.24, id=240048]") 包含逗号而导致列切错错位。
     */
    private static String[] parseCsvLine(String line) {
        if (line == null || line.isEmpty()) return new String[0];
        List<String> tokens = new ArrayList<>();
        StringBuilder sb = new StringBuilder();
        boolean inQuotes = false;
        
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') {
                inQuotes = !inQuotes;
            } else if (c == ',' && !inQuotes) {
                tokens.add(sb.toString().trim());
                sb.setLength(0);
            } else {
                sb.append(c);
            }
        }
        tokens.add(sb.toString().trim());
        return tokens.toArray(new String[0]);
    }
}
