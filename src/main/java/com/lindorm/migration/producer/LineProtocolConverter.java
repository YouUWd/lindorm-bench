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
    private final String targetTable;
    private final byte[] targetTableBytes;

    public LineProtocolConverter(AppProperties appProperties) {
        this.config = appProperties.getLindorm();
        this.targetTable = config.getTsdb().getTable();
        this.targetTableBytes = targetTable.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * 将 CSV InputStream 流式解析为 Line Protocol 批次，并推入 BlockingQueue。
     *
     * @param is        InfluxDB 响应的 CSV 输入流
     * @param chunkId   当前 Chunk 的 ID
     * @param isNarrow  是否为窄表（窄表无需 Unpivot）
     * @param queue     目标阻塞队列
     * @param futures   记录所有产生的批次的 Future 列表
     * @return 解析的总行数
     */
    public long convertAndEnqueue(InputStream is, long chunkId, boolean isNarrow,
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
            
            if (isNarrow) {
                // 原生窄表直接映射
                byte[] lpLine = buildNarrowLine(headers, values);
                if (lpLine != null) {
                    batchBuffer.write(lpLine);
                    batchBuffer.write('\n');
                    currentBatchLines++;
                    totalParsedRows++;
                }
            } else {
                // 宽表模式：强制 Unpivot 成统一直筒窄表，直接写缓冲区，避免 List<byte[]> 产生海量短命对象
                int added = writeUnpivotedLinesDirect(headers, values, batchBuffer);
                currentBatchLines += added;
                totalParsedRows += added;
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
    
    private byte[] buildNarrowLine(String[] headers, String[] values) {
        try {
            StringBuilder sb = new StringBuilder(targetTable);
            String time = null;
            String id = null;
            String metric = null;
            String v = null;
            String s = null;
            
            for (int i = 0; i < headers.length; i++) {
                if (i >= values.length || values[i].isEmpty()) continue;
                String h = headers[i];
                if ("time".equals(h)) time = values[i];
                else if ("id".equals(h)) id = values[i];
                else if ("metric".equals(h) || "code".equals(h)) metric = values[i];
                else if ("v".equals(h) || "value".equals(h)) v = values[i];
                else if ("s".equals(h)) s = values[i];
            }
            if (time == null || id == null || metric == null || (v == null && s == null)) return null;
            
            sb.append(",id=").append(id).append(",metric=").append(metric).append(" ");
            
            if (v != null && !v.isEmpty()) {
                if (isNumeric(v)) {
                    sb.append("v=").append(cleanNumeric(v));
                } else {
                    sb.append("v=").append(v);
                }
            } else if (s != null && !s.isEmpty()) {
                sb.append("s=\"").append(s).append("\"");
            }
            
            sb.append(" ").append(time);
            return sb.toString().getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            return null;
        }
    }
    
    private int writeUnpivotedLinesDirect(String[] headers, String[] values, ByteArrayOutputStream bos) {
        int count = 0;
        try {
            String time = null;
            String id = null;
            
            for (int i = 0; i < headers.length; i++) {
                if (i >= values.length || values[i].isEmpty()) continue;
                String h = headers[i];
                if ("time".equals(h)) {
                    time = values[i];
                } else if ("id".equals(h)) {
                    id = values[i];
                }
            }
            
            if (time == null || id == null) return 0;
            
            StringBuilder sb = new StringBuilder(256);
            for (int i = 0; i < headers.length; i++) {
                if (i >= values.length || values[i].isEmpty()) continue;
                String h = headers[i];
                if (!"time".equals(h) && !"id".equals(h) && !"name".equals(h) && !"tags".equals(h)) {
                    String val = values[i];
                    sb.setLength(0);
                    sb.append(targetTable).append(",id=").append(id).append(",metric=").append(h).append(" ");
                    
                    if (isNumeric(val)) {
                        sb.append("v=").append(cleanNumeric(val));
                    } else {
                        sb.append("s=\"").append(val.replace("\"", "\\\"")).append("\"");
                    }
                    sb.append(" ").append(time).append('\n');
                    
                    byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
                    bos.write(bytes);
                    count++;
                }
            }
        } catch (Exception e) {
            // ignore
        }
        return count;
    }
    
    private boolean isNumeric(String str) {
        if (str == null || str.isEmpty()) return false;
        int len = str.length();
        int start = (str.charAt(0) == '-' || str.charAt(0) == '+') ? 1 : 0;
        if (start >= len) return false;
        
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
