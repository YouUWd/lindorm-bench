package com.lindorm.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * InfluxDB vs Lindorm 多维度宽表字段阶梯性能对比基准测试 (50 / 100 / 200 / 300 / 500 字段)
 *
 * 测试源表: device_msg_88_2 (InfluxDB 原生宽表)
 * 测试目标表: device_metrics (Lindorm 窄表, metric/v 结构)
 * 测试设备: id = '24988'
 *
 * 测试字段阶梯: 50 字段, 100 字段, 200 字段, 300 字段, 500 字段
 */
public class WideTableBenchmarkRunner {

    // 1. 源端 InfluxDB 配置
    private static final String INFLUX_URL = "http://192.168.60.251:8086/query?db=jiuding_2025";
    private static final String INFLUX_AUTH = "Basic " + Base64.getEncoder().encodeToString("user_jiuding:Aa123456_root=".getBytes(StandardCharsets.UTF_8));

    // 2. 目标端 Lindorm TSDB 配置
    private static final String LINDORM_URL = "http://ld-bp118x178f669j470-proxy-tsdb-pub.lindorm.rds.aliyuncs.com:8242/api/v2/sql?database=jdec";
    private static final String LINDORM_AUTH = "Basic " + Base64.getEncoder().encodeToString("root:".getBytes(StandardCharsets.UTF_8));

    private static final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build();
    private static final ObjectMapper mapper = new ObjectMapper();

    private static final String DEVICE_ID = "24988";
    private static final String INFLUX_TABLE = "device_msg_88_2";

    // 阶梯测试的字段数列表
    private static final List<Integer> FIELD_COUNTS = List.of(50, 100, 200, 300, 500);

    // SQL Pivot 单批大小上限 (规避 Janino 64KB 编译限制)
    private static final int PIVOT_BATCH_SIZE = 200;

    public static void main(String[] args) throws Exception {
        System.out.println("==========================================================================================================================");
        System.out.println(" 🚀 InfluxDB vs Lindorm TSDB 多字段阶梯 (50, 100, 200, 300, 500 字段) 性能对比基准测试");
        System.out.println("    测试源表: " + INFLUX_TABLE + " (InfluxDB) | 目标表: device_metrics (Lindorm) | 设备 ID: " + DEVICE_ID);
        System.out.println("==========================================================================================================================");

        // 预热
        System.out.println("\n[预热阶段] 建立长连接与 JVM 预热...");
        try {
            queryInflux("SELECT l1 FROM " + INFLUX_TABLE + " WHERE id = '" + DEVICE_ID + "' LIMIT 1");
            queryLindorm("SELECT metric FROM device_metrics WHERE id = '" + DEVICE_ID + "' LIMIT 1");
            System.out.println(" => 预热完成！");
        } catch (Exception e) {
            System.out.println(" => 预热跳过: " + e.getMessage());
        }

        // 时间窗口配置
        List<TimeWindow> windows = List.of(
            new TimeWindow("1 小时明细 (1-Hour Raw)", "2025-01-01T00:00:00+08:00", "2025-01-01T01:00:00+08:00", false),
            new TimeWindow("24 小时明细 (24-Hours Raw)", "2025-01-01T00:00:00+08:00", "2025-01-02T00:00:00+08:00", false),
            new TimeWindow("24 小时 1m 降采样 (24h 1m Downsample)", "2025-01-01T00:00:00+08:00", "2025-01-02T00:00:00+08:00", true)
        );

        List<BenchmarkResult> allResults = new ArrayList<>();
        int ROUNDS = 5;

        for (int fieldCount : FIELD_COUNTS) {
            List<String> metrics = IntStream.rangeClosed(1, fieldCount)
                                            .mapToObj(i -> "l" + i)
                                            .collect(Collectors.toList());

            System.out.println("\n================================================================================--------------------------");
            System.out.println(" 📊 【测试字段规模】: " + fieldCount + " 个字段 (l1 ~ l" + fieldCount + ") | 每项场景压测 " + ROUNDS + " 轮取均值");
            System.out.println("================================================================================--------------------------");

            for (TimeWindow tw : windows) {
                System.out.println("\n  🕒 时间窗口: " + tw.name);

                if (tw.isDownsample) {
                    // 1. InfluxDB 聚合
                    TestExec res1 = runMultiRounds(() -> testInfluxAggregation(tw, metrics), ROUNDS);
                    System.out.printf("   - InfluxDB 原生宽表聚合 MEAN(%d字段): 均值 %4d ms | %d 行\n", fieldCount, res1.avgTimeMs, res1.rowCount);
                    allResults.add(new BenchmarkResult(fieldCount, tw.name, "降采样聚合", "InfluxDB 原生宽表 MEAN", res1.avgTimeMs, res1.rowCount));

                    // 2. Lindorm SQL Pivot 聚合
                    TestExec res2 = runMultiRounds(() -> testLindormPivotAggregation(tw, metrics), ROUNDS);
                    System.out.printf("   - Lindorm SQL Pivot 聚合(%d字段):     均值 %4d ms | %d 行\n", fieldCount, res2.avgTimeMs, res2.rowCount);
                    allResults.add(new BenchmarkResult(fieldCount, tw.name, "降采样聚合", "Lindorm SQL Pivot 聚合", res2.avgTimeMs, res2.rowCount));

                    // 3. Lindorm PREDOWNSAMPLE Hint + 虚拟线程 Client Pivot
                    TestExec res3 = runMultiRounds(() -> testLindormClientPivotPreDownsample(tw, metrics), ROUNDS);
                    System.out.printf("   - Lindorm PREDOWNSAMPLE 虚拟线程Pivot: 均值 %4d ms | %d 行\n", res3.avgTimeMs, res3.rowCount);
                    allResults.add(new BenchmarkResult(fieldCount, tw.name, "降采样聚合", "Lindorm PREDOWNSAMPLE 虚拟线程Pivot", res3.avgTimeMs, res3.rowCount));

                } else {
                    // 1. InfluxDB 明细
                    TestExec res1 = runMultiRounds(() -> testInfluxDetail(tw, metrics), ROUNDS);
                    System.out.printf("   - InfluxDB 原生宽表 SELECT(%d字段):   均值 %4d ms | %d 行\n", fieldCount, res1.avgTimeMs, res1.rowCount);
                    allResults.add(new BenchmarkResult(fieldCount, tw.name, "明细点拉取", "InfluxDB 原生宽表 SELECT", res1.avgTimeMs, res1.rowCount));

                    // 2. Lindorm 窄表 SELECT * (指定 metric 范围)
                    TestExec res2 = runMultiRounds(() -> testLindormNarrow(tw, metrics), ROUNDS);
                    System.out.printf("   - Lindorm 窄表 SELECT * (%d字段):     均值 %4d ms | %d 行 K-V\n", fieldCount, res2.avgTimeMs, res2.rowCount);
                    allResults.add(new BenchmarkResult(fieldCount, tw.name, "明细点拉取", "Lindorm 窄表 SELECT *", res2.avgTimeMs, res2.rowCount));

                    // 3. Lindorm SQL Pivot 还原原宽表
                    TestExec res3 = runMultiRounds(() -> testLindormSqlPivot(tw, metrics), ROUNDS);
                    System.out.printf("   - Lindorm SQL Pivot 还原(%d字段):     均值 %4d ms | %d 行宽表\n", fieldCount, res3.avgTimeMs, res3.rowCount);
                    allResults.add(new BenchmarkResult(fieldCount, tw.name, "明细点拉取", "Lindorm SQL Pivot 还原", res3.avgTimeMs, res3.rowCount));

                    // 4. Lindorm 虚拟线程 + 内存 Pivot
                    TestExec res4 = runMultiRounds(() -> testLindormClientPivot(tw, metrics), ROUNDS);
                    System.out.printf("   - Lindorm 虚拟线程+内存Pivot(%d并发):  均值 %4d ms | %d 行宽表\n", fieldCount, res4.avgTimeMs, res4.rowCount);
                    allResults.add(new BenchmarkResult(fieldCount, tw.name, "明细点拉取", "Lindorm 虚拟线程+内存Pivot", res4.avgTimeMs, res4.rowCount));
                }
            }
        }

        // 输出阶梯对比终极汇总报告
        printStepSummaryReport(allResults);
    }

    // --------------------------------------------------------------------------------------------------
    //  测试方法具体实现
    // --------------------------------------------------------------------------------------------------

    private static int testInfluxDetail(TimeWindow tw, List<String> metrics) throws Exception {
        String selectFields = String.join(", ", metrics);
        String sql = "SELECT " + selectFields + " FROM " + INFLUX_TABLE + " WHERE id = '" + DEVICE_ID + "' AND time > '" + tw.isoStart + "' AND time < '" + tw.isoEnd + "'";
        JsonNode root = queryInflux(sql);
        return countInfluxRows(root);
    }

    private static int testInfluxAggregation(TimeWindow tw, List<String> metrics) throws Exception {
        String selectFields = metrics.stream().map(m -> "MEAN(" + m + ")").collect(Collectors.joining(", "));
        String sql = "SELECT " + selectFields + " FROM " + INFLUX_TABLE + " WHERE id = '" + DEVICE_ID + "' AND time > '" + tw.isoStart + "' AND time < '" + tw.isoEnd + "' GROUP BY time(1m)";
        JsonNode root = queryInflux(sql);
        return countInfluxRows(root);
    }

    private static int testLindormNarrow(TimeWindow tw, List<String> metrics) throws Exception {
        String inClause = metrics.stream().map(m -> "'" + m + "'").collect(Collectors.joining(", "));
        String sql = "SELECT * FROM device_metrics WHERE id = '" + DEVICE_ID + "' AND metric IN (" + inClause + ") AND time > '" + tw.isoStart + "' AND time < '" + tw.isoEnd + "'";
        return countLindormRows(queryLindorm(sql));
    }

    private static int testLindormSqlPivot(TimeWindow tw, List<String> metrics) throws Exception {
        int totalRows = 0;
        int fieldCount = metrics.size();
        for (int start = 0; start < fieldCount; start += PIVOT_BATCH_SIZE) {
            int end = Math.min(start + PIVOT_BATCH_SIZE, fieldCount);
            List<String> subMetrics = metrics.subList(start, end);
            String sql = buildPivotSqlBatch("MAX", tw.isoStart, tw.isoEnd, subMetrics);
            int rows = countLindormRows(queryLindorm(sql));
            if (rows > totalRows) totalRows = rows;
        }
        return totalRows;
    }

    private static int testLindormPivotAggregation(TimeWindow tw, List<String> metrics) throws Exception {
        int totalRows = 0;
        int fieldCount = metrics.size();
        for (int start = 0; start < fieldCount; start += PIVOT_BATCH_SIZE) {
            int end = Math.min(start + PIVOT_BATCH_SIZE, fieldCount);
            List<String> subMetrics = metrics.subList(start, end);
            String sql = buildPivotSqlBatchAggregation("MAX", tw.isoStart, tw.isoEnd, subMetrics);
            int rows = countLindormRows(queryLindorm(sql));
            if (rows > totalRows) totalRows = rows;
        }
        return totalRows;
    }

    private static int testLindormClientPivot(TimeWindow tw, List<String> metrics) throws Exception {
        Map<Long, Map<String, Object>> wideMap = new ConcurrentHashMap<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<Void>> futures = metrics.stream().map(metric -> CompletableFuture.runAsync(() -> {
                String sql = "SELECT v, time FROM device_metrics WHERE id = '" + DEVICE_ID + "' AND metric = '" + metric + "' AND time > '" + tw.isoStart + "' AND time < '" + tw.isoEnd + "'";
                try {
                    JsonNode root = queryLindorm(sql);
                    if (root != null && root.has("rows")) {
                        for (JsonNode row : root.get("rows")) {
                            double val = row.get(0).asDouble();
                            long ts = row.get(1).asLong();
                            wideMap.computeIfAbsent(ts, k -> new ConcurrentHashMap<>()).put(metric, val);
                        }
                    }
                } catch (Exception e) {}
            }, executor)).collect(Collectors.toList());
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        }
        return wideMap.size();
    }

    private static int testLindormClientPivotPreDownsample(TimeWindow tw, List<String> metrics) throws Exception {
        Map<Long, Map<String, Object>> wideMap = new ConcurrentHashMap<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<Void>> futures = metrics.stream().map(metric -> CompletableFuture.runAsync(() -> {
                String sql = "SELECT /*+ PREDOWNSAMPLE */ time, FIRST(v) as v FROM device_metrics WHERE id = '" + DEVICE_ID + "' AND metric = '" + metric + "' AND time > '" + tw.isoStart + "' AND time < '" + tw.isoEnd + "' SAMPLE BY 1m FILL NULL";
                try {
                    JsonNode root = queryLindorm(sql);
                    if (root != null && root.has("rows")) {
                        for (JsonNode row : root.get("rows")) {
                            long ts = row.get(0).asLong();
                            double val = row.get(1).asDouble();
                            wideMap.computeIfAbsent(ts, k -> new ConcurrentHashMap<>()).put(metric, val);
                        }
                    }
                } catch (Exception e) {}
            }, executor)).collect(Collectors.toList());
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        }
        return wideMap.size();
    }

    private static String buildPivotSqlBatch(String aggFunc, String isoStart, String isoEnd, List<String> subMetrics) {
        StringBuilder sb = new StringBuilder(10000);
        sb.append("SELECT time");
        for (String m : subMetrics) {
            sb.append(", ").append(aggFunc).append("(CASE WHEN metric = '").append(m).append("' THEN v ELSE NULL END) AS ").append(m);
        }
        String inClause = subMetrics.stream().map(m -> "'" + m + "'").collect(Collectors.joining(", "));
        sb.append(" FROM device_metrics WHERE id = '").append(DEVICE_ID)
          .append("' AND metric IN (").append(inClause).append(")")
          .append(" AND time > '").append(isoStart).append("' AND time < '").append(isoEnd).append("' GROUP BY time");
        return sb.toString();
    }

    private static String buildPivotSqlBatchAggregation(String aggFunc, String isoStart, String isoEnd, List<String> subMetrics) {
        StringBuilder sb = new StringBuilder(10000);
        sb.append("SELECT time");
        for (String m : subMetrics) {
            sb.append(", ").append(aggFunc).append("(CASE WHEN metric = '").append(m).append("' THEN v ELSE NULL END) AS ").append(m);
        }
        String inClause = subMetrics.stream().map(m -> "'" + m + "'").collect(Collectors.joining(", "));
        sb.append(" FROM device_metrics WHERE id = '").append(DEVICE_ID)
          .append("' AND metric IN (").append(inClause).append(")")
          .append(" AND time > '").append(isoStart).append("' AND time < '").append(isoEnd).append("' GROUP BY time");
        return sb.toString();
    }

    // --------------------------------------------------------------------------------------------------
    //  HTTP 与工具辅助
    // --------------------------------------------------------------------------------------------------

    private static JsonNode queryInflux(String sql) throws Exception {
        String encodedQuery = URLEncoder.encode(sql, StandardCharsets.UTF_8);
        String url = INFLUX_URL + "&q=" + encodedQuery + "&epoch=ms";
        HttpRequest request = HttpRequest.newBuilder().uri(URI.create(url)).header("Authorization", INFLUX_AUTH).GET().build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) return null;
        return mapper.readTree(response.body());
    }

    private static JsonNode queryLindorm(String sql) throws Exception {
        HttpRequest request = HttpRequest.newBuilder().uri(URI.create(LINDORM_URL)).header("Authorization", LINDORM_AUTH).header("Content-Type", "text/plain").header("Accept", "application/json").POST(HttpRequest.BodyPublishers.ofString(sql)).build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            String err = response.body();
            String snippet = err != null ? err.substring(0, Math.min(err.length(), 300)) : "(empty)";
            System.err.printf("  [Lindorm Error HTTP %d] SQL: %s | Response: %s\n", response.statusCode(), sql.substring(0, Math.min(sql.length(), 100)), snippet);
            return null;
        }
        return mapper.readTree(response.body());
    }

    private static int countInfluxRows(JsonNode root) {
        if (root == null || !root.has("results")) return 0;
        int count = 0;
        for (JsonNode res : root.get("results")) {
            if (res.has("series")) {
                for (JsonNode s : res.get("series")) {
                    if (s.has("values")) count += s.get("values").size();
                }
            }
        }
        return count;
    }

    private static int countLindormRows(JsonNode root) {
        if (root == null || !root.has("rows")) return 0;
        return root.get("rows").size();
    }

    @FunctionalInterface
    interface TestSupplier {
        int run() throws Exception;
    }

    static class TestExec {
        long avgTimeMs;
        int rowCount;
        TestExec(long avgTimeMs, int rowCount) { this.avgTimeMs = avgTimeMs; this.rowCount = rowCount; }
    }

    private static TestExec runMultiRounds(TestSupplier supplier, int rounds) throws Exception {
        long totalMs = 0;
        int rows = 0;
        for (int i = 0; i < rounds; i++) {
            long start = System.currentTimeMillis();
            rows = supplier.run();
            long elapsed = System.currentTimeMillis() - start;
            totalMs += elapsed;
        }
        return new TestExec(totalMs / rounds, rows);
    }

    static class TimeWindow {
        String name; String isoStart; String isoEnd; boolean isDownsample;
        TimeWindow(String name, String isoStart, String isoEnd, boolean isDownsample) {
            this.name = name; this.isoStart = isoStart; this.isoEnd = isoEnd; this.isDownsample = isDownsample;
        }
    }

    static class BenchmarkResult {
        int fieldCount;
        String timeWindow;
        String category;
        String planName;
        long timeMs;
        int rowCount;
        BenchmarkResult(int fieldCount, String tw, String cat, String p, long t, int r) {
            this.fieldCount = fieldCount; this.timeWindow = tw; this.category = cat; this.planName = p; this.timeMs = t; this.rowCount = r;
        }
    }

    private static void printStepSummaryReport(List<BenchmarkResult> results) {
        System.out.println("\n==========================================================================================================================================");
        System.out.println(" 📊 InfluxDB vs Lindorm 宽表字段阶梯 (50 / 100 / 200 / 300 / 500 字段) 性能对比终极汇总报告");
        System.out.println("==========================================================================================================================================");
        System.out.printf("| %-8s | %-24s | %-12s | %-36s | %-10s | %-12s | %-16s |\n", "字段规模", "时间窗口", "查询维度", "数据库方案与模式", "耗时(ms)", "返回行数", "相对 InfluxDB");
        System.out.println("|----------|--------------------------|--------------|--------------------------------------|------------|--------------|--------------------|");

        Map<String, Long> baselines = new HashMap<>();
        for (BenchmarkResult r : results) {
            if (r.planName.startsWith("InfluxDB")) {
                baselines.put(r.fieldCount + "_" + r.timeWindow + "_" + r.category, r.timeMs);
            }
        }

        for (BenchmarkResult r : results) {
            long base = baselines.getOrDefault(r.fieldCount + "_" + r.timeWindow + "_" + r.category, r.timeMs);
            String ratio;
            if (r.planName.startsWith("InfluxDB")) {
                ratio = "1.00x (基准标杆)";
            } else {
                double rVal = (double) r.timeMs / (base == 0 ? 1 : base);
                ratio = String.format("%.2fx InfluxDB", rVal);
            }
            System.out.printf("| %-8d | %-24s | %-12s | %-36s | %-10d | %-12d | %-16s |\n", r.fieldCount, r.timeWindow, r.category, r.planName, r.timeMs, r.rowCount, ratio);
        }
        System.out.println("==========================================================================================================================================");
    }
}