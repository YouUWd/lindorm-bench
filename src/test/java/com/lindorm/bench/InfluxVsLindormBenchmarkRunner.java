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

/**
 * InfluxDB vs Lindorm 多维度 (时间范围、明细/聚合) 性能对比基准测试
 */
public class InfluxVsLindormBenchmarkRunner {

    // 1. 源端 InfluxDB 配置
    private static final String INFLUX_URL = "http://192.168.60.251:8086/query?db=jiuding_2025";
    private static final String INFLUX_AUTH = "Basic " + Base64.getEncoder().encodeToString("user_jiuding:Aa123456_root=".getBytes(StandardCharsets.UTF_8));

    // 2. 目标端 Lindorm TSDB 配置
    private static final String LINDORM_URL = "http://ld-bp118x178f669j470-proxy-tsdb-pub.lindorm.rds.aliyuncs.com:8242/api/v2/sql?database=jdec";
    private static final String LINDORM_AUTH = "Basic " + Base64.getEncoder().encodeToString("root:".getBytes(StandardCharsets.UTF_8));

    private static final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15)).build();
    private static final ObjectMapper mapper = new ObjectMapper();

    // 常用指标列
    private static final List<String> METRICS = List.of("h1","h2","h3","h4","h5","h6","h7","h8","h9","h10");
    private static final String DEVICE_ID = "240048";
    private static final String INFLUX_TABLE = "device_msg_8_1";

    public static void main(String[] args) throws Exception {
        System.out.println("==========================================================================================================");
        System.out.println(" 🚀 InfluxDB vs Lindorm TSDB 多维度 (时间窗口 / 明细点 / 聚合计算) 性能对比测试");
        System.out.println("==========================================================================================================");

        // 预热
        System.out.println("\n[预热阶段] 建立长连接与 JVM 预热...");
        try {
            queryInflux("SELECT h1 FROM " + INFLUX_TABLE + " WHERE id = '" + DEVICE_ID + "' LIMIT 1");
            queryLindorm("SELECT metric FROM device_metrics WHERE id = '" + DEVICE_ID + "' LIMIT 1");
            System.out.println(" => 预热完成！");
        } catch (Exception e) {
            System.out.println(" => 预热跳过: " + e.getMessage());
        }

        // 定义对比的时间窗口
        List<TimeWindow> windows = List.of(
            new TimeWindow("1 分钟 (1-Min)", "2025-01-03 00:00:00", "2025-01-03 00:01:00", "2025-01-03T00:00:00+08:00", "2025-01-03T00:01:00+08:00"),
            new TimeWindow("1 小时 (1-Hour)", "2025-01-03 00:00:00", "2025-01-03 01:00:00", "2025-01-03T00:00:00+08:00", "2025-01-03T01:00:00+08:00"),
            new TimeWindow("1 全天 (24-Hours)", "2025-01-03 00:00:00", "2025-01-04 00:00:00", "2025-01-03T00:00:00+08:00", "2025-01-04T00:00:00+08:00")
        );

        List<BenchmarkResult> results = new ArrayList<>();

        int ROUNDS = 5;
        System.out.println(" ℹ️ 每个测试场景均自动压测 " + ROUNDS + " 轮，并取平均耗时 (Average Latency)\n");

        for (TimeWindow tw : windows) {
            System.out.println("\n--------------------------------------------------------------------------------------------------");
            System.out.println(" 🕒 【测试时间维度】: " + tw.name);
            System.out.println("--------------------------------------------------------------------------------------------------");

            // 1. 明细点查询
            System.out.println("\n  [1. 明细点数据拉取对比 (Raw Detail Query - 5轮均值)]");
            
            // 1.1 InfluxDB 原生宽表明细
            TestExec res1 = runMultiRounds(() -> testInfluxDetail(tw), ROUNDS);
            System.out.printf("   - InfluxDB 原生宽表明细:   5轮平均耗时 %4d ms | 返回 %d 行宽表数据\n", res1.avgTimeMs, res1.rowCount);
            results.add(new BenchmarkResult(tw.name, "1. 原生明细点拉取", "InfluxDB 原生宽表", res1.avgTimeMs, res1.rowCount));

            // 1.2 Lindorm 窄表批量 IN 查询
            TestExec res2 = runMultiRounds(() -> testLindormNarrowIn(tw), ROUNDS);
            System.out.printf("   - Lindorm 窄表批量 IN 条件: 5轮平均耗时 %4d ms | 返回 %d 行 K-V 数据\n", res2.avgTimeMs, res2.rowCount);
            results.add(new BenchmarkResult(tw.name, "1. 原生明细点拉取", "Lindorm 窄表 IN 查询", res2.avgTimeMs, res2.rowCount));

            // 1.3 Lindorm 引擎端 SQL Pivot 还原原宽表
            TestExec res3 = runMultiRounds(() -> testLindormSqlPivot(tw), ROUNDS);
            System.out.printf("   - Lindorm 引擎 SQL Pivot:  5轮平均耗时 %4d ms | 返回 %d 行原宽表结构\n", res3.avgTimeMs, res3.rowCount);
            results.add(new BenchmarkResult(tw.name, "1. 原生明细点拉取", "Lindorm 引擎 SQL Pivot", res3.avgTimeMs, res3.rowCount));

            // 1.4 Lindorm JDK 21 虚拟线程 + 内存 Pivot 还原原宽表
            TestExec res4 = runMultiRounds(() -> testLindormClientPivot(tw), ROUNDS);
            System.out.printf("   - Lindorm 虚拟线程+内存 Pivot: 5轮平均耗时 %4d ms | 组装 %d 行原宽表结构\n", res4.avgTimeMs, res4.rowCount);
            results.add(new BenchmarkResult(tw.name, "1. 原生明细点拉取", "Lindorm 虚拟线程+内存 Pivot", res4.avgTimeMs, res4.rowCount));

            // 2. 降采样聚合查询 (1分钟 MEAN/FIRST 降采样)
            System.out.println("\n  [2. 降采样聚合查询对比 (1分钟预降采样 PREDOWNSAMPLE / SAMPLE BY 1m - 5轮均值)]");

            // 2.1 InfluxDB 原生宽表聚合
            TestExec res5 = runMultiRounds(() -> testInfluxAggregation(tw), ROUNDS);
            System.out.printf("   - InfluxDB 原生宽表聚合:   5轮平均耗时 %4d ms | 返回 %d 行聚合点\n", res5.avgTimeMs, res5.rowCount);
            results.add(new BenchmarkResult(tw.name, "2. 1分钟降采样聚合", "InfluxDB 原生宽表聚合", res5.avgTimeMs, res5.rowCount));

            // 2.2 Lindorm 引擎端 SQL Pivot 聚合 (常规 GROUP BY)
            TestExec res6 = runMultiRounds(() -> testLindormPivotAggregation(tw), ROUNDS);
            System.out.printf("   - Lindorm SQL Pivot 聚合: 5轮平均耗时 %4d ms | 返回 %d 行原宽表聚合点\n", res6.avgTimeMs, res6.rowCount);
            results.add(new BenchmarkResult(tw.name, "2. 1分钟降采样聚合", "Lindorm SQL Pivot 聚合", res6.avgTimeMs, res6.rowCount));

            // 2.3 Lindorm 预降采样 Hint + SAMPLE BY 1m 引擎查询
            TestExec res7 = runMultiRounds(() -> testLindormPreDownsampleHint(tw), ROUNDS);
            System.out.printf("   - Lindorm PREDOWNSAMPLE Hint+SAMPLE BY: 5轮平均耗时 %4d ms | 返回 %d 行降采样点\n", res7.avgTimeMs, res7.rowCount);
            results.add(new BenchmarkResult(tw.name, "2. 1分钟降采样聚合", "Lindorm PREDOWNSAMPLE Hint+SAMPLE BY", res7.avgTimeMs, res7.rowCount));

            // 2.4 Lindorm 预降采样 Hint + 虚拟线程并发内存 Pivot
            TestExec res8 = runMultiRounds(() -> testLindormClientPivotPreDownsample(tw), ROUNDS);
            System.out.printf("   - Lindorm PREDOWNSAMPLE 虚拟线程+内存 Pivot: 5轮平均耗时 %4d ms | 组装 %d 行原宽表\n", res8.avgTimeMs, res8.rowCount);
            results.add(new BenchmarkResult(tw.name, "2. 1分钟降采样聚合", "Lindorm PREDOWNSAMPLE 虚拟线程+内存 Pivot", res8.avgTimeMs, res8.rowCount));
        }

        // 最终多维度汇总报告
        printSummaryReport(results);
    }

    // --------------------------------------------------------------------------------------------------
    //  测试方法具体实现
    // --------------------------------------------------------------------------------------------------

    private static int testInfluxDetail(TimeWindow tw) throws Exception {
        String sql = "SELECT h1,h2,h3,h4,h5,h6,h7,h8,h9,h10 FROM " + INFLUX_TABLE + " WHERE id = '" + DEVICE_ID + "' and time >= '" + tw.startTimeStr + "' and time < '" + tw.endTimeStr + "'";
        JsonNode root = queryInflux(sql);
        return countInfluxRows(root);
    }

    private static int testInfluxAggregation(TimeWindow tw) throws Exception {
        String sql = "SELECT MEAN(h1),MEAN(h2),MEAN(h3),MEAN(h4),MEAN(h5),MEAN(h6),MEAN(h7),MEAN(h8),MEAN(h9),MEAN(h10) FROM " + INFLUX_TABLE + " WHERE id = '" + DEVICE_ID + "' and time >= '" + tw.startTimeStr + "' and time < '" + tw.endTimeStr + "' GROUP BY time(1m)";
        JsonNode root = queryInflux(sql);
        return countInfluxRows(root);
    }

    private static int testLindormNarrowIn(TimeWindow tw) throws Exception {
        String sql = "SELECT metric, v, time FROM device_metrics WHERE id = '" + DEVICE_ID + "' AND metric IN ('h1','h2','h3','h4','h5','h6','h7','h8','h9','h10') AND time >= '" + tw.isoStart + "' AND time < '" + tw.isoEnd + "'";
        return countLindormRows(queryLindorm(sql));
    }

    private static int testLindormSqlPivot(TimeWindow tw) throws Exception {
        String sql = """
                     SELECT time,
                         MAX(CASE WHEN metric = 'h1' THEN v ELSE NULL END) AS h1,
                         MAX(CASE WHEN metric = 'h2' THEN v ELSE NULL END) AS h2,
                         MAX(CASE WHEN metric = 'h3' THEN v ELSE NULL END) AS h3,
                         MAX(CASE WHEN metric = 'h4' THEN v ELSE NULL END) AS h4,
                         MAX(CASE WHEN metric = 'h5' THEN v ELSE NULL END) AS h5,
                         MAX(CASE WHEN metric = 'h6' THEN v ELSE NULL END) AS h6,
                         MAX(CASE WHEN metric = 'h7' THEN v ELSE NULL END) AS h7,
                         MAX(CASE WHEN metric = 'h8' THEN v ELSE NULL END) AS h8,
                         MAX(CASE WHEN metric = 'h9' THEN v ELSE NULL END) AS h9,
                         MAX(CASE WHEN metric = 'h10' THEN v ELSE NULL END) AS h10
                     FROM device_metrics 
                     WHERE id = '%s' AND time >= '%s' AND time < '%s'
                     GROUP BY time
                     """.formatted(DEVICE_ID, tw.isoStart, tw.isoEnd);
        return countLindormRows(queryLindorm(sql));
    }

    private static int testLindormClientPivot(TimeWindow tw) throws Exception {
        Map<Long, Map<String, Object>> wideMap = new ConcurrentHashMap<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<Void>> futures = METRICS.stream().map(metric -> CompletableFuture.runAsync(() -> {
                String sql = "SELECT v, time FROM device_metrics WHERE id = '%s' AND metric = '%s' AND time >= '%s' AND time < '%s'".formatted(DEVICE_ID, metric, tw.isoStart, tw.isoEnd);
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

    // 2.2 Lindorm 引擎端 SQL Pivot 聚合 (常规 GROUP BY)
    private static int testLindormPivotAggregation(TimeWindow tw) throws Exception {
        String sql = """
                     SELECT time,
                         AVG(CASE WHEN metric = 'h1' THEN v ELSE NULL END) AS h1,
                         AVG(CASE WHEN metric = 'h2' THEN v ELSE NULL END) AS h2,
                         AVG(CASE WHEN metric = 'h3' THEN v ELSE NULL END) AS h3,
                         AVG(CASE WHEN metric = 'h4' THEN v ELSE NULL END) AS h4,
                         AVG(CASE WHEN metric = 'h5' THEN v ELSE NULL END) AS h5,
                         AVG(CASE WHEN metric = 'h6' THEN v ELSE NULL END) AS h6,
                         AVG(CASE WHEN metric = 'h7' THEN v ELSE NULL END) AS h7,
                         AVG(CASE WHEN metric = 'h8' THEN v ELSE NULL END) AS h8,
                         AVG(CASE WHEN metric = 'h9' THEN v ELSE NULL END) AS h9,
                         AVG(CASE WHEN metric = 'h10' THEN v ELSE NULL END) AS h10
                     FROM device_metrics 
                     WHERE id = '%s' AND time >= '%s' AND time < '%s'
                     GROUP BY time
                     """.formatted(DEVICE_ID, tw.isoStart, tw.isoEnd);
        return countLindormRows(queryLindorm(sql));
    }

    // 2.3 Lindorm 预降采样 Hint + SAMPLE BY 1m 引擎加持查询
    private static int testLindormPreDownsampleHint(TimeWindow tw) throws Exception {
        String sql = """
                     SELECT /*+ PREDOWNSAMPLE */ time, metric, 
                            FIRST(v) as v
                     FROM device_metrics 
                     WHERE id = '%s' 
                       AND metric IN ('h1','h2','h3','h4','h5','h6','h7','h8','h9','h10') 
                       AND time >= '%s' 
                       AND time < '%s'
                     SAMPLE BY 1m
                     """.formatted(DEVICE_ID, tw.isoStart, tw.isoEnd);
        return countLindormRows(queryLindorm(sql));
    }

    // 2.4 Lindorm 预降采样 Hint + 虚拟线程并发内存 Pivot
    private static int testLindormClientPivotPreDownsample(TimeWindow tw) throws Exception {
        Map<Long, Map<String, Object>> wideMap = new ConcurrentHashMap<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<Void>> futures = METRICS.stream().map(metric -> CompletableFuture.runAsync(() -> {
                String sql = """
                             SELECT /*+ PREDOWNSAMPLE */ time, FIRST(v) as v 
                             FROM device_metrics 
                             WHERE id = '%s' AND metric = '%s' AND time >= '%s' AND time < '%s' 
                             SAMPLE BY 1m
                             """.formatted(DEVICE_ID, metric, tw.isoStart, tw.isoEnd);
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

    // --------------------------------------------------------------------------------------------------
    //  HTTP 请求辅助方法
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
        if (response.statusCode() != 200) return null;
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
        TestExec(long avgTimeMs, int rowCount) {
            this.avgTimeMs = avgTimeMs;
            this.rowCount = rowCount;
        }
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

    // --------------------------------------------------------------------------------------------------
    //  辅助类定义与报告输出
    // --------------------------------------------------------------------------------------------------

    static class TimeWindow {
        String name;
        String startTimeStr;
        String endTimeStr;
        String isoStart;
        String isoEnd;
        TimeWindow(String name, String s, String e, String isoS, String isoE) {
            this.name = name; this.startTimeStr = s; this.endTimeStr = e; this.isoStart = isoS; this.isoEnd = isoE;
        }
    }

    static class BenchmarkResult {
        String timeWindow;
        String category;
        String planName;
        long timeMs;
        int rowCount;
        BenchmarkResult(String tw, String cat, String p, long t, int r) {
            this.timeWindow = tw; this.category = cat; this.planName = p; this.timeMs = t; this.rowCount = r;
        }
    }

    private static void printSummaryReport(List<BenchmarkResult> results) {
        System.out.println("\n==================================================================================================================================");
        System.out.println(" 📊 InfluxDB vs Lindorm 多维度 (时间窗口 / 明细点 / 聚合计算) 终极对比报告 (InfluxDB 标杆基准 1.0x)");
        System.out.println("==================================================================================================================================");
        System.out.printf("| %-16s | %-22s | %-30s | %-10s | %-12s | %-16s |\n", "时间窗口", "查询类型维度", "数据库方案与模式", "耗时(ms)", "返回/组装行数", "相对 InfluxDB 基准");
        System.out.println("|------------------|------------------------|--------------------------------|------------|--------------|--------------------|");
        
        // 按时间窗口和查询类型分组，计算 InfluxDB 基准
        Map<String, Long> baselines = new HashMap<>();
        for (BenchmarkResult r : results) {
            if (r.planName.startsWith("InfluxDB")) {
                baselines.put(r.timeWindow + "_" + r.category, r.timeMs);
            }
        }

        for (BenchmarkResult r : results) {
            long base = baselines.getOrDefault(r.timeWindow + "_" + r.category, r.timeMs);
            String ratio;
            if (r.planName.startsWith("InfluxDB")) {
                ratio = "1.00x (基准标杆)";
            } else {
                double rVal = (double) r.timeMs / (base == 0 ? 1 : base);
                ratio = String.format("%.2fx InfluxDB", rVal);
            }
            System.out.printf("| %-16s | %-22s | %-30s | %-10d | %-12d | %-16s |\n", r.timeWindow, r.category, r.planName, r.timeMs, r.rowCount, ratio);
        }
        System.out.println("==================================================================================================================================");
    }
}
