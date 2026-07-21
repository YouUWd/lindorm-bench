package com.lindorm.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

/**
 * 验证窄表多指标并发查询性能的基准测试
 */
public class ConcurrentQueryBenchmark {

    // Lindorm TSDB HTTP SQL 查询接口
    private static final String URL = "http://ld-bp118x178f669j470-proxy-tsdb-pub.lindorm.rds.aliyuncs.com:8242/api/v2/sql?database=jdec";
    private static final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        System.out.println("=========================================");
        System.out.println("开始 Lindorm TSDB 窄表查询性能对比测试...");
        System.out.println("=========================================");
        
        // 阶段 1: 纯网络连接和 JVM 预热 (发送一个极小查询，只测网络握手和类加载)
        System.out.println("\n[阶段 1] 网络 TCP 握手与 JVM 类加载开销 (极小查询)...");
        try {
            long startNet = System.currentTimeMillis();
            sendQuery("select metric FROM device_metrics limit 1");
            long endNet = System.currentTimeMillis();
            System.out.println("=> TCP/JVM 初始化耗时: " + (endNet - startNet) + " ms\n");
        } catch (Exception e) {}

        // 阶段 2: 真正的目标数据冷读 (此时网络已通，纯测 Lindorm 从磁盘读取目标设备数据块的开销)
        System.out.println("[阶段 2] Lindorm 底层磁盘数据块冷加载 (首次拉取全天数据)...");
        try {
            long start0 = System.currentTimeMillis();
            runInQuery();
            long end0 = System.currentTimeMillis();
            System.out.println("=> 数据冷读(Disk IO)及计算耗时: " + (end0 - start0) + " ms\n");
        } catch (Exception e) {
            System.err.println("冷读查询失败: " + e.getMessage());
        }

        System.out.println("\n[测试 1] 传统 IN 子句单次大查询...");
        long start1 = System.currentTimeMillis();
        runInQuery();
        long end1 = System.currentTimeMillis();
        System.out.println("=> IN 子句查询总耗时: " + (end1 - start1) + " ms\n");
        
        System.out.println("\n[方案 A] 客户端 Java 虚拟线程并发拆分查询...");
        try {
            long start2 = System.currentTimeMillis();
            runPlanA_ConcurrentQueries();
            long end2 = System.currentTimeMillis();
            System.out.println("=> 方案 A 并发拆分查询总耗时: " + (end2 - start2) + " ms\n");
        } catch (Exception e) {
            e.printStackTrace();
        }
        
        System.out.println("\n[方案 B] 引擎端动态行转列 (CASE WHEN Pivot)...");
        try {
            long start3 = System.currentTimeMillis();
            runPlanB_PivotQuery();
            long end3 = System.currentTimeMillis();
            System.out.println("=> 方案 B 原生行转列查询总耗时: " + (end3 - start3) + " ms\n");
        } catch (Exception e) {
            e.printStackTrace();
        }

        System.out.println("=========================================");
        System.out.println("测试完成！");
    }

    private static void runInQuery() throws Exception {
        // 使用一个 IN 子句查询所有 10 个指标
        String sql = """
                     select metric,v FROM device_metrics 
                     WHERE id = '220355' 
                     and metric in ('h1','h2','h3','h4','h5','h6','h7','h8','h9','h10') 
                     and time >= '2026-07-13T00:00:00+08:00' and time < '2026-07-14T00:00:00+08:00'
                     """;
        int count = sendQuery(sql);
        System.out.println("   [IN 查询] 返回数据量: " + count + " 行");
    }

    private static void runPlanA_ConcurrentQueries() throws Exception {
        // 将 IN 子句拆分为 10 个独立的单一指标查询
        List<String> metrics = List.of("h1","h2","h3","h4","h5","h6","h7","h8","h9","h10");
        java.util.concurrent.atomic.AtomicInteger totalCount = new java.util.concurrent.atomic.AtomicInteger(0);
        
        // 使用 Java 21 虚拟线程池
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<Void>> futures = metrics.stream()
                .map(metric -> CompletableFuture.runAsync(() -> {
                    String sql = """
                                 select metric,v FROM device_metrics 
                                 WHERE id = '220355' 
                                 and metric = '%s' 
                                 and time >= '2026-07-13T00:00:00+08:00' and time < '2026-07-14T00:00:00+08:00'
                                 """.formatted(metric);
                    try {
                        int count = sendQuery(sql);
                        totalCount.addAndGet(count);
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }, executor))
                .collect(Collectors.toList());
                
            // 等待所有并发查询完成
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        }
        System.out.println("   [方案 A 并发查询] 合并后返回数据总量: " + totalCount.get() + " 行");
    }

    private static void runPlanB_PivotQuery() throws Exception {
        // 使用 Lindorm 原生支持的 CASE WHEN + GROUP BY 实现行转列 (窄表转宽表)
        String sql = """
                     SELECT 
                         time,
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
                     WHERE id = '220355' 
                     and time >= '2026-07-13T00:00:00+08:00' and time < '2026-07-14T00:00:00+08:00'
                     GROUP BY time
                     """;
        int count = sendQuery(sql);
        System.out.println("   [方案 B Pivot 查询] 返回宽表数据量: " + count + " 行");
    }

    private static int sendQuery(String sql) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(URL))
                .header("Content-Type", "text/plain")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(sql))
                .build();
                
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            System.err.println("SQL 执行失败: HTTP " + response.statusCode() + " - " + response.body());
            return 0;
        }
        
        // 解析 Lindorm SQL 的 JSON 响应
        JsonNode root = mapper.readTree(response.body());
        if (root.has("rows")) {
            return root.get("rows").size();
        }
        return 0;
    }
}
