package com.lindorm.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

/**
 * 验证窄表模拟原宽表功能及性能对比基准测试
 */
public class ConcurrentQueryBenchmark {

    // Lindorm TSDB HTTP SQL 查询接口
    private static final String URL = "http://ld-bp118x178f669j470-proxy-tsdb-pub.lindorm.rds.aliyuncs.com:8242/api/v2/sql?database=jdec";
    private static final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        System.out.println("=================================================================");
        System.out.println(" 🚀 Lindorm TSDB 窄表还原【原宽表功能】与性能基准对比测试");
        System.out.println("=================================================================");
        
        // 阶段 1: 纯网络连接和 JVM 预热
        System.out.println("\n[预热阶段] 网络 TCP 握手与 JVM 类加载...");
        try {
            long startNet = System.currentTimeMillis();
            sendQueryJson("select metric FROM device_metrics limit 1");
            long endNet = System.currentTimeMillis();
            System.out.println(" => 初始握手耗时: " + (endNet - startNet) + " ms");
        } catch (Exception e) {}

        // 阶段 2: 目标数据冷读 (预热 Lindorm 磁盘缓存)
        System.out.println("\n[冷读阶段] Lindorm 底层数据块预热...");
        try {
            long start0 = System.currentTimeMillis();
            runPlanA_InQuery();
            long end0 = System.currentTimeMillis();
            System.out.println(" => 数据冷读耗时: " + (end0 - start0) + " ms\n");
        } catch (Exception e) {}

        // -----------------------------------------------------------------
        // 测试 1: 传统 IN 子句查询 (获取窄表流)
        // -----------------------------------------------------------------
        System.out.println("-----------------------------------------------------------------");
        System.out.println("【方案 1】窄表批量 IN 条件查询 (SELECT metric, v FROM device_metrics)");
        long start1 = System.currentTimeMillis();
        int rows1 = runPlanA_InQuery();
        long time1 = System.currentTimeMillis() - start1;
        System.out.println(" => 耗时: " + time1 + " ms | 返回行数: " + rows1);

        // -----------------------------------------------------------------
        // 测试 2: 引擎端 CASE WHEN 行转列 (还原原宽表)
        // -----------------------------------------------------------------
        System.out.println("\n-----------------------------------------------------------------");
        System.out.println("【方案 2】Lindorm 引擎端 Pivot 还原原宽表 (CASE WHEN + GROUP BY time)");
        long start2 = System.currentTimeMillis();
        int rows2 = runPlanB_PivotQuery();
        long time2 = System.currentTimeMillis() - start2;
        System.out.println(" => 耗时: " + time2 + " ms | 返回原宽表结构行数: " + rows2);

        // -----------------------------------------------------------------
        // 测试 3: JDK 21 虚拟线程 + 客户端内存 Pivot 还原原宽表
        // -----------------------------------------------------------------
        System.out.println("\n-----------------------------------------------------------------");
        System.out.println("【方案 3】JDK 21 虚拟线程并发拆分 + 客户端内存还原原宽表");
        long start3 = System.currentTimeMillis();
        Map<Long, Map<String, Object>> wideTable = runPlanC_ClientSidePivotQuery();
        long time3 = System.currentTimeMillis() - start3;
        System.out.println(" => 耗时: " + time3 + " ms | 组装原宽表结构行数: " + wideTable.size());

        // -----------------------------------------------------------------
        // 性能对比报告汇总
        // -----------------------------------------------------------------
        System.out.println("\n=================================================================");
        System.out.println(" 📊 窄表还原【原宽表功能】性能对比报告总结");
        System.out.println("=================================================================");
        System.out.printf("| %-28s | %-10s | %-12s | %-15s |\n", "方案名称", "查询耗时(ms)", "返回/组装行数", "结果数据格式");
        System.out.println("|------------------------------|------------|--------------|-----------------|");
        System.out.printf("| 方案1: 窄表批量 IN 查询        | %-10d | %-12d | 窄表多行 (k-v)   |\n", time1, rows1);
        System.out.printf("| 方案2: 引擎端 SQL 行转列 Pivot  | %-10d | %-12d | 100%% 原宽表结构  |\n", time2, rows2);
        System.out.printf("| 方案3: 虚拟线程+客户端内存 Pivot| %-10d | %-12d | 100%% 原宽表结构  |\n", time3, wideTable.size());
        System.out.println("=================================================================\n");
    }

    /**
     * 方案 1: 窄表批量 IN 查询
     */
    private static int runPlanA_InQuery() throws Exception {
        String sql = """
                     SELECT metric, v, time FROM device_metrics 
                     WHERE id = '220355' 
                     AND metric IN ('h1','h2','h3','h4','h5','h6','h7','h8','h9','h10') 
                     AND time >= '2025-01-03T00:00:00+08:00' AND time < '2025-01-04T00:00:00+08:00'
                     """;
        return sendQueryAndGetCount(sql);
    }

    /**
     * 方案 2: Lindorm 引擎端原生 Pivot (使用 CASE WHEN + GROUP BY time 将窄表直接拼为原宽表格式)
     */
    private static int runPlanB_PivotQuery() throws Exception {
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
                     AND time >= '2025-01-03T00:00:00+08:00' AND time < '2025-01-04T00:00:00+08:00'
                     GROUP BY time
                     """;
        return sendQueryAndGetCount(sql);
    }

    /**
     * 方案 3: JDK 21 虚拟线程并发查询 10 个指标，并在客户端内存组装为【原宽表对象】
     */
    private static Map<Long, Map<String, Object>> runPlanC_ClientSidePivotQuery() throws Exception {
        List<String> metrics = List.of("h1","h2","h3","h4","h5","h6","h7","h8","h9","h10");
        
        // 用于存储拼装后的原宽表数据: Map<Timestamp, Map<FieldName, Value>>
        Map<Long, Map<String, Object>> wideTableMap = new ConcurrentHashMap<>();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<Void>> futures = metrics.stream()
                .map(metric -> CompletableFuture.runAsync(() -> {
                    String sql = """
                                 SELECT v, time FROM device_metrics 
                                 WHERE id = '220355' 
                                 AND metric = '%s' 
                                 AND time >= '2025-01-03T00:00:00+08:00' AND time < '2025-01-04T00:00:00+08:00'
                                 """.formatted(metric);
                    try {
                        JsonNode root = sendQueryJson(sql);
                        if (root != null && root.has("rows")) {
                            for (JsonNode row : root.get("rows")) {
                                double val = row.get(0).asDouble();
                                long ts = row.get(1).asLong();

                                // 在客户端内存中微秒级组装原宽表整行数据
                                wideTableMap.computeIfAbsent(ts, k -> new ConcurrentHashMap<>()).put(metric, val);
                            }
                        }
                    } catch (Exception e) {
                        // ignore
                    }
                }, executor))
                .collect(Collectors.toList());

            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        }
        return wideTableMap;
    }

    private static int sendQueryAndGetCount(String sql) throws Exception {
        JsonNode root = sendQueryJson(sql);
        if (root != null && root.has("rows")) {
            return root.get("rows").size();
        }
        return 0;
    }

    private static JsonNode sendQueryJson(String sql) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(URL))
                .header("Content-Type", "text/plain")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(sql))
                .build();

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            return null;
        }
        return mapper.readTree(response.body());
    }
}
