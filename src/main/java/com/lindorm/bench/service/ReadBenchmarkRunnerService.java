package com.lindorm.bench.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lindorm.bench.model.BenchmarkPlanItem;
import com.lindorm.bench.model.BenchmarkRequest;
import com.lindorm.bench.model.BenchmarkResult;
import com.lindorm.bench.model.ProgressStatus;
import com.lindorm.bench.util.BenchmarkPlanPlanner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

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
import java.util.concurrent.Semaphore;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@Service
public class ReadBenchmarkRunnerService {

    private static final Logger log = LoggerFactory.getLogger(ReadBenchmarkRunnerService.class);
    private static final int PIVOT_BATCH_SIZE = 200;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(30))
            .build();
    private final ObjectMapper mapper = new ObjectMapper();

    private final ProgressStatus status = new ProgressStatus();

    public ProgressStatus getStatus() {
        return status;
    }

    public synchronized boolean startBenchmark(BenchmarkRequest request) {
        if (status.isRunning()) {
            return false;
        }

        status.setRunning(true);
        status.setProgressPercent(0);
        status.setCurrentStage("Starting...");
        status.getLogs().clear();
        status.getResults().clear();
        status.setErrorMessage(null);

        CompletableFuture.runAsync(() -> {
            try {
                executeBenchmark(request);
            } catch (Exception e) {
                log.error("Benchmark execution failed with error", e);
                status.setErrorMessage(e.getMessage());
                status.addLog("❌ 基准压测异常中断: " + e.getMessage());
            } finally {
                status.setRunning(false);
                status.setCurrentStage("Completed");
                status.setProgressPercent(100);
            }
        });

        return true;
    }

    private void executeBenchmark(BenchmarkRequest req) throws Exception {
        logAndProgress("==================================================================================", 0, "Initializing");
        logAndProgress("🚀 启动 Lindorm TSDB vs InfluxDB 读性能多维基准测试", 0, "Initializing");
        logAndProgress("📋 配置概览 | 设备ID: " + req.getDeviceId() + " | Influx表: " + req.getInfluxTable() + " | 字段阶梯: " + req.getFieldCounts() + " | 每场景轮数: " + req.getRounds(), 3, "Initializing");
        logAndProgress("🔗 连接节点 | InfluxDB: " + req.getInfluxUrl() + " | Lindorm: " + req.getLindormUrl(), 5, "Warming up");

        String influxAuth = "Basic " + Base64.getEncoder().encodeToString((req.getInfluxAuthUser() + ":" + req.getInfluxAuthPass()).getBytes(StandardCharsets.UTF_8));
        String lindormAuth = "Basic " + Base64.getEncoder().encodeToString((req.getLindormAuthUser() + ":" + req.getLindormAuthPass()).getBytes(StandardCharsets.UTF_8));

        // 1. 预热阶段
        logAndProgress("🔥 [阶段 0/2] 正在进行 JVM 类加载与 HTTP Keep-Alive 长连接预热...", 7, "Warmup");
        try {
            queryInflux(req.getInfluxUrl(), influxAuth, "SELECT l1 FROM " + req.getInfluxTable() + " WHERE id = '" + req.getDeviceId() + "' LIMIT 1");
            queryLindorm(req.getLindormUrl(), lindormAuth, "SELECT metric FROM device_metrics WHERE id = '" + req.getDeviceId() + "' LIMIT 1");
            logAndProgress("✅ 长连接与 JVM 预热成功！", 10, "Warmup done");
        } catch (Exception e) {
            logAndProgress("⚠️ 预热阶段请求部分跳过: " + e.getMessage(), 10, "Warmup skipped");
        }

        List<BenchmarkResult> allResults = new ArrayList<>();
        List<Integer> fieldCounts = req.getFieldCounts();
        int rounds = req.getRounds();

        // 动态构建递进测试计划 [明细 -> 10s -> 1m -> 5m -> ...]
        List<BenchmarkPlanItem> planItems = BenchmarkPlanPlanner.buildPlan(req.getIsoStart(), req.getIsoEnd());
        logAndProgress("🎯 智能生成 " + planItems.size() + " 个递进采样阶梯测试计划", 12, "Plan Generated");

        int totalSteps = fieldCounts.size() * planItems.size();
        int currentStep = 0;

        // 自动从 InfluxDB 探查真实 Field 名称列表
        List<String> realFields = fetchRealInfluxFields(req.getInfluxUrl(), influxAuth, req.getInfluxTable());
        if (!realFields.isEmpty()) {
            logAndProgress("🔍 动态查明 InfluxDB 真实字段库 (" + realFields.size() + " 个): " + (realFields.size() > 10 ? realFields.subList(0, 10) + "..." : realFields), 11, "Fields Discovered");
        } else {
            logAndProgress("⚠️ 无法探查 InfluxDB 字段，回退至逻辑字段名 (l1...lN)", 11, "Fields Fallback");
        }

        for (int fieldCount : fieldCounts) {
            List<String> metrics;
            if (!realFields.isEmpty()) {
                metrics = realFields.subList(0, Math.min(fieldCount, realFields.size()));
            } else {
                metrics = IntStream.rangeClosed(1, fieldCount).mapToObj(i -> "l" + i).collect(Collectors.toList());
            }

            logAndProgress("----------------------------------------------------------------------------------", 12 + (int)((currentStep / (double)totalSteps) * 85), "Scaling Field " + fieldCount);
            logAndProgress("📦 开启字段规模级别: [" + fieldCount + " 字段规模] (实际选取 " + metrics.size() + " 个真实字段)", 12 + (int)((currentStep / (double)totalSteps) * 85), "Testing " + fieldCount + " fields");

            for (BenchmarkPlanItem item : planItems) {
                currentStep++;
                int pct = 12 + (int) ((currentStep / (double) totalSteps) * 85);
                String sceneName = item.getScenarioName();
                String startStr = item.getIsoStart();
                String endStr = item.getIsoEnd();
                String sampleIntv = item.getDownsamplePolicy().policy();

                if (!item.isDownsampleOnly()) {
                    // 明细点拉取场景
                    logAndProgress("🔹 【" + fieldCount + " 字段】 " + sceneName + " - 开始明细点对比 (多轮均值: " + rounds + " 轮)", pct, sceneName);

                    // 1. InfluxDB Raw
                    logAndProgress("   [InfluxDB] 执行原生宽表 SELECT 明细...", pct, "InfluxDB Raw");
                    TestExec res1 = runMultiRounds(() -> testInfluxDetail(req.getInfluxUrl(), influxAuth, req.getInfluxTable(), req.getDeviceId(), startStr, endStr, metrics), rounds);
                    logAndProgress("   ➜ InfluxDB 原生宽表 SELECT | 平均耗时: " + res1.avgTimeMs + " ms | 返回行数: " + res1.rowCount + " 行", pct, "InfluxDB Raw Done");
                    allResults.add(new BenchmarkResult(fieldCount, sceneName, "明细点拉取", "InfluxDB 原生宽表 SELECT", res1.avgTimeMs, res1.rowCount, "1.00x (基准标杆)"));

                    // 2. Lindorm Narrow
                    logAndProgress("   [Lindorm] 执行窄表 SELECT * 明细...", pct, "Lindorm Narrow");
                    TestExec res2 = runMultiRounds(() -> testLindormNarrow(req.getLindormUrl(), lindormAuth, req.getDeviceId(), startStr, endStr, metrics), rounds);
                    double r2 = (double) res2.avgTimeMs / Math.max(1, res1.avgTimeMs);
                    logAndProgress("   ➜ Lindorm 窄表 SELECT * | 平均耗时: " + res2.avgTimeMs + " ms | 返回行数: " + res2.rowCount + " 行 | 相对耗时比: " + String.format("%.2fx", r2), pct, "Lindorm Narrow Done");
                    allResults.add(new BenchmarkResult(fieldCount, sceneName, "明细点拉取", "Lindorm 窄表 SELECT *", res2.avgTimeMs, res2.rowCount, String.format("%.2fx InfluxDB", r2)));

                    // 3. Lindorm SQL Pivot
                    logAndProgress("   [Lindorm] 执行 SQL 端 CASE WHEN Pivot 还原...", pct, "Lindorm SQL Pivot");
                    TestExec res3 = runMultiRounds(() -> testLindormSqlPivot(req.getLindormUrl(), lindormAuth, req.getDeviceId(), startStr, endStr, metrics), rounds);
                    double r3 = (double) res3.avgTimeMs / Math.max(1, res1.avgTimeMs);
                    logAndProgress("   ➜ Lindorm SQL Pivot 还原 | 平均耗时: " + res3.avgTimeMs + " ms | 返回行数: " + res3.rowCount + " 行 | 相对耗时比: " + String.format("%.2fx", r3), pct, "Lindorm SQL Pivot Done");
                    allResults.add(new BenchmarkResult(fieldCount, sceneName, "明细点拉取", "Lindorm SQL Pivot 还原", res3.avgTimeMs, res3.rowCount, String.format("%.2fx InfluxDB", r3)));

                    // 4. Lindorm Virtual Threads Client Pivot
                    logAndProgress("   [Lindorm] 执行 JDK21 虚拟线程+内存 Pivot 还原 (切片: ≤" + req.getMaxFieldsPerQuery() + " 字段, 信号量并发: " + req.getLindormConcurrency() + ")...", pct, "Lindorm VT Pivot");
                    TestExec res4 = runMultiRounds(() -> testLindormClientPivot(req.getLindormUrl(), lindormAuth, req.getDeviceId(), startStr, endStr, metrics, req.getMaxFieldsPerQuery(), req.getLindormConcurrency()), rounds);
                    double r4 = (double) res4.avgTimeMs / Math.max(1, res1.avgTimeMs);
                    logAndProgress("   ➜ Lindorm 虚拟线程+内存Pivot | 平均耗时: " + res4.avgTimeMs + " ms | 返回行数: " + res4.rowCount + " 行 | 相对耗时比: " + String.format("%.2fx", r4), pct, "Lindorm VT Pivot Done");
                    allResults.add(new BenchmarkResult(fieldCount, sceneName, "明细点拉取", "Lindorm 虚拟线程+内存Pivot", res4.avgTimeMs, res4.rowCount, String.format("%.2fx InfluxDB", r4)));
                } else {
                    // 降采样聚合场景
                    logAndProgress("🔸 【" + fieldCount + " 字段】 " + sceneName + " - 开始降采样聚合对比 (" + rounds + " 轮均值)", pct, sceneName);

                    // 1. InfluxDB Agg
                    logAndProgress("   [InfluxDB] 执行原生 MEAN(" + sampleIntv + ") 降采样聚合...", pct, "InfluxDB Agg");
                    TestExec aRes1 = runMultiRounds(() -> testInfluxAggregation(req.getInfluxUrl(), influxAuth, req.getInfluxTable(), req.getDeviceId(), startStr, endStr, metrics, sampleIntv), rounds);
                    logAndProgress("   ➜ InfluxDB 原生 MEAN 聚合 (" + sampleIntv + ") | 平均耗时: " + aRes1.avgTimeMs + " ms | 返回行数: " + aRes1.rowCount + " 行", pct, "InfluxDB Agg Done");
                    allResults.add(new BenchmarkResult(fieldCount, sceneName, "降采样聚合", "InfluxDB 原生宽表 MEAN (" + sampleIntv + ")", aRes1.avgTimeMs, aRes1.rowCount, "1.00x (基准标杆)"));

                    // 2. Lindorm Pivot Agg
                    logAndProgress("   [Lindorm] 执行 SQL 端 Pivot 降采样聚合...", pct, "Lindorm Pivot Agg");
                    TestExec aRes2 = runMultiRounds(() -> testLindormPivotAggregation(req.getLindormUrl(), lindormAuth, req.getDeviceId(), startStr, endStr, metrics), rounds);
                    double ar2 = (double) aRes2.avgTimeMs / Math.max(1, aRes1.avgTimeMs);
                    logAndProgress("   ➜ Lindorm SQL Pivot 聚合 | 平均耗时: " + aRes2.avgTimeMs + " ms | 返回行数: " + aRes2.rowCount + " 行 | 相对耗时比: " + String.format("%.2fx", ar2), pct, "Lindorm Pivot Agg Done");
                    allResults.add(new BenchmarkResult(fieldCount, sceneName, "降采样聚合", "Lindorm SQL Pivot 聚合", aRes2.avgTimeMs, aRes2.rowCount, String.format("%.2fx InfluxDB", ar2)));

                    // 3. Lindorm PreDownsample VT Pivot
                    logAndProgress("   [Lindorm] 执行 PREDOWNSAMPLE 虚拟线程 Pivot 聚合 (" + sampleIntv + ")...", pct, "Lindorm PreDownsample VT");
                    TestExec aRes3 = runMultiRounds(() -> testLindormClientPivotPreDownsample(req.getLindormUrl(), lindormAuth, req.getDeviceId(), startStr, endStr, metrics, sampleIntv, req.getMaxFieldsPerQuery(), req.getLindormConcurrency()), rounds);
                    double ar3 = (double) aRes3.avgTimeMs / Math.max(1, aRes1.avgTimeMs);
                    logAndProgress("   ➜ Lindorm PREDOWNSAMPLE 线程Pivot (" + sampleIntv + ") | 平均耗时: " + aRes3.avgTimeMs + " ms | 返回行数: " + aRes3.rowCount + " 行 | 相对耗时比: " + String.format("%.2fx", ar3), pct, "Lindorm PreDownsample VT Done");
                    allResults.add(new BenchmarkResult(fieldCount, sceneName, "降采样聚合", "Lindorm PREDOWNSAMPLE 线程Pivot (" + sampleIntv + ")", aRes3.avgTimeMs, aRes3.rowCount, String.format("%.2fx InfluxDB", ar3)));
                }
            }
        }

        status.setResults(allResults);
        logAndProgress("==================================================================================", 100, "Done");
        logAndProgress("🎉 基准压测全部完成！共耗时计算并生成 " + allResults.size() + " 项性能对比数据矩阵", 100, "Done");
    }

    private void logAndProgress(String msg, int percent, String stage) {
        log.info(msg);
        status.addLog(msg);
        status.setProgressPercent(percent);
        status.setCurrentStage(stage);
    }

    // ---------------------------- Test Execution Helpers ----------------------------

    private int testInfluxDetail(String url, String auth, String table, String deviceId, String start, String end, List<String> metrics) throws Exception {
        String fields = String.join(", ", metrics);
        String sql = "SELECT " + fields + " FROM " + table + " WHERE id = '" + deviceId + "' AND time > '" + start + "' AND time < '" + end + "'";
        return countInfluxRows(queryInflux(url, auth, sql));
    }

    private int testInfluxAggregation(String url, String auth, String table, String deviceId, String start, String end, List<String> metrics, String sampleInterval) throws Exception {
        String fields = metrics.stream().map(m -> "MEAN(" + m + ")").collect(Collectors.joining(", "));
        String sql = "SELECT " + fields + " FROM " + table + " WHERE id = '" + deviceId + "' AND time > '" + start + "' AND time < '" + end + "' GROUP BY time(" + sampleInterval + ")";
        return countInfluxRows(queryInflux(url, auth, sql));
    }

    private int testLindormNarrow(String url, String auth, String deviceId, String start, String end, List<String> metrics) throws Exception {
        String inClause = metrics.stream().map(m -> "'" + m + "'").collect(Collectors.joining(", "));
        String sql = "SELECT * FROM device_metrics WHERE id = '" + deviceId + "' AND metric IN (" + inClause + ") AND time > '" + start + "' AND time < '" + end + "'";
        return countLindormRows(queryLindorm(url, auth, sql));
    }

    private int testLindormSqlPivot(String url, String auth, String deviceId, String start, String end, List<String> metrics) throws Exception {
        int totalRows = 0;
        int fieldCount = metrics.size();
        for (int i = 0; i < fieldCount; i += PIVOT_BATCH_SIZE) {
            List<String> sub = metrics.subList(i, Math.min(i + PIVOT_BATCH_SIZE, fieldCount));
            String sql = buildPivotSql("MAX", deviceId, start, end, sub);
            int rows = countLindormRows(queryLindorm(url, auth, sql));
            if (rows > totalRows) totalRows = rows;
        }
        return totalRows;
    }

    private int testLindormPivotAggregation(String url, String auth, String deviceId, String start, String end, List<String> metrics) throws Exception {
        int totalRows = 0;
        int fieldCount = metrics.size();
        for (int i = 0; i < fieldCount; i += PIVOT_BATCH_SIZE) {
            List<String> sub = metrics.subList(i, Math.min(i + PIVOT_BATCH_SIZE, fieldCount));
            String sql = buildPivotSql("AVG", deviceId, start, end, sub);
            int rows = countLindormRows(queryLindorm(url, auth, sql));
            if (rows > totalRows) totalRows = rows;
        }
        return totalRows;
    }

    private List<List<String>> partitionMetrics(List<String> metrics, int batchSize) {
        List<List<String>> batches = new ArrayList<>();
        int size = metrics.size();
        for (int i = 0; i < size; i += batchSize) {
            batches.add(metrics.subList(i, Math.min(i + batchSize, size)));
        }
        return batches;
    }

    private int testLindormClientPivot(String url, String auth, String deviceId, String start, String end, List<String> metrics, int maxFieldsPerQuery, int concurrency) throws Exception {
        Map<Long, Map<String, Object>> wideMap = new ConcurrentHashMap<>();
        int batchSize = maxFieldsPerQuery > 0 ? maxFieldsPerQuery : 8;
        List<List<String>> metricBatches = partitionMetrics(metrics, batchSize);

        Semaphore semaphore = concurrency > 0 ? new Semaphore(concurrency) : null;

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<Void>> futures = metricBatches.stream().map(batch -> CompletableFuture.runAsync(() -> {
                if (semaphore != null) {
                    try {
                        semaphore.acquire();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                try {
                    String inClause = batch.stream().map(m -> "'" + m + "'").collect(Collectors.joining(", "));
                    String sql = "SELECT metric, v, time FROM device_metrics WHERE id = '" + deviceId + "' AND metric IN (" + inClause + ") AND time > '" + start + "' AND time < '" + end + "'";
                    JsonNode root = queryLindorm(url, auth, sql);
                    if (root != null && root.has("rows")) {
                        for (JsonNode row : root.get("rows")) {
                            String m = row.get(0).asText();
                            double val = row.get(1).asDouble();
                            long ts = row.get(2).asLong();
                            wideMap.computeIfAbsent(ts, k -> new ConcurrentHashMap<>()).put(m, val);
                        }
                    }
                } catch (Exception ignored) {
                } finally {
                    if (semaphore != null) {
                        semaphore.release();
                    }
                }
            }, executor)).collect(Collectors.toList());
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        }
        return wideMap.size();
    }

    private int testLindormClientPivotPreDownsample(String url, String auth, String deviceId, String start, String end, List<String> metrics, String sampleInterval, int maxFieldsPerQuery, int concurrency) throws Exception {
        Map<Long, Map<String, Object>> wideMap = new ConcurrentHashMap<>();
        int batchSize = maxFieldsPerQuery > 0 ? maxFieldsPerQuery : 8;
        List<List<String>> metricBatches = partitionMetrics(metrics, batchSize);

        Semaphore semaphore = concurrency > 0 ? new Semaphore(concurrency) : null;

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<Void>> futures = metricBatches.stream().map(batch -> CompletableFuture.runAsync(() -> {
                if (semaphore != null) {
                    try {
                        semaphore.acquire();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                try {
                    String inClause = batch.stream().map(m -> "'" + m + "'").collect(Collectors.joining(", "));
                    String sql = "SELECT /*+ PREDOWNSAMPLE */ time, metric, AVG(v) as v FROM device_metrics WHERE id = '" + deviceId + "' AND metric IN (" + inClause + ") AND time > '" + start + "' AND time < '" + end + "' SAMPLE BY " + sampleInterval + " FILL NULL";
                    JsonNode root = queryLindorm(url, auth, sql);
                    if (root != null && root.has("rows")) {
                        for (JsonNode row : root.get("rows")) {
                            long ts = row.get(0).asLong();
                            String m = row.get(1).asText();
                            double val = row.get(2).asDouble();
                            wideMap.computeIfAbsent(ts, k -> new ConcurrentHashMap<>()).put(m, val);
                        }
                    }
                } catch (Exception ignored) {
                } finally {
                    if (semaphore != null) {
                        semaphore.release();
                    }
                }
            }, executor)).collect(Collectors.toList());
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        }
        return wideMap.size();
    }

    public com.lindorm.bench.model.TimeSeriesChartData queryAdaptiveTimeSeriesData(com.lindorm.bench.model.TimeSeriesQueryRequest req, String influxUrl, String influxAuth, String influxTable, String lindormUrl, String lindormAuth) throws Exception {
        java.time.Instant start = java.time.ZonedDateTime.parse(req.getIsoStart()).toInstant();
        java.time.Instant end = java.time.ZonedDateTime.parse(req.getIsoEnd()).toInstant();
        com.lindorm.bench.model.DownsamplePolicy policy = com.lindorm.bench.util.DownsampleSelector.choose(start, end);

        com.lindorm.bench.model.TimeSeriesChartData chartData = new com.lindorm.bench.model.TimeSeriesChartData();
        chartData.setDeviceId(req.getDeviceId());
        chartData.setSampleInterval(policy.policy());

        long startMs = System.currentTimeMillis();
        List<String> metrics = req.getMetrics();
        if (metrics == null || metrics.isEmpty()) {
            return chartData;
        }

        Map<Long, Map<String, Double>> timeMetricMap = new TreeMap<>();

        if ("influx".equalsIgnoreCase(req.getTargetDb())) {
            String fields = metrics.stream().map(m -> "MEAN(" + m + ") AS " + m).collect(Collectors.joining(", "));
            String sql = "SELECT " + fields + " FROM " + influxTable + " WHERE id = '" + req.getDeviceId() + "' AND time > '" + req.getIsoStart() + "' AND time < '" + req.getIsoEnd() + "' GROUP BY time(" + policy.policy() + ")";
            chartData.setQuerySql(sql);

            JsonNode root = queryInflux(influxUrl, influxAuth, sql);
            if (root != null && root.has("results")) {
                for (JsonNode res : root.get("results")) {
                    if (res.has("series")) {
                        for (JsonNode series : res.get("series")) {
                            JsonNode columns = series.get("columns");
                            JsonNode values = series.get("values");
                            if (columns != null && values != null) {
                                for (JsonNode row : values) {
                                    long ts;
                                    if (row.get(0).isNumber()) {
                                        ts = row.get(0).asLong();
                                    } else {
                                        ts = java.time.ZonedDateTime.parse(row.get(0).asText()).toInstant().toEpochMilli();
                                    }
                                    Map<String, Double> mVal = timeMetricMap.computeIfAbsent(ts, k -> new HashMap<>());
                                    for (int c = 1; c < columns.size(); c++) {
                                        String colName = columns.get(c).asText();
                                        if (!row.get(c).isNull()) {
                                            mVal.put(colName, row.get(c).asDouble());
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        } else {
            String inClause = metrics.stream().map(m -> "'" + m + "'").collect(Collectors.joining(", "));
            String sql = "SELECT /*+ PREDOWNSAMPLE */ time, metric, AVG(v) as v FROM device_metrics WHERE id = '" + req.getDeviceId() + "' AND metric IN (" + inClause + ") AND time > '" + req.getIsoStart() + "' AND time < '" + req.getIsoEnd() + "' SAMPLE BY " + policy.policy() + " FILL NULL";
            chartData.setQuerySql(sql);

            JsonNode root = queryLindorm(lindormUrl, lindormAuth, sql);
            if (root != null && root.has("rows")) {
                for (JsonNode row : root.get("rows")) {
                    long ts;
                    if (row.get(0).isNumber()) {
                        ts = row.get(0).asLong();
                    } else {
                        ts = java.time.ZonedDateTime.parse(row.get(0).asText()).toInstant().toEpochMilli();
                    }
                    String metricName = row.get(1).asText();
                    if (!row.get(2).isNull()) {
                        double val = row.get(2).asDouble();
                        timeMetricMap.computeIfAbsent(ts, k -> new HashMap<>()).put(metricName, val);
                    }
                }
            }
        }

        chartData.setExecutionTimeMs(System.currentTimeMillis() - startMs);
        chartData.setTotalPoints(timeMetricMap.size());

        // 格式化为前端 Chart.js 直接可用的结构
        java.time.format.DateTimeFormatter fmt = java.time.format.DateTimeFormatter.ofPattern("MM-dd HH:mm:ss").withZone(java.time.ZoneId.of("Asia/Shanghai"));
        for (Long ts : timeMetricMap.keySet()) {
            chartData.getTimestamps().add(fmt.format(java.time.Instant.ofEpochMilli(ts)));
        }

        for (String m : metrics) {
            List<Double> dataList = new ArrayList<>();
            for (Long ts : timeMetricMap.keySet()) {
                Double v = timeMetricMap.get(ts).get(m);
                dataList.add(v);
            }
            chartData.getSeries().add(new com.lindorm.bench.model.TimeSeriesChartData.SeriesItem(m, dataList));
        }

        return chartData;
    }

    private String buildPivotSql(String func, String deviceId, String start, String end, List<String> metrics) {
        StringBuilder sb = new StringBuilder("SELECT time");
        for (String m : metrics) {
            sb.append(", ").append(func).append("(v) FILTER (WHERE metric = '").append(m).append("') AS ").append(m);
        }
        String inClause = metrics.stream().map(m -> "'" + m + "'").collect(Collectors.joining(", "));
        sb.append(" FROM device_metrics WHERE id = '").append(deviceId)
                .append("' AND metric IN (").append(inClause).append(")")
                .append(" AND time > '").append(start).append("' AND time < '").append(end).append("' GROUP BY time");
        return sb.toString();
    }

    private List<String> fetchRealInfluxFields(String url, String auth, String table) {
        List<String> fields = new ArrayList<>();
        try {
            JsonNode root = queryInflux(url, auth, "SHOW FIELD KEYS FROM " + table);
            if (root != null && root.has("results")) {
                for (JsonNode res : root.get("results")) {
                    if (res.has("series")) {
                        for (JsonNode series : res.get("series")) {
                            if (series.has("values")) {
                                for (JsonNode val : series.get("values")) {
                                    if (val.isArray() && val.size() >= 2) {
                                        String fieldKey = val.get(0).asText();
                                        String fieldType = val.get(1).asText().toLowerCase();
                                        // 仅保留数值类型字段 (float, integer)
                                        if ("float".equals(fieldType) || "integer".equals(fieldType)) {
                                            fields.add(fieldKey);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        } catch (Exception e) {
            log.warn("Failed to fetch real field keys from InfluxDB: {}", e.getMessage());
        }
        return fields;
    }

    private JsonNode queryInflux(String baseUrl, String auth, String sql) throws Exception {
        log.info("▶ [InfluxDB SQL 发起] {}", sql);
        status.addLog("▶ [InfluxDB SQL 发起] " + sql);
        long startMs = System.currentTimeMillis();
        String url = baseUrl + "&q=" + URLEncoder.encode(sql, StandardCharsets.UTF_8) + "&epoch=ms";
        HttpRequest request = HttpRequest.newBuilder().uri(URI.create(url)).header("Authorization", auth).GET().build();
        HttpResponse<String> resp = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        long costMs = System.currentTimeMillis() - startMs;
        if (resp.statusCode() != 200) {
            log.error("❌ InfluxDB 查询失败 [耗时: {}ms, 状态码: {}]: {}", costMs, resp.statusCode(), resp.body());
            status.addLog("❌ InfluxDB Error (" + costMs + " ms) [" + resp.statusCode() + "]: " + resp.body());
            return null;
        }
        log.info("✔ [InfluxDB SQL 完成 | 耗时: {} ms]", costMs);
        status.addLog("✔ [InfluxDB SQL 完成 | 耗时: " + costMs + " ms]");
        return mapper.readTree(resp.body());
    }

    private JsonNode queryLindorm(String url, String auth, String sql) throws Exception {
        log.info("▶ [Lindorm SQL 发起] {}", sql);
        status.addLog("▶ [Lindorm SQL 发起] " + sql);
        long startMs = System.currentTimeMillis();
        HttpRequest request = HttpRequest.newBuilder().uri(URI.create(url)).header("Authorization", auth).header("Content-Type", "text/plain").header("Accept", "application/json").POST(HttpRequest.BodyPublishers.ofString(sql)).build();
        HttpResponse<String> resp = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        long costMs = System.currentTimeMillis() - startMs;
        if (resp.statusCode() != 200) {
            log.error("❌ Lindorm 查询失败 [耗时: {}ms, 状态码: {}]: {}", costMs, resp.statusCode(), resp.body());
            status.addLog("❌ Lindorm Error (" + costMs + " ms) [" + resp.statusCode() + "]: " + resp.body());
            return null;
        }
        log.info("✔ [Lindorm SQL 完成 | 耗时: {} ms]", costMs);
        status.addLog("✔ [Lindorm SQL 完成 | 耗时: " + costMs + " ms]");
        return mapper.readTree(resp.body());
    }

    private int countInfluxRows(JsonNode root) {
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

    private int countLindormRows(JsonNode root) {
        return (root != null && root.has("rows")) ? root.get("rows").size() : 0;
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

    private TestExec runMultiRounds(TestSupplier supplier, int rounds) throws Exception {
        long totalMs = 0;
        int rows = 0;
        for (int i = 0; i < rounds; i++) {
            long start = System.currentTimeMillis();
            rows = supplier.run();
            totalMs += (System.currentTimeMillis() - start);
        }
        return new TestExec(totalMs / rounds, rows);
    }
}
