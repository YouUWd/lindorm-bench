package com.lindorm.bench.controller;

import com.lindorm.bench.config.BenchmarkProperties;
import com.lindorm.bench.model.BenchmarkRequest;
import com.lindorm.bench.model.ProgressStatus;
import com.lindorm.bench.model.TimeSeriesChartData;
import com.lindorm.bench.model.TimeSeriesQueryRequest;
import com.lindorm.bench.service.ReadBenchmarkRunnerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

@RestController
@RequestMapping("/api/benchmark")
public class BenchmarkController {

    private final ReadBenchmarkRunnerService benchmarkService;
    private final BenchmarkProperties benchmarkProperties;

    public BenchmarkController(ReadBenchmarkRunnerService benchmarkService, BenchmarkProperties benchmarkProperties) {
        this.benchmarkService = benchmarkService;
        this.benchmarkProperties = benchmarkProperties;
    }

    @GetMapping("/config")
    public ResponseEntity<BenchmarkProperties> getConfig() {
        return ResponseEntity.ok(benchmarkProperties);
    }

    @PostMapping("/start")
    public ResponseEntity<?> startBenchmark(@RequestBody BenchmarkRequest request) {
        // 若部分字段未传，使用 application.yml 中的默认配置填充
        if (request.getInfluxUrl() == null || request.getInfluxUrl().isBlank()) {
            request.setInfluxUrl(benchmarkProperties.getInflux().getUrl());
        }
        if (request.getInfluxAuthUser() == null) {
            request.setInfluxAuthUser(benchmarkProperties.getInflux().getAuthUser());
        }
        if (request.getInfluxAuthPass() == null) {
            request.setInfluxAuthPass(benchmarkProperties.getInflux().getAuthPass());
        }
        if (request.getInfluxTable() == null || request.getInfluxTable().isBlank()) {
            request.setInfluxTable(benchmarkProperties.getInflux().getTable());
        }

        if (request.getLindormUrl() == null || request.getLindormUrl().isBlank()) {
            request.setLindormUrl(benchmarkProperties.getLindorm().getUrl());
        }
        if (request.getLindormAuthUser() == null) {
            request.setLindormAuthUser(benchmarkProperties.getLindorm().getAuthUser());
        }
        if (request.getLindormAuthPass() == null) {
            request.setLindormAuthPass(benchmarkProperties.getLindorm().getAuthPass());
        }
        if (request.getLindormTable() == null || request.getLindormTable().isBlank()) {
            request.setLindormTable(benchmarkProperties.getLindorm().getTable());
        }

        if (request.getDeviceId() == null || request.getDeviceId().isBlank()) {
            request.setDeviceId(benchmarkProperties.getDefaults().getDeviceId());
        }
        if (request.getFieldCounts() == null || request.getFieldCounts().isEmpty()) {
            request.setFieldCounts(benchmarkProperties.getDefaults().getFieldCounts());
        }
        if (request.getIsoStart() == null || request.getIsoStart().isBlank()) {
            request.setIsoStart(benchmarkProperties.getDefaults().getIsoStart());
        }
        if (request.getIsoEnd() == null || request.getIsoEnd().isBlank()) {
            request.setIsoEnd(benchmarkProperties.getDefaults().getIsoEnd());
        }

        boolean started = benchmarkService.startBenchmark(request);
        if (!started) {
            return ResponseEntity.badRequest().body("基准压测任务已在运行中，请勿重复发起。");
        }
        return ResponseEntity.ok("基准压测任务已成功启动");
    }

    @GetMapping("/status")
    public ResponseEntity<ProgressStatus> getStatus() {
        return ResponseEntity.ok(benchmarkService.getStatus());
    }

    @PostMapping("/query")
    public ResponseEntity<?> queryTimeSeriesData(@RequestBody TimeSeriesQueryRequest request) {
        try {
            String influxAuth = "Basic " + Base64.getEncoder().encodeToString((benchmarkProperties.getInflux().getAuthUser() + ":" + benchmarkProperties.getInflux().getAuthPass()).getBytes(StandardCharsets.UTF_8));
            String lindormAuth = "Basic " + Base64.getEncoder().encodeToString((benchmarkProperties.getLindorm().getAuthUser() + ":" + benchmarkProperties.getLindorm().getAuthPass()).getBytes(StandardCharsets.UTF_8));

            TimeSeriesChartData data = benchmarkService.queryAdaptiveTimeSeriesData(
                    request,
                    benchmarkProperties.getInflux().getUrl(),
                    influxAuth,
                    benchmarkProperties.getInflux().getTable(),
                    benchmarkProperties.getLindorm().getUrl(),
                    lindormAuth,
                    benchmarkProperties.getLindorm().getTable()
            );
            return ResponseEntity.ok(data);
        } catch (Exception e) {
            return ResponseEntity.badRequest().body("查询失败: " + e.getMessage());
        }
    }

    @GetMapping("/fields")
    public ResponseEntity<?> getRandomFields() {
        try {
            String influxAuth = "Basic " + Base64.getEncoder().encodeToString((benchmarkProperties.getInflux().getAuthUser() + ":" + benchmarkProperties.getInflux().getAuthPass()).getBytes(StandardCharsets.UTF_8));
            List<String> fields = benchmarkService.fetchRandomInfluxFields(
                    benchmarkProperties.getInflux().getUrl(),
                    influxAuth,
                    benchmarkProperties.getInflux().getTable(),
                    20
            );
            return ResponseEntity.ok(fields);
        } catch (Exception e) {
            return ResponseEntity.badRequest().body("获取字段失败: " + e.getMessage());
        }
    }
}
