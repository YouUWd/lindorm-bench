package com.lindorm.bench.util;

import com.lindorm.bench.model.BenchmarkPlanItem;
import com.lindorm.bench.model.DownsamplePolicy;

import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

public class BenchmarkPlanPlanner {

    private static final int MAX_POINTS = 1024;

    public static List<BenchmarkPlanItem> buildPlan(String isoStartStr, String isoEndStr) {
        List<BenchmarkPlanItem> plan = new ArrayList<>();
        ZonedDateTime startZdt = ZonedDateTime.parse(isoStartStr);
        Instant start = startZdt.toInstant();
        Instant end = ZonedDateTime.parse(isoEndStr).toInstant();

        long totalSeconds = Duration.between(start, end).getSeconds();
        if (totalSeconds <= 0) {
            return plan;
        }

        // 1. 无论时间多长，阶段 1：始终取前 1024 秒（或总秒数，若不足 1024 秒）进行明细点查询压测
        long stage1Sec = Math.min(totalSeconds, MAX_POINTS);
        String stage1EndStr = startZdt.plusSeconds(stage1Sec).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        plan.add(new BenchmarkPlanItem("阶段1: 明细点查询 (前 " + stage1Sec + " 秒 / ≤1024点)", isoStartStr, stage1EndStr, DownsamplePolicy.S1, false));

        // 如果总范围不超过 1024 秒，明细查询即完成了全部范围，直接返回
        if (totalSeconds <= MAX_POINTS) {
            return plan;
        }

        // 2. 超过 1024 秒后，按 [10s, 1m, 5m, 30m, 1h, 6h, 1d] 依次判断并进入下一降采样阶段，直到覆盖完总时间范围
        DownsamplePolicy[] downsampleStages = new DownsamplePolicy[]{
                DownsamplePolicy.S10, // 10s 降采样
                DownsamplePolicy.M1,  // 1m 降采样
                DownsamplePolicy.M5,  // 5m 降采样
                DownsamplePolicy.M30, // 30m 降采样
                DownsamplePolicy.H1,  // 1h 降采样
                DownsamplePolicy.H6,  // 6h 降采样
                DownsamplePolicy.D1   // 1d 降采样
        };

        for (int i = 0; i < downsampleStages.length; i++) {
            DownsamplePolicy policy = downsampleStages[i];
            long currentCapacity = policy.seconds() * MAX_POINTS;

            // 当前策略容量能够容纳总秒数，或者这已经是最后一个策略阶梯
            if (totalSeconds <= currentCapacity || i == downsampleStages.length - 1) {
                // 覆盖到当前策略所允许的窗口（或最大总秒数）
                long stageWindowSec = Math.min(totalSeconds, currentCapacity);
                String stageEndStr = startZdt.plusSeconds(stageWindowSec).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                String stageName = "阶段" + (plan.size() + 1) + ": " + policy.policy() + " 降采样聚合 (前 " + stageWindowSec + " 秒 / ≤1024点)";
                plan.add(new BenchmarkPlanItem(stageName, isoStartStr, stageEndStr, policy, true));
                
                // 完成对总时间范围的完全覆盖或到达顶格阶段，停止规划
                break;
            } else {
                // 总时间跨度超过了当前降采样策略的 1024 点容量限制，加入当前满额阶段后，继续进入下一个更粗粒度的降采样阶段
                String stageEndStr = startZdt.plusSeconds(currentCapacity).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                String stageName = "阶段" + (plan.size() + 1) + ": " + policy.policy() + " 降采样聚合 (前 " + currentCapacity + " 秒 / 1024点)";
                plan.add(new BenchmarkPlanItem(stageName, isoStartStr, stageEndStr, policy, true));
            }
        }

        return plan;
    }
}
