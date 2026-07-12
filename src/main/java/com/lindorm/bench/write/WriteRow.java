package com.lindorm.bench.write;

public record WriteRow(
    String deviceId,
    String region,
    long time,
    double[] fields
) {}
