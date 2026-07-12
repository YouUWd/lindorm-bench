package com.lindorm.bench.model;

public record DeviceInstance(
    String deviceId,
    DeviceType deviceType,
    String region
) {}
