package com.lindorm.bench.parser;

import java.util.Map;

public record ParsedPayload(
        String deviceId,
        long timestamp,
        Map<String, Object> metrics,
        Map<String, Object> states
) {}
