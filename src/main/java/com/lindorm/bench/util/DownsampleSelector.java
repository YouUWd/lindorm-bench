package com.lindorm.bench.util;

import com.lindorm.bench.model.DownsamplePolicy;

import java.time.Duration;
import java.time.Instant;

public class DownsampleSelector {

    private static final int MAX_POINTS = 1024;

    public static DownsamplePolicy choose(Instant start, Instant end) {
        long seconds = Duration.between(start, end).getSeconds();
        double ideal = (double) seconds / MAX_POINTS;

        for (DownsamplePolicy p : DownsamplePolicy.values()) {
            if (p.seconds() >= ideal) {
                return p;
            }
        }

        return DownsamplePolicy.D1;
    }
}
