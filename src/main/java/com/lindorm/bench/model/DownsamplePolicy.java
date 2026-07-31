package com.lindorm.bench.model;

public enum DownsamplePolicy {

    S1("1s", 1),
    S10("10s", 10),
    M1("1m", 60),
    M5("5m", 300),
    M30("30m", 1800),
    H1("1h", 3600),
    H6("6h", 21600),
    D1("1d", 86400);

    private final String name;
    private final long seconds;

    DownsamplePolicy(String name, long seconds) {
        this.name = name;
        this.seconds = seconds;
    }

    public long seconds() {
        return seconds;
    }

    public String policy() {
        return name;
    }
}
