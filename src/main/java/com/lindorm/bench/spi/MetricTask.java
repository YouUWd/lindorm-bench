package com.lindorm.bench.spi;

import java.util.concurrent.CompletableFuture;

public class MetricTask {
    private final String payload;
    private final CompletableFuture<Void> future;

    public MetricTask(String payload, CompletableFuture<Void> future) {
        this.payload = payload;
        this.future = future;
    }

    public String getPayload() {
        return payload;
    }

    public CompletableFuture<Void> getFuture() {
        return future;
    }
}
