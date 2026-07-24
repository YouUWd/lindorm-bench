package com.lindorm.bench.spi;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * TSDB 指标写入器 SPI 接口。
 */
public interface MetricsWriter extends AutoCloseable {

    /**
     * 写入 KV 结构的单条/多条指标数据。
     *
     * @param deviceId 设备 ID
     * @param timestamp 时间戳
     * @param metrics 指标 Key-Value 映射
     */
    default void writeMetrics(String deviceId, long timestamp, Map<String, Object> metrics) {}

    /**
     * 高性能直接批量异步写入 Line Protocol 行协议数据包。
     *
     * @param batch 行协议字符串列表
     * @return CompletableFuture 异步完成句柄
     */
    CompletableFuture<Void> writeBatchAsync(List<String> batch);

    /**
     * 零分配极速直接异步提交拼接好的 Line Protocol 文本 Payload。
     *
     * @param payload 行协议大字符串
     * @param pointsCount 该 Payload 包含的数据点总数
     * @return CompletableFuture 异步完成句柄
     */
    CompletableFuture<Void> writePayloadAsync(String payload, int pointsCount);

    /**
     * 获取当前成功写入的总数据点数。
     *
     * @return 已写入点数
     */
    default long getTotalWritten() {
        return 0;
    }

    /**
     * 优雅关闭写入器资源。
     */
    @Override
    default void close() {}
}
