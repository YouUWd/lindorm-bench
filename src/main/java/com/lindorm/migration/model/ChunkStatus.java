package com.lindorm.migration.model;

/**
 * 迁移切片的生命周期状态枚举。
 *
 * <pre>
 * PENDING ──→ PROCESSING ──→ COMPLETED
 *                │
 *                └──→ FAILED ──(retry)──→ PROCESSING
 *                        │
 *                        └──(超过最大重试)──→ DEAD
 * </pre>
 */
public enum ChunkStatus {

    /** 等待执行 */
    PENDING,

    /** 正在执行中（读取 InfluxDB 或写入 Lindorm） */
    PROCESSING,

    /** 迁移完成 */
    COMPLETED,

    /** 执行失败，等待重试 */
    FAILED,

    /** 超过最大重试次数，需要人工干预 */
    DEAD
}
