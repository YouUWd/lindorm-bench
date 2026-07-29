package com.lindorm.migration.model;

import java.time.LocalDateTime;

/**
 * 一个迁移切片任务的实体，映射到 MySQL 的 migration_chunks 表。
 * 每个切片代表「一个 Measurement + 一个设备 ID + 一个时间窗口」的最小迁移单元。
 */
public class MigrationChunk {

    private Long id;
    private String measurement;
    private String deviceId;
    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private ChunkStatus status;
    private long rowCount;
    private int retryCount;
    private int queryChunkSize;
    private String errorMessage;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    public MigrationChunk() {
        this.status = ChunkStatus.PENDING;
        this.rowCount = 0;
        this.retryCount = 0;
    }

    public MigrationChunk(String measurement, String deviceId,
                          LocalDateTime startTime, LocalDateTime endTime, int queryChunkSize) {
        this();
        this.measurement = measurement;
        this.deviceId = deviceId;
        this.startTime = startTime;
        this.endTime = endTime;
        this.queryChunkSize = queryChunkSize;
    }

    // ────────────── Getters & Setters ──────────────

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }

    public String getMeasurement() { return measurement; }
    public void setMeasurement(String measurement) { this.measurement = measurement; }

    public String getDeviceId() { return deviceId; }
    public void setDeviceId(String deviceId) { this.deviceId = deviceId; }

    public LocalDateTime getStartTime() { return startTime; }
    public void setStartTime(LocalDateTime startTime) { this.startTime = startTime; }

    public LocalDateTime getEndTime() { return endTime; }
    public void setEndTime(LocalDateTime endTime) { this.endTime = endTime; }

    public ChunkStatus getStatus() { return status; }
    public void setStatus(ChunkStatus status) { this.status = status; }

    public long getRowCount() { return rowCount; }
    public void setRowCount(long rowCount) { this.rowCount = rowCount; }

    public int getRetryCount() { return retryCount; }
    public void setRetryCount(int retryCount) { this.retryCount = retryCount; }

    public int getQueryChunkSize() { return queryChunkSize; }
    public void setQueryChunkSize(int queryChunkSize) { this.queryChunkSize = queryChunkSize; }

    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }

    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }

    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }

    @Override
    public String toString() {
        return "MigrationChunk{" +
                "id=" + id +
                ", measurement='" + measurement + '\'' +
                ", deviceId='" + deviceId + '\'' +
                ", startTime=" + startTime +
                ", endTime=" + endTime +
                ", status=" + status +
                ", rowCount=" + rowCount +
                ", retryCount=" + retryCount +
                ", queryChunkSize=" + queryChunkSize +
                '}';
    }
}
