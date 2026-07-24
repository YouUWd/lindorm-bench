package com.lindorm.bench.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import jakarta.annotation.PostConstruct;
import java.time.LocalDateTime;
import java.util.List;

/**
 * 分布式断点续传数据持久化仓储服务。
 * <p>
 * 使用 MySQL 数据库记录每个 Measurement/Device/TimeChunk 的迁移状态，
 * 依靠联合唯一索引实现幂等初始化，保障迁移中途遭遇中断或崩溃后能精准断点续传。
 */
@Repository
public class CheckpointRepository {

    private final JdbcTemplate jdbcTemplate;

    public CheckpointRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * 容器初始化时自动创建断点表结构 migration_chunks。
     */
    @PostConstruct
    public void init() {
        String createTableSql = "CREATE TABLE IF NOT EXISTS migration_chunks (" +
                "id BIGINT AUTO_INCREMENT PRIMARY KEY, " +
                "measurement VARCHAR(128), " +
                "device_id TEXT, " +
                "start_time DATETIME, " +
                "end_time DATETIME, " +
                "status VARCHAR(32), " +
                "UNIQUE KEY uk_chunk (measurement, device_id(255), start_time)" +
                ")";
        jdbcTemplate.execute(createTableSql);
    }

    /**
     * 单条插入切片记录（如果已存在则自动忽略）。
     */
    public void insertChunkIfNotExists(String measurement, String deviceId, LocalDateTime startTime, LocalDateTime endTime) {
        String sql = "INSERT IGNORE INTO migration_chunks (measurement, device_id, start_time, end_time, status) " +
                "VALUES (?, ?, ?, ?, 'PENDING')";
        jdbcTemplate.update(sql, measurement, deviceId, startTime, endTime);
    }

    /**
     * 高性能批量插入切片任务（使用 INSERT IGNORE 结合唯一索引实现断点跳过）。
     *
     * @param chunks 待插入的切片任务列表
     */
    public void batchInsertChunks(List<MigrationChunk> chunks) {
        String sql = "INSERT IGNORE INTO migration_chunks (measurement, device_id, start_time, end_time, status) " +
                "VALUES (?, ?, ?, ?, 'PENDING')";
        jdbcTemplate.batchUpdate(sql, chunks, 1000, (ps, chunk) -> {
            ps.setString(1, chunk.getMeasurement());
            ps.setString(2, chunk.getDeviceId());
            ps.setObject(3, chunk.getStartTime());
            ps.setObject(4, chunk.getEndTime());
        });
    }

    /**
     * 获取所有未完成（状态为 PENDING 或 FAILED）的切片任务列表。
     *
     * @return 待迁移的切片集合
     */
    public List<MigrationChunk> getUncompletedChunks() {
        String sql = "SELECT * FROM migration_chunks WHERE status IN ('PENDING', 'FAILED')";
        return jdbcTemplate.query(sql, (rs, rowNum) -> {
            MigrationChunk chunk = new MigrationChunk();
            chunk.setId(rs.getLong("id"));
            chunk.setMeasurement(rs.getString("measurement"));
            chunk.setDeviceId(rs.getString("device_id"));
            chunk.setStartTime(rs.getTimestamp("start_time").toLocalDateTime());
            chunk.setEndTime(rs.getTimestamp("end_time").toLocalDateTime());
            chunk.setStatus(rs.getString("status"));
            return chunk;
        });
    }

    /**
     * 标记指定切片任务为完成状态 (COMPLETED)。
     *
     * @param id 切片主键 ID
     */
    public void markChunkCompleted(Long id) {
        String sql = "UPDATE migration_chunks SET status = 'COMPLETED' WHERE id = ?";
        jdbcTemplate.update(sql, id);
    }

    /**
     * 标记指定切片任务为无数据状态 (EMPTY)。
     *
     * @param id 切片主键 ID
     */
    public void markChunkEmpty(Long id) {
        String sql = "UPDATE migration_chunks SET status = 'EMPTY' WHERE id = ?";
        jdbcTemplate.update(sql, id);
    }

    /**
     * 标记指定切片任务为失败状态 (FAILED)。
     *
     * @param id 切片主键 ID
     */
    public void markChunkFailed(Long id) {
        String sql = "UPDATE migration_chunks SET status = 'FAILED' WHERE id = ?";
        jdbcTemplate.update(sql, id);
    }

    /**
     * 迁移切片任务模型。
     */
    public static class MigrationChunk {
        private Long id;
        private String measurement;
        private String deviceId;
        private LocalDateTime startTime;
        private LocalDateTime endTime;
        private String status;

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
        public String getStatus() { return status; }
        public void setStatus(String status) { this.status = status; }
    }
}
