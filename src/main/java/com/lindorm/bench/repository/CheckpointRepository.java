package com.lindorm.bench.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import jakarta.annotation.PostConstruct;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Repository
public class CheckpointRepository {

    private final JdbcTemplate jdbcTemplate;

    public CheckpointRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @PostConstruct
    public void init() {
        String createTableSql = "CREATE TABLE IF NOT EXISTS migration_chunks (" +
                "id BIGINT AUTO_INCREMENT PRIMARY KEY, " +
                "measurement VARCHAR(128), " +
                "device_id VARCHAR(128), " +
                "start_time DATETIME, " +
                "end_time DATETIME, " +
                "status VARCHAR(32), " +
                "UNIQUE KEY uk_chunk (measurement, device_id, start_time)" +
                ")";
        jdbcTemplate.execute(createTableSql);
    }

    public void insertChunkIfNotExists(String measurement, String deviceId, LocalDateTime startTime, LocalDateTime endTime) {
        String sql = "INSERT IGNORE INTO migration_chunks (measurement, device_id, start_time, end_time, status) " +
                "VALUES (?, ?, ?, ?, 'PENDING')";
        jdbcTemplate.update(sql, measurement, deviceId, startTime, endTime);
    }
    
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

    public void markChunkCompleted(Long id) {
        String sql = "UPDATE migration_chunks SET status = 'COMPLETED' WHERE id = ?";
        jdbcTemplate.update(sql, id);
    }
    
    public void markChunkFailed(Long id) {
        String sql = "UPDATE migration_chunks SET status = 'FAILED' WHERE id = ?";
        jdbcTemplate.update(sql, id);
    }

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
