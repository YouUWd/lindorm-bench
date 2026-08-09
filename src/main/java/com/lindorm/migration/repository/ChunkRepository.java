package com.lindorm.migration.repository;

import com.lindorm.migration.model.ChunkStatus;
import com.lindorm.migration.model.MigrationChunk;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.util.List;

@Repository
public class ChunkRepository {

    private final JdbcTemplate jdbcTemplate;

    public ChunkRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public JdbcTemplate getJdbcTemplate() {
        return jdbcTemplate;
    }

    /**
     * 初始化数据表（如果不存在）。
     */
    public void initTable() {
        String ddl = """
            CREATE TABLE IF NOT EXISTS migration_chunks (
                id              BIGINT AUTO_INCREMENT PRIMARY KEY,
                measurement     VARCHAR(128) NOT NULL,
                device_id       TEXT         NOT NULL,
                start_time      DATETIME(3)  NOT NULL,
                end_time        DATETIME(3)  NOT NULL,
                status          VARCHAR(16)  NOT NULL DEFAULT 'PENDING',
                row_count       BIGINT       DEFAULT 0,
                retry_count     INT          DEFAULT 0,
                query_chunk_size INT         DEFAULT 5000,
                error_message   TEXT,
                created_at      DATETIME     DEFAULT CURRENT_TIMESTAMP,
                updated_at      DATETIME     DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                UNIQUE KEY uk_chunk (measurement, device_id(255), start_time, end_time),
                KEY idx_status (status, retry_count, id)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """;
        jdbcTemplate.execute(ddl);
    }

    /**
     * 重置所有被异常中断的 PROCESSING 任务回 PENDING，以便重启后继续执行。
     */
    public int resetProcessingToPending() {
        return jdbcTemplate.update(
            "UPDATE migration_chunks SET status = 'PENDING' WHERE status = 'PROCESSING'"
        );
    }

    /**
     * 插入新的分片任务（忽略已存在的 uk_chunk）。
     */
    public void insertIgnore(MigrationChunk chunk) {
        String sql = """
            INSERT IGNORE INTO migration_chunks 
            (measurement, device_id, start_time, end_time, status, row_count, retry_count, query_chunk_size) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """;
        jdbcTemplate.update(sql,
            chunk.getMeasurement(),
            chunk.getDeviceId(),
            Timestamp.valueOf(chunk.getStartTime()),
            Timestamp.valueOf(chunk.getEndTime()),
            chunk.getStatus().name(),
            chunk.getRowCount(),
            chunk.getRetryCount(),
            chunk.getQueryChunkSize()
        );
    }

    /**
     * 批量插入新的分片任务，极大提升创建速度。
     */
    public void batchInsertIgnore(List<MigrationChunk> chunks) {
        if (chunks == null || chunks.isEmpty()) return;
        String sql = """
            INSERT IGNORE INTO migration_chunks 
            (measurement, device_id, start_time, end_time, status, row_count, retry_count, query_chunk_size) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """;
        jdbcTemplate.batchUpdate(sql, new org.springframework.jdbc.core.BatchPreparedStatementSetter() {
            @Override
            public void setValues(java.sql.PreparedStatement ps, int i) throws java.sql.SQLException {
                MigrationChunk chunk = chunks.get(i);
                ps.setString(1, chunk.getMeasurement());
                ps.setString(2, chunk.getDeviceId());
                ps.setTimestamp(3, Timestamp.valueOf(chunk.getStartTime()));
                ps.setTimestamp(4, Timestamp.valueOf(chunk.getEndTime()));
                ps.setString(5, chunk.getStatus().name());
                ps.setLong(6, chunk.getRowCount());
                ps.setInt(7, chunk.getRetryCount());
                ps.setInt(8, chunk.getQueryChunkSize());
            }

            @Override
            public int getBatchSize() {
                return chunks.size();
            }
        });
    }

    /**
     * 查找待处理的任务（PENDING 或 FAILED 且重试次数小于 maxRetry）。
     */
    public List<MigrationChunk> findPendingOrFailedChunks(int limit, int maxRetry) {
        String sql = """
            SELECT * FROM migration_chunks 
            WHERE status = 'PENDING' OR (status = 'FAILED' AND retry_count < ?) 
            ORDER BY CASE WHEN status = 'PENDING' THEN 0 ELSE 1 END ASC, id ASC LIMIT ?
            """;
        return jdbcTemplate.query(sql, chunkRowMapper, maxRetry, limit);
    }

    /**
     * 标记任务为 PROCESSING（利用乐观锁方式，避免多个线程重复拉取同一任务）。
     * 增加 retry_count < maxRetry 强校验，防止锁定已达最大重试次数的死任务。
     */
    public boolean markAsProcessing(Long id, int maxRetry) {
        int updated = jdbcTemplate.update(
            "UPDATE migration_chunks SET status = 'PROCESSING' WHERE id = ? AND (status = 'PENDING' OR (status = 'FAILED' AND retry_count < ?))",
            id, maxRetry
        );
        return updated > 0;
    }

    /**
     * 标记任务完成。
     */
    public void markAsCompleted(Long id, long rowCount) {
        jdbcTemplate.update(
            "UPDATE migration_chunks SET status = 'COMPLETED', row_count = ? WHERE id = ?",
            rowCount, id
        );
    }

    /**
     * 标记任务失败，并增加重试计数 (利用 SQL CASE WHEN 原子判断是否死掉)。
     */
    public void markAsFailed(Long id, String errorMessage, int currentRetry, int maxRetry) {
        jdbcTemplate.update(
            "UPDATE migration_chunks SET status = CASE WHEN retry_count + 1 >= ? THEN 'DEAD' ELSE 'FAILED' END, " +
            "error_message = ?, retry_count = retry_count + 1 WHERE id = ?",
            maxRetry, errorMessage, id
        );
    }
    
    /**
     * 将仍处于 PROCESSING 状态的任务安全地回滚为 PENDING。
     */
    public void rollbackToPending(Long id) {
        jdbcTemplate.update(
            "UPDATE migration_chunks SET status = 'PENDING' WHERE id = ? AND status = 'PROCESSING'",
            id
        );
    }

    private final RowMapper<MigrationChunk> chunkRowMapper = (rs, rowNum) -> {
        MigrationChunk chunk = new MigrationChunk();
        chunk.setId(rs.getLong("id"));
        chunk.setMeasurement(rs.getString("measurement"));
        chunk.setDeviceId(rs.getString("device_id"));
        chunk.setStartTime(rs.getTimestamp("start_time").toLocalDateTime());
        chunk.setEndTime(rs.getTimestamp("end_time").toLocalDateTime());
        chunk.setStatus(ChunkStatus.valueOf(rs.getString("status")));
        chunk.setRowCount(rs.getLong("row_count"));
        chunk.setRetryCount(rs.getInt("retry_count"));
        chunk.setQueryChunkSize(rs.getInt("query_chunk_size"));
        chunk.setErrorMessage(rs.getString("error_message"));
        return chunk;
    };
}
