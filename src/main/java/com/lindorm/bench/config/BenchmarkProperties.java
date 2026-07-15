package com.lindorm.bench.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "lindorm.bench")
public class BenchmarkProperties {
    private String jdbcUrl;
    private int tableCount;
    private int durationSeconds;
    private SchemaConfig schema;
    private WriteConfig write;
    private PoolConfig pool;

    public String getJdbcUrl() { return jdbcUrl; }
    public void setJdbcUrl(String jdbcUrl) { this.jdbcUrl = jdbcUrl; }

    public int getTableCount() { return tableCount; }
    public void setTableCount(int tableCount) { this.tableCount = tableCount; }

    public int getDurationSeconds() { return durationSeconds; }
    public void setDurationSeconds(int durationSeconds) { this.durationSeconds = durationSeconds; }

    public SchemaConfig getSchema() { return schema; }
    public void setSchema(SchemaConfig schema) { this.schema = schema; }

    public WriteConfig getWrite() { return write; }
    public void setWrite(WriteConfig write) { this.write = write; }

    public PoolConfig getPool() { return pool; }
    public void setPool(PoolConfig pool) { this.pool = pool; }

    public static class SchemaConfig {
        private boolean autoCreateTables;
        public boolean isAutoCreateTables() { return autoCreateTables; }
        public void setAutoCreateTables(boolean autoCreateTables) { this.autoCreateTables = autoCreateTables; }
    }

    public static class WriteConfig {
        private int producerThreads;
        private int consumerThreads;
        private int batchSize;
        private int payloadSizeBytes;
        private int fieldCount;
        private int targetQps;

        public int getProducerThreads() { return producerThreads; }
        public void setProducerThreads(int producerThreads) { this.producerThreads = producerThreads; }

        public int getConsumerThreads() { return consumerThreads; }
        public void setConsumerThreads(int consumerThreads) { this.consumerThreads = consumerThreads; }

        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int batchSize) { this.batchSize = batchSize; }

        public int getPayloadSizeBytes() { return payloadSizeBytes; }
        public void setPayloadSizeBytes(int payloadSizeBytes) { this.payloadSizeBytes = payloadSizeBytes; }

        public int getFieldCount() { return fieldCount; }
        public void setFieldCount(int fieldCount) { this.fieldCount = fieldCount; }

        public int getTargetQps() { return targetQps; }
        public void setTargetQps(int targetQps) { this.targetQps = targetQps; }
    }

    public static class PoolConfig {
        private int maxSize;
        private int minIdle;
        private long connectionTimeoutMs;
        private long maxLifetimeMs;

        public int getMaxSize() { return maxSize; }
        public void setMaxSize(int maxSize) { this.maxSize = maxSize; }

        public int getMinIdle() { return minIdle; }
        public void setMinIdle(int minIdle) { this.minIdle = minIdle; }

        public long getConnectionTimeoutMs() { return connectionTimeoutMs; }
        public void setConnectionTimeoutMs(long connectionTimeoutMs) { this.connectionTimeoutMs = connectionTimeoutMs; }

        public long getMaxLifetimeMs() { return maxLifetimeMs; }
        public void setMaxLifetimeMs(long maxLifetimeMs) { this.maxLifetimeMs = maxLifetimeMs; }
    }
}
