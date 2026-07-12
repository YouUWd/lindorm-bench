package com.lindorm.bench.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import java.util.List;

@ConfigurationProperties(prefix = "lindorm.bench")
public class BenchmarkProperties {
    private String jdbcUrl;
    private SchemaConfig schema;
    private AutoGenerateConfig autoGenerate;
    private List<DeviceTypeConfig> deviceTypes;
    private WriteConfig write;
    private QueryConfig query;
    private PoolConfig pool;
    private ShardConfig shard;

    public String getJdbcUrl() { return jdbcUrl; }
    public void setJdbcUrl(String jdbcUrl) { this.jdbcUrl = jdbcUrl; }

    public SchemaConfig getSchema() { return schema; }
    public void setSchema(SchemaConfig schema) { this.schema = schema; }

    public AutoGenerateConfig getAutoGenerate() { return autoGenerate; }
    public void setAutoGenerate(AutoGenerateConfig autoGenerate) { this.autoGenerate = autoGenerate; }

    public List<DeviceTypeConfig> getDeviceTypes() { return deviceTypes; }
    public void setDeviceTypes(List<DeviceTypeConfig> deviceTypes) { this.deviceTypes = deviceTypes; }

    public WriteConfig getWrite() { return write; }
    public void setWrite(WriteConfig write) { this.write = write; }

    public QueryConfig getQuery() { return query; }
    public void setQuery(QueryConfig query) { this.query = query; }

    public PoolConfig getPool() { return pool; }
    public void setPool(PoolConfig pool) { this.pool = pool; }

    public ShardConfig getShard() { return shard; }
    public void setShard(ShardConfig shard) { this.shard = shard; }

    public static class SchemaConfig {
        private boolean autoCreateTables;
        public boolean isAutoCreateTables() { return autoCreateTables; }
        public void setAutoCreateTables(boolean autoCreateTables) { this.autoCreateTables = autoCreateTables; }
    }

    public static class AutoGenerateConfig {
        private boolean enabled;
        private int typeCount;
        private int totalDeviceCount;
        private int fieldCountMin;
        private int fieldCountMax;
        
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public int getTypeCount() { return typeCount; }
        public void setTypeCount(int typeCount) { this.typeCount = typeCount; }
        public int getTotalDeviceCount() { return totalDeviceCount; }
        public void setTotalDeviceCount(int totalDeviceCount) { this.totalDeviceCount = totalDeviceCount; }
        public int getFieldCountMin() { return fieldCountMin; }
        public void setFieldCountMin(int fieldCountMin) { this.fieldCountMin = fieldCountMin; }
        public int getFieldCountMax() { return fieldCountMax; }
        public void setFieldCountMax(int fieldCountMax) { this.fieldCountMax = fieldCountMax; }
    }

    public static class DeviceTypeConfig {
        private String typeId;
        private int fieldCount;
        private int deviceCount;
        
        public String getTypeId() { return typeId; }
        public void setTypeId(String typeId) { this.typeId = typeId; }
        public int getFieldCount() { return fieldCount; }
        public void setFieldCount(int fieldCount) { this.fieldCount = fieldCount; }
        public int getDeviceCount() { return deviceCount; }
        public void setDeviceCount(int deviceCount) { this.deviceCount = deviceCount; }
    }

    public static class WriteConfig {
        private boolean enabled;
        private int qpsPerDevice;
        private int batchSize;
        private int durationSeconds;
        private int warmupSeconds;
        private int consumerThreads = 3;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public int getQpsPerDevice() { return qpsPerDevice; }
        public void setQpsPerDevice(int qpsPerDevice) { this.qpsPerDevice = qpsPerDevice; }
        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int batchSize) { this.batchSize = batchSize; }
        public int getDurationSeconds() { return durationSeconds; }
        public void setDurationSeconds(int durationSeconds) { this.durationSeconds = durationSeconds; }
        public int getWarmupSeconds() { return warmupSeconds; }
        public void setWarmupSeconds(int warmupSeconds) { this.warmupSeconds = warmupSeconds; }
        public int getConsumerThreads() { return consumerThreads; }
        public void setConsumerThreads(int consumerThreads) { this.consumerThreads = consumerThreads; }
    }

    public static class QueryConfig {
        private boolean enabled;
        private int concurrentUsers;
        private int qps;
        private int durationSeconds;
        private List<TemplateWeight> templates;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public int getConcurrentUsers() { return concurrentUsers; }
        public void setConcurrentUsers(int concurrentUsers) { this.concurrentUsers = concurrentUsers; }
        public int getQps() { return qps; }
        public void setQps(int qps) { this.qps = qps; }
        public int getDurationSeconds() { return durationSeconds; }
        public void setDurationSeconds(int durationSeconds) { this.durationSeconds = durationSeconds; }
        public List<TemplateWeight> getTemplates() { return templates; }
        public void setTemplates(List<TemplateWeight> templates) { this.templates = templates; }
    }

    public static class TemplateWeight {
        private String type;
        private int weight;
        
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public int getWeight() { return weight; }
        public void setWeight(int weight) { this.weight = weight; }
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

    public static class ShardConfig {
        private int nodeId;
        private int totalNodes;

        public int getNodeId() { return nodeId; }
        public void setNodeId(int nodeId) { this.nodeId = nodeId; }
        public int getTotalNodes() { return totalNodes; }
        public void setTotalNodes(int totalNodes) { this.totalNodes = totalNodes; }
    }
}
