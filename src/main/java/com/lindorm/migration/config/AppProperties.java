package com.lindorm.migration.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 全量应用配置绑定类，映射 application.yml 中 app.* 下的所有配置项。
 * 使用 Spring Boot 的 {@link ConfigurationProperties} 实现类型安全的配置注入。
 */
@ConfigurationProperties(prefix = "app")
public class AppProperties {

    private final Migration migration = new Migration();
    private final InfluxDb influxdb = new InfluxDb();
    private final Lindorm lindorm = new Lindorm();

    public Migration getMigration() { return migration; }
    public InfluxDb getInfluxdb() { return influxdb; }
    public Lindorm getLindorm() { return lindorm; }

    // ═══════════════════════════════════════════════════════════════
    //  迁移任务全局切片控制配置
    // ═══════════════════════════════════════════════════════════════
    public static class Migration {
        /** 待迁移的 Measurement 通配符（支持 * 通配，如 device_msg*） */
        private String measurements = "device_msg*";

        /** 设备唯一 ID 的 Tag Key 名称 */
        private String deviceTag = "id";

        /** 迁移时间窗口开始时间（格式: yyyy-MM-dd HH:mm:ss） */
        private String startTime;

        /** 迁移时间窗口结束时间（格式: yyyy-MM-dd HH:mm:ss） */
        private String endTime;

        /** 默认切片时间粒度（小时），实际值由动态切分算法决定 */
        private int defaultChunkDurationHours = 6;

        /** 最小切片时间粒度（小时） */
        private int minChunkDurationHours = 1;

        /** 最大切片时间粒度（小时） */
        private int maxChunkDurationHours = 24;

        /** 默认单个切片的设备数，实际值由动态切分算法决定 */
        private int defaultDevicesPerChunk = 20;

        /** 最小单切片设备数 */
        private int minDevicesPerChunk = 1;

        /** 最大单切片设备数 */
        private int maxDevicesPerChunk = 100;

        /** 并发生产者（InfluxDB 查询）数量 */
        private int concurrentProducers = 10;

        /** 并发消费者（Lindorm 写入）数量 */
        private int concurrentConsumers = 30;

        /** 有界阻塞队列容量（反压控制） */
        private int queueCapacity = 50;

        /** 单切片最大重试次数，超过后标记为 DEAD */
        private int maxRetryCount = 3;

        /** 时区配置（用于时间窗口切割） */
        private String timezone = "Asia/Shanghai";

        /** 窄表 Measurement 名称列表（逗号分隔，支持 * 通配符） */
        private String narrowMeasurements = "";

        /**
         * 动态切分的复杂度基准值。
         * 当 C = fieldCount × deviceCount 超过此值时，系统将缩小设备组和时间窗口。
         */
        private long complexityBaseline = 500;

        /** 时间戳精度：ms (毫秒) 或 ns (纳秒) */
        private String timePrecision = "ms";

        /** 控制台进度打印间隔（秒） */
        private int progressIntervalSeconds = 10;

        // ── Getters & Setters ──
        public String getTimePrecision() { return timePrecision; }
        public void setTimePrecision(String t) { this.timePrecision = t; }
        public String getMeasurements() { return measurements; }
        public void setMeasurements(String m) { this.measurements = m; }

        public String getDeviceTag() { return deviceTag; }
        public void setDeviceTag(String d) { this.deviceTag = d; }

        public String getStartTime() { return startTime; }
        public void setStartTime(String s) { this.startTime = s; }

        public String getEndTime() { return endTime; }
        public void setEndTime(String e) { this.endTime = e; }

        public int getDefaultChunkDurationHours() { return defaultChunkDurationHours; }
        public void setDefaultChunkDurationHours(int h) { this.defaultChunkDurationHours = h; }

        public int getMinChunkDurationHours() { return minChunkDurationHours; }
        public void setMinChunkDurationHours(int h) { this.minChunkDurationHours = h; }

        public int getMaxChunkDurationHours() { return maxChunkDurationHours; }
        public void setMaxChunkDurationHours(int h) { this.maxChunkDurationHours = h; }

        public int getDefaultDevicesPerChunk() { return defaultDevicesPerChunk; }
        public void setDefaultDevicesPerChunk(int d) { this.defaultDevicesPerChunk = d; }

        public int getMinDevicesPerChunk() { return minDevicesPerChunk; }
        public void setMinDevicesPerChunk(int d) { this.minDevicesPerChunk = d; }

        public int getMaxDevicesPerChunk() { return maxDevicesPerChunk; }
        public void setMaxDevicesPerChunk(int d) { this.maxDevicesPerChunk = d; }

        public int getConcurrentProducers() { return concurrentProducers; }
        public void setConcurrentProducers(int c) { this.concurrentProducers = c; }

        public int getConcurrentConsumers() { return concurrentConsumers; }
        public void setConcurrentConsumers(int c) { this.concurrentConsumers = c; }

        public int getQueueCapacity() { return queueCapacity; }
        public void setQueueCapacity(int q) { this.queueCapacity = q; }

        public int getMaxRetryCount() { return maxRetryCount; }
        public void setMaxRetryCount(int m) { this.maxRetryCount = m; }

        public String getTimezone() { return timezone; }
        public void setTimezone(String t) { this.timezone = t; }

        public String getNarrowMeasurements() { return narrowMeasurements; }
        public void setNarrowMeasurements(String n) { this.narrowMeasurements = n; }

        public long getComplexityBaseline() { return complexityBaseline; }
        public void setComplexityBaseline(long c) { this.complexityBaseline = c; }

        public int getProgressIntervalSeconds() { return progressIntervalSeconds; }
        public void setProgressIntervalSeconds(int p) { this.progressIntervalSeconds = p; }
    }

    // ═══════════════════════════════════════════════════════════════
    //  源端 InfluxDB 配置
    // ═══════════════════════════════════════════════════════════════
    public static class InfluxDb {
        private String url;
        private String username;
        private String password;
        private String database;
        private boolean gzip = false;
        private int queryChunkSize = 5000;
        private int connectTimeout = 10;
        private int readTimeout = 60;

        public String getUrl() { return url; }
        public void setUrl(String u) { this.url = u; }

        public String getUsername() { return username; }
        public void setUsername(String u) { this.username = u; }

        public String getPassword() { return password; }
        public void setPassword(String p) { this.password = p; }

        public String getDatabase() { return database; }
        public void setDatabase(String d) { this.database = d; }

        public boolean isGzip() { return gzip; }
        public void setGzip(boolean g) { this.gzip = g; }

        public int getQueryChunkSize() { return queryChunkSize; }
        public void setQueryChunkSize(int q) { this.queryChunkSize = q; }

        public int getConnectTimeout() { return connectTimeout; }
        public void setConnectTimeout(int c) { this.connectTimeout = c; }

        public int getReadTimeout() { return readTimeout; }
        public void setReadTimeout(int r) { this.readTimeout = r; }
    }

    // ═══════════════════════════════════════════════════════════════
    //  目标端 Lindorm TSDB 配置
    // ═══════════════════════════════════════════════════════════════
    public static class Lindorm {
        private final Tsdb tsdb = new Tsdb();
        public Tsdb getTsdb() { return tsdb; }

        public static class Tsdb {
            /** 写入模式: http (正式写入) 或 dry-run (仅解析空跑) */
            private String writerType = "http";
            private String url;
            private String username;
            private String password;
            private String database;
            private String table;

            /** 单次批量写入行数上限（Lindorm 硬限：2000） */
            private int batchSize = 2000;

            /** 单次写入字节上限（Lindorm 硬限：64MB，安全值设为 50MB） */
            private long maxBatchBytes = 50L * 1024 * 1024;

            private boolean gzip = true;
            private int connectTimeout = 10;
            private int readTimeout = 30;

            public String getWriterType() { return writerType; }
            public void setWriterType(String w) { this.writerType = w; }

            public String getUrl() { return url; }
            public void setUrl(String u) { this.url = u; }

            public String getUsername() { return username; }
            public void setUsername(String u) { this.username = u; }

            public String getPassword() { return password; }
            public void setPassword(String p) { this.password = p; }

            public String getDatabase() { return database; }
            public void setDatabase(String d) { this.database = d; }

            public String getTable() { return table; }
            public void setTable(String t) { this.table = t; }

            public int getBatchSize() { return batchSize; }
            public void setBatchSize(int b) { this.batchSize = b; }

            public long getMaxBatchBytes() { return maxBatchBytes; }
            public void setMaxBatchBytes(long m) { this.maxBatchBytes = m; }

            public boolean isGzip() { return gzip; }
            public void setGzip(boolean g) { this.gzip = g; }

            public int getConnectTimeout() { return connectTimeout; }
            public void setConnectTimeout(int c) { this.connectTimeout = c; }

            public int getReadTimeout() { return readTimeout; }
            public void setReadTimeout(int r) { this.readTimeout = r; }
        }
    }
}
