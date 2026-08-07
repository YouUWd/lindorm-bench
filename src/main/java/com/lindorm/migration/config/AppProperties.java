package com.lindorm.migration.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
        private String measurements;

        /** 设备唯一 ID 的 Tag Key 名称 */
        private String deviceTag;

        /** 迁移时间窗口开始时间（格式: yyyy-MM-dd HH:mm:ss） */
        private String startTime;

        /** 迁移时间窗口结束时间（格式: yyyy-MM-dd HH:mm:ss） */
        private String endTime;

        /** 默认切片时间粒度（小时），实际值由动态切分算法决定 */
        private int defaultChunkDurationHours;

        /** 最小切片时间粒度（小时） */
        private int minChunkDurationHours;

        /** 最大切片时间粒度（小时） */
        private int maxChunkDurationHours;

        /** 默认单个切片的设备数，实际值由动态切分算法决定 */
        private int defaultDevicesPerChunk;

        /** 最小单切片设备数 */
        private int minDevicesPerChunk;

        /** 最大单切片设备数 */
        private int maxDevicesPerChunk;

        /** 并发生产者（InfluxDB 查询）数量 */
        private int concurrentProducers;

        /** 并发消费者（Lindorm 写入）数量 */
        private int concurrentConsumers;

        /** 有界阻塞队列容量（反压控制） */
        private int queueCapacity;

        /** 单切片最大重试次数，超过后标记为 DEAD */
        private int maxRetryCount;

        /** 时区配置（用于时间窗口切割） */
        private String timezone;

        /**
         * 动态切分的复杂度基准值。
         * 当 C = fieldCount × deviceCount 超过此值时，系统将缩小设备组和时间窗口。
         */
        private long complexityBaseline;

        /** 时间戳精度：ms (毫秒) 或 ns (纳秒) */
        private String timePrecision;

        /** 控制台进度打印间隔（秒） */
        private int progressIntervalSeconds;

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
        private boolean gzip;
        private int queryChunkSize;
        private int connectTimeout;
        private int readTimeout;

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
            private String writerType;
            private String url;
            private String username;
            private String password;
            private String database;

            /** 单次写入字节上限（Lindorm 硬限：64MB，安全值设为 50MB） */
            private long maxBatchBytes;

            private boolean gzip;
            private int connectTimeout;
            private int readTimeout;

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

    /**
     * 在应用启动时，输出 yml 所有实际生效的配置数据
     */
    public void logEffectiveConfig(Logger log, String[] activeProfiles) {
        log.info("==================================================================");
        log.info(" Effective Application YML Configuration Data");
        log.info(" Active Profile(s)           : {}", (activeProfiles != null && activeProfiles.length > 0) ? String.join(", ", activeProfiles) : "default");
        log.info("------------------------------------------------------------------");
        log.info(" [app.migration]");
        log.info("   measurements              : {}", migration.getMeasurements());
        log.info("   deviceTag                 : {}", migration.getDeviceTag());
        log.info("   startTime                 : {}", migration.getStartTime());
        log.info("   endTime                   : {}", migration.getEndTime());
        log.info("   timePrecision             : {}", migration.getTimePrecision());
        log.info("   timezone                  : {}", migration.getTimezone());
        log.info("   defaultChunkDurationHours : {}", migration.getDefaultChunkDurationHours());
        log.info("   minChunkDurationHours     : {}", migration.getMinChunkDurationHours());
        log.info("   maxChunkDurationHours     : {}", migration.getMaxChunkDurationHours());
        log.info("   defaultDevicesPerChunk    : {}", migration.getDefaultDevicesPerChunk());
        log.info("   minDevicesPerChunk        : {}", migration.getMinDevicesPerChunk());
        log.info("   maxDevicesPerChunk        : {}", migration.getMaxDevicesPerChunk());
        log.info("   complexityBaseline        : {}", migration.getComplexityBaseline());
        log.info("   concurrentProducers       : {}", migration.getConcurrentProducers());
        log.info("   concurrentConsumers       : {}", migration.getConcurrentConsumers());
        log.info("   queueCapacity             : {}", migration.getQueueCapacity());
        log.info("   maxRetryCount             : {}", migration.getMaxRetryCount());
        log.info("   progressIntervalSeconds   : {}", migration.getProgressIntervalSeconds());
        log.info("------------------------------------------------------------------");
        log.info(" [app.influxdb]");
        log.info("   url                       : {}", influxdb.getUrl());
        log.info("   database                  : {}", influxdb.getDatabase());
        log.info("   username                  : {}", influxdb.getUsername());
        log.info("   password                  : {}", maskPassword(influxdb.getPassword()));
        log.info("   gzip                      : {}", influxdb.isGzip());
        log.info("   queryChunkSize            : {}", influxdb.getQueryChunkSize());
        log.info("   connectTimeout            : {} ms", influxdb.getConnectTimeout());
        log.info("   readTimeout               : {} ms", influxdb.getReadTimeout());
        log.info("------------------------------------------------------------------");
        log.info(" [app.lindorm.tsdb]");
        log.info("   writerType                : {}", lindorm.getTsdb().getWriterType());
        log.info("   url                       : {}", lindorm.getTsdb().getUrl());
        log.info("   database                  : {}", lindorm.getTsdb().getDatabase());
        log.info("   username                  : {}", lindorm.getTsdb().getUsername());
        log.info("   password                  : {}", maskPassword(lindorm.getTsdb().getPassword()));
        log.info("   maxBatchBytes             : {} ({})", lindorm.getTsdb().getMaxBatchBytes(), formatBytes(lindorm.getTsdb().getMaxBatchBytes()));
        log.info("   gzip                      : {}", lindorm.getTsdb().isGzip());
        log.info("   connectTimeout            : {} ms", lindorm.getTsdb().getConnectTimeout());
        log.info("   readTimeout               : {} ms", lindorm.getTsdb().getReadTimeout());
        log.info("==================================================================");
    }

    private String maskPassword(String pwd) {
        if (pwd == null || pwd.isEmpty()) {
            return "<empty>";
        }
        return "******";
    }

    private String formatBytes(long bytes) {
        if (bytes < 1024) return bytes + " B";
        int exp = (int) (Math.log(bytes) / Math.log(1024));
        char pre = "KMGTPE".charAt(exp - 1);
        return String.format("%.1f %cB", bytes / Math.pow(1024, exp), pre);
    }
}
