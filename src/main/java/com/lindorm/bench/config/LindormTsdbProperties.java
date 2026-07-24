package com.lindorm.bench.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * 目标端 Lindorm TSDB 数据源配置属性类 (app.lindorm.tsdb)。
 */
@Component
@ConfigurationProperties(prefix = "app.lindorm.tsdb")
public class LindormTsdbProperties {

    private String writerType = "http";
    private String url;
    private String username;
    private String password = "";
    private String database;
    private String table = "device_metrics";
    private int maxConcurrentRequests = 100;
    private int batchSize = 20000;
    private boolean gzip = true;
    private int connectTimeout = 10;
    private int readTimeout = 30;

    public String getWriterType() { return writerType; }
    public void setWriterType(String writerType) { this.writerType = writerType; }
    public String getUrl() { return url; }
    public void setUrl(String url) { this.url = url; }
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }
    public String getDatabase() { return database; }
    public void setDatabase(String database) { this.database = database; }
    public String getTable() { return table; }
    public void setTable(String table) { this.table = table; }
    public int getMaxConcurrentRequests() { return maxConcurrentRequests; }
    public void setMaxConcurrentRequests(int maxConcurrentRequests) { this.maxConcurrentRequests = maxConcurrentRequests; }
    public int getBatchSize() { return batchSize; }
    public void setBatchSize(int batchSize) { this.batchSize = batchSize; }
    public boolean isGzip() { return gzip; }
    public void setGzip(boolean gzip) { this.gzip = gzip; }
    public int getConnectTimeout() { return connectTimeout; }
    public void setConnectTimeout(int connectTimeout) { this.connectTimeout = connectTimeout; }
    public int getReadTimeout() { return readTimeout; }
    public void setReadTimeout(int readTimeout) { this.readTimeout = readTimeout; }
}
