package com.lindorm.bench.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * 源端 InfluxDB 数据源配置属性类 (app.influxdb)。
 */
@Component
@ConfigurationProperties(prefix = "app.influxdb")
public class InfluxDbProperties {

    private String url;
    private String username;
    private String password;
    private String database;
    private boolean gzip = false;
    private int queryChunkSize = 5000;
    private int connectTimeout = 10;
    private int readTimeout = 60;
    private int writeTimeout = 10;

    public String getUrl() { return url; }
    public void setUrl(String url) { this.url = url; }
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }
    public String getDatabase() { return database; }
    public void setDatabase(String database) { this.database = database; }
    public boolean isGzip() { return gzip; }
    public void setGzip(boolean gzip) { this.gzip = gzip; }
    public int getQueryChunkSize() { return queryChunkSize; }
    public void setQueryChunkSize(int queryChunkSize) { this.queryChunkSize = queryChunkSize; }
    public int getConnectTimeout() { return connectTimeout; }
    public void setConnectTimeout(int connectTimeout) { this.connectTimeout = connectTimeout; }
    public int getReadTimeout() { return readTimeout; }
    public void setReadTimeout(int readTimeout) { this.readTimeout = readTimeout; }
    public int getWriteTimeout() { return writeTimeout; }
    public void setWriteTimeout(int writeTimeout) { this.writeTimeout = writeTimeout; }
}
