package com.lindorm.bench.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * 迁移任务全局切片控制属性配置类 (app.migration)。
 */
@Component
@ConfigurationProperties(prefix = "app.migration")
public class MigrationProperties {

    private String measurements = "*";
    private String deviceTag = "id";
    private String startTime;
    private String endTime;
    private int chunkDurationHours = 24;
    private int devicesPerChunk = 10;
    private int maxConcurrentQueries = 50;
    private String timezone = "Asia/Shanghai";
    private String narrowMeasurements = "device_msg_change";
    private java.util.Set<String> narrowMeasurementSet = new java.util.HashSet<>();

    public String getMeasurements() { return measurements; }
    public void setMeasurements(String measurements) { this.measurements = measurements; }
    public String getDeviceTag() { return deviceTag; }
    public void setDeviceTag(String deviceTag) { this.deviceTag = deviceTag; }
    public String getStartTime() { return startTime; }
    public void setStartTime(String startTime) { this.startTime = startTime; }
    public String getEndTime() { return endTime; }
    public void setEndTime(String endTime) { this.endTime = endTime; }
    public int getChunkDurationHours() { return chunkDurationHours; }
    public void setChunkDurationHours(int chunkDurationHours) { this.chunkDurationHours = chunkDurationHours; }
    public int getDevicesPerChunk() { return devicesPerChunk; }
    public void setDevicesPerChunk(int devicesPerChunk) { this.devicesPerChunk = devicesPerChunk; }
    public int getMaxConcurrentQueries() { return maxConcurrentQueries; }
    public void setMaxConcurrentQueries(int maxConcurrentQueries) { this.maxConcurrentQueries = maxConcurrentQueries; }
    public String getTimezone() { return timezone; }
    public void setTimezone(String timezone) { this.timezone = timezone; }
    
    public String getNarrowMeasurements() { return narrowMeasurements; }
    public void setNarrowMeasurements(String narrowMeasurements) {
        this.narrowMeasurements = narrowMeasurements;
        this.narrowMeasurementSet.clear();
        if (narrowMeasurements != null) {
            for (String s : narrowMeasurements.split(",")) {
                if (!s.trim().isEmpty()) {
                    this.narrowMeasurementSet.add(s.trim());
                }
            }
        }
    }
    
    // 兼容旧属性方法
    public String getNarrowMeasurement() { return narrowMeasurements; }
    public void setNarrowMeasurement(String narrowMeasurement) { setNarrowMeasurements(narrowMeasurement); }

    public boolean isNarrowMeasurement(String measurement) {
        if (measurement == null) return false;
        if (narrowMeasurementSet.contains(measurement)) return true;
        for (String pattern : narrowMeasurementSet) {
            if (pattern.contains("*")) {
                String regex = pattern.replace("*", ".*");
                if (measurement.matches(regex)) return true;
            }
        }
        return false;
    }
}
