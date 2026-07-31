package com.lindorm.bench.model;

import java.util.List;

public class TimeSeriesQueryRequest {
    private String deviceId;
    private List<String> metrics;
    private String isoStart;
    private String isoEnd;
    private String targetDb; // "influx" 或 "lindorm"，默认 "lindorm"

    public String getDeviceId() { return deviceId; }
    public void setDeviceId(String deviceId) { this.deviceId = deviceId; }

    public List<String> getMetrics() { return metrics; }
    public void setMetrics(List<String> metrics) { this.metrics = metrics; }

    public String getIsoStart() { return isoStart; }
    public void setIsoStart(String isoStart) { this.isoStart = isoStart; }

    public String getIsoEnd() { return isoEnd; }
    public void setIsoEnd(String isoEnd) { this.isoEnd = isoEnd; }

    public String getTargetDb() { return targetDb != null ? targetDb : "lindorm"; }
    public void setTargetDb(String targetDb) { this.targetDb = targetDb; }
}
