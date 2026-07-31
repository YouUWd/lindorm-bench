package com.lindorm.bench.model;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class TimeSeriesChartData {
    private String deviceId;
    private String sampleInterval;
    private long totalPoints;
    private long executionTimeMs;
    private String querySql;
    private List<String> timestamps = new ArrayList<>();
    private List<SeriesItem> series = new ArrayList<>();

    public String getDeviceId() { return deviceId; }
    public void setDeviceId(String deviceId) { this.deviceId = deviceId; }

    public String getSampleInterval() { return sampleInterval; }
    public void setSampleInterval(String sampleInterval) { this.sampleInterval = sampleInterval; }

    public long getTotalPoints() { return totalPoints; }
    public void setTotalPoints(long totalPoints) { this.totalPoints = totalPoints; }

    public long getExecutionTimeMs() { return executionTimeMs; }
    public void setExecutionTimeMs(long executionTimeMs) { this.executionTimeMs = executionTimeMs; }

    public String getQuerySql() { return querySql; }
    public void setQuerySql(String querySql) { this.querySql = querySql; }

    public List<String> getTimestamps() { return timestamps; }
    public void setTimestamps(List<String> timestamps) { this.timestamps = timestamps; }

    public List<SeriesItem> getSeries() { return series; }
    public void setSeries(List<SeriesItem> series) { this.series = series; }

    public static class SeriesItem {
        private String metric;
        private List<Double> data = new ArrayList<>();

        public SeriesItem() {}
        public SeriesItem(String metric, List<Double> data) {
            this.metric = metric;
            this.data = data;
        }

        public String getMetric() { return metric; }
        public void setMetric(String metric) { this.metric = metric; }

        public List<Double> getData() { return data; }
        public void setData(List<Double> data) { this.data = data; }
    }
}
