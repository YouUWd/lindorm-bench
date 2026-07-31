package com.lindorm.bench.model;

public class BenchmarkResult {
    private int fieldCount;
    private String timeWindow;
    private String category;
    private String planName;
    private long timeMs;
    private int rowCount;
    private String ratio;

    public BenchmarkResult() {}

    public BenchmarkResult(int fieldCount, String timeWindow, String category, String planName, long timeMs, int rowCount, String ratio) {
        this.fieldCount = fieldCount;
        this.timeWindow = timeWindow;
        this.category = category;
        this.planName = planName;
        this.timeMs = timeMs;
        this.rowCount = rowCount;
        this.ratio = ratio;
    }

    public int getFieldCount() { return fieldCount; }
    public void setFieldCount(int fieldCount) { this.fieldCount = fieldCount; }

    public String getTimeWindow() { return timeWindow; }
    public void setTimeWindow(String timeWindow) { this.timeWindow = timeWindow; }

    public String getCategory() { return category; }
    public void setCategory(String category) { this.category = category; }

    public String getPlanName() { return planName; }
    public void setPlanName(String planName) { this.planName = planName; }

    public long getTimeMs() { return timeMs; }
    public void setTimeMs(long timeMs) { this.timeMs = timeMs; }

    public int getRowCount() { return rowCount; }
    public void setRowCount(int rowCount) { this.rowCount = rowCount; }

    public String getRatio() { return ratio; }
    public void setRatio(String ratio) { this.ratio = ratio; }
}
