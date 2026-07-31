package com.lindorm.bench.model;

public class BenchmarkPlanItem {
    private String scenarioName;
    private String isoStart;
    private String isoEnd;
    private DownsamplePolicy downsamplePolicy;
    private boolean isDownsampleOnly;

    public BenchmarkPlanItem(String scenarioName, String isoStart, String isoEnd, DownsamplePolicy downsamplePolicy, boolean isDownsampleOnly) {
        this.scenarioName = scenarioName;
        this.isoStart = isoStart;
        this.isoEnd = isoEnd;
        this.downsamplePolicy = downsamplePolicy;
        this.isDownsampleOnly = isDownsampleOnly;
    }

    public String getScenarioName() { return scenarioName; }
    public String getIsoStart() { return isoStart; }
    public String getIsoEnd() { return isoEnd; }
    public DownsamplePolicy getDownsamplePolicy() { return downsamplePolicy; }
    public boolean isDownsampleOnly() { return isDownsampleOnly; }
}
