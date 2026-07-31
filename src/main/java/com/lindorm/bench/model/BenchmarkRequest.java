package com.lindorm.bench.model;

import java.util.List;

public class BenchmarkRequest {
    private String influxUrl;
    private String influxAuthUser;
    private String influxAuthPass;
    private String influxTable;

    private String lindormUrl;
    private String lindormAuthUser;
    private String lindormAuthPass;

    private String deviceId;
    private List<Integer> fieldCounts;
    private int rounds = 5;

    private String isoStart;
    private String isoEnd;

    private int lindormConcurrency = 32; // 虚拟线程并发信号量许可数 (0 为不限制，>0 为最大许可数，默认32)
    private int maxFieldsPerQuery = 8; // 单线程切片并行查询的最大字段数 (默认8个)

    public BenchmarkRequest() {}

    public String getInfluxUrl() { return influxUrl; }
    public void setInfluxUrl(String influxUrl) { this.influxUrl = influxUrl; }

    public String getInfluxAuthUser() { return influxAuthUser; }
    public void setInfluxAuthUser(String influxAuthUser) { this.influxAuthUser = influxAuthUser; }

    public String getInfluxAuthPass() { return influxAuthPass; }
    public void setInfluxAuthPass(String influxAuthPass) { this.influxAuthPass = influxAuthPass; }

    public String getInfluxTable() { return influxTable; }
    public void setInfluxTable(String influxTable) { this.influxTable = influxTable; }

    public String getLindormUrl() { return lindormUrl; }
    public void setLindormUrl(String lindormUrl) { this.lindormUrl = lindormUrl; }

    public String getLindormAuthUser() { return lindormAuthUser; }
    public void setLindormAuthUser(String lindormAuthUser) { this.lindormAuthUser = lindormAuthUser; }

    public String getLindormAuthPass() { return lindormAuthPass; }
    public void setLindormAuthPass(String lindormAuthPass) { this.lindormAuthPass = lindormAuthPass; }

    public String getDeviceId() { return deviceId; }
    public void setDeviceId(String deviceId) { this.deviceId = deviceId; }

    public List<Integer> getFieldCounts() { return fieldCounts; }
    public void setFieldCounts(List<Integer> fieldCounts) { this.fieldCounts = fieldCounts; }

    public int getRounds() { return rounds; }
    public void setRounds(int rounds) { this.rounds = rounds; }

    public String getIsoStart() { return isoStart; }
    public void setIsoStart(String isoStart) { this.isoStart = isoStart; }

    public String getIsoEnd() { return isoEnd; }
    public void setIsoEnd(String isoEnd) { this.isoEnd = isoEnd; }

    public int getLindormConcurrency() { return lindormConcurrency; }
    public void setLindormConcurrency(int lindormConcurrency) { this.lindormConcurrency = lindormConcurrency; }

    public int getMaxFieldsPerQuery() { return maxFieldsPerQuery; }
    public void setMaxFieldsPerQuery(int maxFieldsPerQuery) { this.maxFieldsPerQuery = maxFieldsPerQuery; }
}
