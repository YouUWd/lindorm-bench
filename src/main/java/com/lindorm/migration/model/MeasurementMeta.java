package com.lindorm.migration.model;

import java.util.List;
import java.util.Map;

/**
 * 一个 InfluxDB Measurement 的元数据信息。
 * 在 ChunkManager 初始化阶段，通过 SHOW TAG KEYS / SHOW FIELD KEYS 等
 * InfluxQL 命令获取，用于计算动态切分的复杂度指数 C = fieldCount × tagValueCount。
 */
public class MeasurementMeta {

    /** Measurement 名称，如 device_msg_001 */
    private final String measurement;

    /** 所有设备 ID 列表（由 SHOW TAG VALUES 获得） */
    private final List<String> deviceIds;

    /** 字段名 → 字段类型 (float, integer, string, boolean)，由 SHOW FIELD KEYS 获得 */
    private final Map<String, String> fieldTypes;

    /** 是否为窄表（窄表不需要 Unpivot） */
    private final boolean narrowTable;

    public MeasurementMeta(String measurement, List<String> deviceIds,
                           Map<String, String> fieldTypes, boolean narrowTable) {
        this.measurement = measurement;
        this.deviceIds = deviceIds;
        this.fieldTypes = fieldTypes;
        this.narrowTable = narrowTable;
    }

    public String getMeasurement() { return measurement; }

    public List<String> getDeviceIds() { return deviceIds; }

    public Map<String, String> getFieldTypes() { return fieldTypes; }

    public boolean isNarrowTable() { return narrowTable; }

    /** Field 个数 */
    public int getFieldCount() { return fieldTypes.size(); }

    /** 设备（Tag Value）个数 */
    public int getDeviceCount() { return deviceIds.size(); }

    /**
     * 复杂度指数 C = fieldCount × deviceCount。
     * 用于动态决定切片的设备组大小和时间窗口长度。
     */
    public long getComplexity() {
        long devCount = Math.max(1, getDeviceCount());
        long fCount = getFieldCount();
        // 对于 50 列以上的极宽大表，赋予 10 倍复杂度权重，强制将其切分为 1 小时/Chunk 的精细时间窗口
        if (fCount >= 50) {
            return fCount * devCount * 10;
        }
        return fCount * devCount;
    }

    @Override
    public String toString() {
        return "MeasurementMeta{" +
                "measurement='" + measurement + '\'' +
                ", devices=" + deviceIds.size() +
                ", fields=" + fieldTypes.size() +
                ", complexity=" + getComplexity() +
                ", narrow=" + narrowTable +
                '}';
    }
}
