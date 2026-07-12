package com.lindorm.bench.model;

public class DeviceType {
    private final String typeId;
    private final int fieldCount;
    private final String tableName;

    public DeviceType(String typeId, int fieldCount) {
        this.typeId = typeId;
        this.fieldCount = fieldCount;
        this.tableName = typeId; // One table per device type
    }

    public String getTypeId() {
        return typeId;
    }

    public int getFieldCount() {
        return fieldCount;
    }

    public String getTableName() {
        return tableName;
    }

    public String buildCreateTableSql() {
        StringBuilder sql = new StringBuilder();
        sql.append("CREATE TABLE IF NOT EXISTS ").append(tableName).append(" (\n");
        sql.append("    device_id   VARCHAR TAG,\n");
        sql.append("    region      VARCHAR TAG,\n");
        sql.append("    time        TIMESTAMP,\n");
        for (int i = 1; i <= fieldCount; i++) {
            sql.append("    field_").append(i).append(" DOUBLE");
            if (i < fieldCount) {
                sql.append(",\n");
            } else {
                sql.append("\n");
            }
        }
        sql.append(")");
        return sql.toString();
    }

    public String buildInsertSql() {
        StringBuilder sql = new StringBuilder();
        sql.append("INSERT INTO ").append(tableName).append(" (device_id, region, time");
        for (int i = 1; i <= fieldCount; i++) {
            sql.append(", field_").append(i);
        }
        sql.append(") VALUES (?, ?, ?");
        for (int i = 1; i <= fieldCount; i++) {
            sql.append(", ?");
        }
        sql.append(")");
        return sql.toString();
    }
}
