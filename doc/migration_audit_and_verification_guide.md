# Lindorm TSDB 数据迁移逻辑审计与准确性对比指南

## 1. 迁移核心逻辑与架构深度审计 (Migration Logic Audit)

### 1.1 数据流架构图 (Data Pipeline Architecture)
```
[InfluxDB 源端] (例如 device_msg_8_2 宽表)
       │ (HTTP CSV Stream, 按 Chunk 时间窗口与设备分组)
       ▼
[Producer 生产者 (InfluxQueryService)]
       │ (CSV 流式解析)
       ▼
[LineProtocolConverter (格式转换与 Unpivot 降维引擎)]
       ├── 宽表 Unpivot 降维 -> 将原多列 (l1, l2, h1...) 展平为 metric='l1', v=val 结构的窄表行
       └── 打包为 512KB Line Protocol 微批 Body
       │ 
       ▼
[LindormBatchWriter (Consumer 写入端)]
       │ (HTTP POST 写入 Lindorm TSDB 统一目标表 device_metrics)
       ▼
[Lindorm TSDB 目标表: device_metrics]
```

### 1.2 Schema 转换映射规则 (Schema Mapping Matrix)

| 对应组件 | 源端 InfluxDB (宽表模型) | 目标端 Lindorm TSDB (统一窄表 `device_metrics`) | 映射说明 |
| :--- | :--- | :--- | :--- |
| **表名 (Table)** | 包含 255 张源表 (例如 `device_msg_8_2`, `device_msg_1_1` ...) | 统一目标表 **`device_metrics`** | 全库数据统一汇聚写入目标表 `device_metrics` |
| **设备 Tag (Tag Key)** | Tag: `id = '240048'` | Tag: `id = '240048'` | 原 Tag 字段 1:1 透传 |
| **指标名称 (Metric Tag)** | 原宽表的数据列名 (例如 `l1`, `l2`) | Tag: `metric = 'l1'`, `metric = 'l2'` | 宽表物理列名降维转换为 Tag 字段 `metric` 的值 |
| **数值列 (Value Field)** | 原列名下的具体数值 | Field: **`v`** (例如 `v=12.34`) | 所有数值数据统一写入列名 **`v`** |
| **文本列 (String Field)** | 原列名下的字符串文本 | Field: **`s`** (例如 `s="OK"`) | 所有文本数据统一写入列名 **`s`** |

---

## 2. 精准数据比对 SQL 手册 (Verification Query Matrix)

以 **源表 `device_msg_8_2`**、**设备 `id = '240048'`**、**指标 `l1`, `l2`** 以及 **迁移时间范围 `2026-05-01 00:00:00 ~ 2026-07-01 00:00:00`** 为例：

### 2.1 目标端 Lindorm TSDB 比对 SQL (在 Lindorm CLI / `jdec>` 执行)

> **注**：Lindorm 中表名为 **`device_metrics`**，数据列为 **`v`**，时间使用标准 Local ISO 格式（`2026-05-01 00:00:00` 至 `2026-07-01 00:00:00`）。

```sql
SELECT metric, COUNT(v) AS total_count, SUM(v) AS sum_val, MIN(v) AS min_val, MAX(v) AS max_val FROM device_metrics WHERE id = '240048' AND metric IN ('l1', 'l2') AND time >= '2026-05-01 00:00:00' AND time < '2026-07-01 00:00:00' GROUP BY metric;
```

---

### 2.2 源端 InfluxDB 比对 SQL (在 InfluxDB 命令行或 HTTP API 执行)

> **注**：InfluxDB 中源表为 **`device_msg_8_2`**，`l1` 与 `l2` 为独立列，时间需转换为对应 UTC 格式（`2026-04-30T16:00:00Z ~ 2026-06-30T16:00:00Z`）。直接复制单行即可执行：

```sql
SELECT COUNT("l1") AS l1_count, SUM("l1") AS l1_sum, MIN("l1") AS l1_min, MAX("l1") AS l1_max, COUNT("l2") AS l2_count, SUM("l2") AS l2_sum, MIN("l2") AS l2_min, MAX("l2") AS l2_max FROM "device_msg_8_2" WHERE "id" = '240048' AND time >= '2026-04-30T16:00:00Z' AND time < '2026-06-30T16:00:00Z'
```

---

## 3. 验收标准与对齐规则 (Acceptance Standards)

对比两端查询结果：

1. Lindorm 输出中 `metric = 'l1'` 的 `total_count`, `sum_val`, `min_val`, `max_val` **与 InfluxDB 的 `l1_count`, `l1_sum`, `l1_min`, `l1_max` 完全相等**；
2. Lindorm 输出中 `metric = 'l2'` 的 `total_count`, `sum_val`, `min_val`, `max_val` **与 InfluxDB 的 `l2_count`, `l2_sum`, `l2_min`, `l2_max` 完全相等**。

**当且仅当上述数据点总数、汇总值与极值 100% 对齐时，判定该段数据迁移完全准确无误！**
