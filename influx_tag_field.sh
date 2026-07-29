#!/bin/bash

# ==========================================
# InfluxDB 1.8 数据库全表字段数精确统计脚本
# ==========================================

# 1. 数据库连接配置 (根据您的参数配置)
INFLUX_CMD="/root/influxdb/influxdb-1.8.10-1/usr/bin/influx"
HOST="192.168.60.251"
PORT="8086"
USER="user_jiuding"
PASS="Aa123456_root="
DB="jiuding_2025"

# 2. 输出结果的 CSV 文件名
OUTPUT_FILE="influx_tag_fields_$(date +%Y%m%d_%H%M%S).csv"

echo "================================================="
echo "开始连接数据库: $DB ..."
echo "================================================="

# 3. 获取所有的表名 (Measurements)
# 使用 csv 格式，跳过第一行表头，提取第三列的表名
MEASUREMENTS=$($INFLUX_CMD -host $HOST -port $PORT -username "$USER" -password "$PASS" -database "$DB" -format csv -execute "SHOW MEASUREMENTS" | sed '1d' | awk -F',' '{print $2}')

if [ -z "$MEASUREMENTS" ]; then
    echo "❌ 错误: 获取表列表失败，请检查网络连通性或账号密码！"
    exit 1
fi

TOTAL_TABLES=$(echo "$MEASUREMENTS" | wc -w)
echo "✅ 成功获取到 $TOTAL_TABLES 张表。开始执行字段精算..."
echo "表名(Measurement),Tag数量(Tag_Count),Tag列表(Tags),Field数量(Field_Count),Field列表(Fields)" > "$OUTPUT_FILE"

# 4. 循环遍历每张表，精确统计 Tag 和 Field
CURRENT=1
for MEAS_NAME in $MEASUREMENTS; do
    # 统计 Tag
    TAGS_RAW=$($INFLUX_CMD -host $HOST -port $PORT -username "$USER" -password "$PASS" -database "$DB" -format csv -execute "SHOW TAG KEYS FROM \"$MEAS_NAME\"" | sed '1d' | awk -F',' '{print $2}')
    TAG_COUNT=$(echo "$TAGS_RAW" | grep -v '^\s*$' | wc -l | tr -d ' ')
    TAG_LIST=$(echo "$TAGS_RAW" | grep -v '^\s*$' | paste -sd '|' -)

    # 统计 Field
    FIELDS_RAW=$($INFLUX_CMD -host $HOST -port $PORT -username "$USER" -password "$PASS" -database "$DB" -format csv -execute "SHOW FIELD KEYS FROM \"$MEAS_NAME\"" | sed '1d' | awk -F',' '{print $2}')
    FIELD_COUNT=$(echo "$FIELDS_RAW" | grep -v '^\s*$' | wc -l | tr -d ' ')
    FIELD_LIST=$(echo "$FIELDS_RAW" | grep -v '^\s*$' | paste -sd '|' -)

    # 在终端实时打印进度
    printf "[%3d/%3d] 表名: %-30s -> Tags: %-3s, Fields: %-3s\n" "$CURRENT" "$TOTAL_TABLES" "$MEAS_NAME" "$TAG_COUNT" "$FIELD_COUNT"

    # 写入 CSV 报告
    echo "$MEAS_NAME,$TAG_COUNT,$TAG_LIST,$FIELD_COUNT,$FIELD_LIST" >> "$OUTPUT_FILE"

    CURRENT=$((CURRENT+1))

    # ⚠️ 熔断保护机制：每次查询后强制休眠 0.2 秒
    # 作用：防止高频元数据查询把 InfluxDB 的内存打满导致崩溃
    sleep 0.2
done

echo "================================================="
echo "🎉 全库字段及标签统计完成！"
echo "📂 完整结果已保存至文件: $OUTPUT_FILE"
echo "================================================="