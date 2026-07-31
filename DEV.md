# 📖 Lindorm-Bench 项目代码结构详解

## 一、项目概述

`lindorm-bench` 是一个基于 **Java 21 虚拟线程 (Virtual Threads)** + **Spring Boot 3.3** 构建的**超高性能、分布式断点续传**数据迁移与基准测试工具，核心功能是将 **InfluxDB** 时序数据迁移到 **阿里云 Lindorm TSDB**。

### 核心技术栈

| 技术 | 用途 |
|------|------|
| Java 21 Virtual Threads | 高并发调度（百万级/秒） |
| Spring Boot 3.3 | 应用框架 + 配置管理 |
| MySQL | 断点续传 checkpoint 持久化 |
| InfluxDB Java Client | 源端数据读取 |
| Lindorm TSDB Client | 目标端写入 |
| HikariCP | 数据库连接池 |
| Docker | 容器化部署 |

---

## 二、整体架构

采用 **生产者-消费者 + 任务切片 (Task Chunking) + MySQL 断点持久化** 架构：

```
InfluxDB → [Phase 1: 探活&切片] → MySQL(断点) → [Phase 2: 虚拟线程并发拉取] → [Phase 3: 批量写入Lindorm] → MySQL(更新状态)
```

### 三阶段数据流

1. **Phase 1 - 切片发现**：扫描 InfluxDB Measurement → 探活设备 ID → 按时间窗口+设备组切分为 Chunk → `INSERT IGNORE` 持久化到 MySQL
2. **Phase 2 - 并发迁移**：从 MySQL 拉取 `PENDING/FAILED` 任务 → 虚拟线程并发查询 InfluxDB → CSV 流式解析为 Line Protocol
3. **Phase 3 - 批量写入**：攒包发送至 Lindorm → 成功后 `UPDATE status='COMPLETED'` → 失败自动重试，超限标记 `DEAD`

---

## 三、目录结构总览

```
lindorm-bench/
├── pom.xml                          # Maven 构建配置 (Java 21 + Spring Boot 3.3)
├── README.md                        # 项目文档（含架构图、配置说明、调优指南）
├── DEV.md                           # 开发者代码结构详解（本文件）
├── Dockerfile                       # Docker 镜像构建 (JDK 21 JRE)
├── docker-compose.yml               # Docker Compose 编排
├── docker-run.sh                    # 一键构建运行脚本
├── influx_tag_field.sh              # InfluxDB 全表字段统计脚本
├── influx_tag_field.csv             # 字段统计结果数据
│
├── src/main/java/com/lindorm/migration/
│   ├── MigrationApplication.java          # 🔹 应用主入口 (CommandLineRunner)
│   ├── config/
│   │   └── AppProperties.java             # 配置绑定类 (app.* 配置)
│   ├── core/
│   │   ├── ChunkManager.java              # 切片管理器 (动态切分 + 状态管理)
│   │   └── MigrationOrchestrator.java     # 迁移编排器 (生产者-消费者调度)
│   ├── producer/
│   │   ├── InfluxQueryService.java        # InfluxDB HTTP 查询服务
│   │   └── LineProtocolConverter.java     # CSV → Line Protocol 转换器
│   ├── consumer/
│   │   └── LindormWriteService.java       # Lindorm TSDB HTTP 写入服务
│   ├── repository/
│   │   └── ChunkRepository.java           # MySQL 断点持久化仓储
│   ├── model/
│   │   ├── MigrationChunk.java            # 切片任务实体
│   │   ├── ChunkStatus.java               # 切片状态枚举 (PENDING→PROCESSING→COMPLETED/FAILED/DEAD)
│   │   ├── MeasurementMeta.java           # Measurement 元数据 (复杂度计算)
│   │   └── WriteBatch.java                # 写入批次对象 (含毒丸机制)
│   └── monitor/
│       ├── MigrationMetrics.java          # 全局并发指标累加器 (LongAdder)
│       └── MigrationMonitor.java          # 进度监控器 (秒级心跳 + 瓶颈诊断)
│
├── src/main/resources/
│   ├── application.yml                    # 主配置 (profile 切换)
│   ├── application-dev.yml                # 开发环境配置
│   └── application-prod.yml               # 生产环境配置
│
└── src/test/java/com/lindorm/bench/
    ├── ConcurrentQueryBenchmark.java           # 窄表 vs 宽表查询性能对比
    ├── InfluxVsLindormBenchmarkRunner.java     # InfluxDB vs Lindorm 多维度基准测试
    └── WideTableBenchmarkRunner.java           # 超宽表 (2269字段) 多维度基准测试
```

---

## 四、核心模块详解

### 1️⃣ `MigrationApplication.java` — 应用入口

- **路径**：`src/main/java/com/lindorm/migration/MigrationApplication.java`
- Spring Boot 启动类，实现 `CommandLineRunner`（纯 CLI 模式，无 Web 容器）
- 启动流程：`ChunkManager.initializeTasks()` → `MigrationOrchestrator.start()`
- 使用 `@EnableConfigurationProperties(AppProperties.class)` 启用类型安全配置绑定

### 2️⃣ `config/AppProperties.java` — 配置绑定类

- **路径**：`src/main/java/com/lindorm/migration/config/AppProperties.java`
- 映射 `application.yml` 中 `app.*` 下的所有配置项
- 三大配置分组：
  - `Migration`：切片控制（时间窗口、设备分组、并发数、重试次数、时区等）
  - `InfluxDb`：源端 InfluxDB 连接（URL、认证、超时、chunk_size）
  - `Lindorm.Tsdb`：目标端 Lindorm 写入（URL、认证、batch_size、GZIP、超时）

### 3️⃣ `core/ChunkManager.java` — 切片管理器

- **路径**：`src/main/java/com/lindorm/migration/core/ChunkManager.java`
- **动态切分算法**：根据复杂度指数 `C = fieldCount × deviceCount` 动态调整切片粒度
  - `C` 极大 → 缩小设备组 + 缩短时间窗口（1小时/单设备）
  - `C` 极小 → 放宽设备组 + 延长时间窗口（24小时/100设备）
- 启动时自动建表、恢复宕机中断的 `PROCESSING` 任务
- 批量 `INSERT IGNORE` 持久化切片任务（每 5000 条一批）

### 4️⃣ `core/MigrationOrchestrator.java` — 迁移编排器

- **路径**：`src/main/java/com/lindorm/migration/core/MigrationOrchestrator.java`
- **Master 线程**：循环从 MySQL 拉取待执行 Chunk，通过信号量控制并发
- **Producer（虚拟线程）**：查询 InfluxDB → CSV 流式解析 → 攒包推入 `BlockingQueue`
- **Consumer（虚拟线程）**：常驻拉取队列 → 动态聚包（128KB~3MB）→ HTTP POST 写入 Lindorm
- **反压机制**：`BlockingQueue` 容量限制 + `Semaphore` 并发控制
- **优雅停机**：毒丸（Poison Pill）+ `@PreDestroy` 30秒超时关闭
- **任务状态回调**：通过 `CompletableFuture` 监听写入结果，成功则标记 `COMPLETED`，失败则标记 `FAILED`

### 5️⃣ `producer/InfluxQueryService.java` — InfluxDB 查询服务

- **路径**：`src/main/java/com/lindorm/migration/producer/InfluxQueryService.java`
- 使用 JDK 21 `HttpClient`（HTTP/1.1 + 虚拟线程执行器）
- 元数据查询：`SHOW MEASUREMENTS` / `SHOW TAG VALUES` / `SHOW FIELD KEYS`
- `queryCsvStream()` 支持 chunked 流式下载，零拷贝传递 `InputStream` 给回调函数
- 支持 Basic Auth 认证 + 可配置超时

### 6️⃣ `producer/LineProtocolConverter.java` — 协议转换器

- **路径**：`src/main/java/com/lindorm/migration/producer/LineProtocolConverter.java`
- CSV → Lindorm Line Protocol 流式转换
- **窄表模式**：直接映射（`id`, `metric`, `v`/`s`, `time`）
- **宽表模式**：Unpivot 展开为统一窄表格式（每个 field → 一行）
- 每 256KB 攒一个 `WriteBatch` 推入队列
- 引号感知的 CSV 解析器，处理含逗号的 tags 字段
- 数值清洗（去除前导零）+ 类型自动识别（数值/字符串）

### 7️⃣ `consumer/LindormWriteService.java` — Lindorm 写入服务

- **路径**：`src/main/java/com/lindorm/migration/consumer/LindormWriteService.java`
- HTTP POST 写入 `/api/v2/write`
- 支持 GZIP 压缩（跨公网节省 80%+ 带宽）
- 内置 10 次重试 + 200~500ms 随机抖动退避
- 支持 `dry-run` 模式（仅解析不写入，用于性能压测）
- 聚合发送多个 `WriteBatch`（跨 Chunk 批量组合包）

### 8️⃣ `repository/ChunkRepository.java` — MySQL 仓储

- **路径**：`src/main/java/com/lindorm/migration/repository/ChunkRepository.java`
- 自动建表 `migration_chunks`（唯一索引 `uk_chunk` 保证幂等）
- `INSERT IGNORE` 批量插入切片任务
- 乐观锁 `markAsProcessing()` 防止多线程重复拉取
- 状态流转：`PENDING → PROCESSING → COMPLETED / FAILED → DEAD`
- 宕机恢复：`resetProcessingToPending()` 重置中断任务

### 9️⃣ `model/` — 数据模型

| 类 | 路径 | 说明 |
|----|------|------|
| `MigrationChunk.java` | `model/MigrationChunk.java` | 切片任务实体，映射 MySQL `migration_chunks` 表 |
| `ChunkStatus.java` | `model/ChunkStatus.java` | 状态枚举：`PENDING` / `PROCESSING` / `COMPLETED` / `FAILED` / `DEAD` |
| `MeasurementMeta.java` | `model/MeasurementMeta.java` | Measurement 元数据，计算复杂度 `C = fieldCount × deviceCount` |
| `WriteBatch.java` | `model/WriteBatch.java` | 写入批次对象，含毒丸（Poison Pill）优雅停机机制 |

### 🔟 `monitor/` — 监控模块

| 类 | 路径 | 说明 |
|----|------|------|
| `MigrationMetrics.java` | `monitor/MigrationMetrics.java` | 全局并发指标累加器（基于 `LongAdder`，消除 CAS 锁竞争） |
| `MigrationMonitor.java` | `monitor/MigrationMonitor.java` | 进度监控器：秒级心跳（速率+瓶颈诊断）+ 周期报告（状态分布+QPS） |

---

## 五、配置体系

| 配置文件 | 路径 | 说明 |
|----------|------|------|
| `application.yml` | `src/main/resources/application.yml` | 主配置，通过 `SPRING_PROFILES_ACTIVE` 切换环境 |
| `application-dev.yml` | `src/main/resources/application-dev.yml` | 开发环境（内网 InfluxDB 192.168.60.251） |
| `application-prod.yml` | `src/main/resources/application-prod.yml` | 生产环境（阿里云 Lindorm + HTTPS InfluxDB） |

关键配置项均支持环境变量覆盖（如 `${INFLUX_URL:默认值}`），实现配置与代码完全解耦。

### 核心配置项说明

```yaml
app:
  migration:
    measurements: 'device_msg_*'        # 待迁移 Measurement（支持通配符）
    device-tag: id                       # 设备唯一标识 Tag 名称
    start-time: '2025-01-01 00:00:00'    # 迁移窗口开始时间
    end-time: '2025-04-01 00:00:00'      # 迁移窗口结束时间
    concurrent-producers: 24             # InfluxDB 并发查询线程数
    concurrent-consumers: 12             # Lindorm 并发写入线程数
    queue-capacity: 1000                 # 内存队列容量（反压控制）
    max-retry-count: 3                   # 失败最大重试次数
  influxdb:
    url: http://192.168.60.251:8086      # 源端 InfluxDB 地址
    gzip: false                          # 内网关闭 GZIP 节省 CPU
  lindorm:
    tsdb:
      writer-type: http                  # http(正式写入) / dry-run(空跑测试)
      batch-size: 2000                   # 单次写入行数上限
      max-batch-bytes: 131072            # 单次 HTTP Body 字节上限 (128KB)
      gzip: true                         # 跨公网开启 GZIP 节省带宽
```

---

## 六、测试模块

| 测试类 | 路径 | 功能 |
|--------|------|------|
| `ConcurrentQueryBenchmark.java` | `src/test/java/com/lindorm/bench/` | 对比 3 种查询方案：窄表 IN 查询 / 引擎端 SQL Pivot / 虚拟线程+客户端内存 Pivot |
| `InfluxVsLindormBenchmarkRunner.java` | `src/test/java/com/lindorm/bench/` | InfluxDB vs Lindorm 多维度（1分钟/1小时/24小时 × 明细/聚合）性能对比，5轮取均值 |
| `WideTableBenchmarkRunner.java` | `src/test/java/com/lindorm/bench/` | 超宽表（`device_msg_88_2`，2269字段）InfluxDB vs Lindorm 多维度（1小时/1天/1天降采样）性能对比，5轮取均值 |

### 测试覆盖场景

- **明细点查询**：原生宽表 vs 窄表 IN vs SQL Pivot vs 客户端内存 Pivot
- **降采样聚合**：InfluxDB MEAN 聚合 vs Lindorm SQL Pivot 聚合 vs PREDOWNSAMPLE Hint + SAMPLE BY
- **时间维度**：1分钟 / 1小时 / 24小时三个时间窗口
- **超宽表场景**：2269字段（`device_msg_88_2`）的 1小时/1天明细与1天降采样对比，验证极端宽表下窄表 Pivot 方案的可扩展性

---

## 七、部署方式

### 本地运行

```bash
# 编译打包
mvn clean package -DskipTests

# Spring Boot 插件启动
mvn spring-boot:run

# 或 Jar 包独立运行
java -jar target/lindorm-bench-1.0.0-SNAPSHOT.jar
```

### Docker 部署

```bash
# 一键构建启动
./docker-run.sh

# 或使用 docker-compose
docker-compose up -d
```

- `Dockerfile`：基于 Eclipse Temurin JDK 21 JRE 镜像
- `docker-compose.yml`：编排配置，支持环境变量覆盖
- `docker-run.sh`：一键脚本，`--net=host` 直连宿主机 MySQL

### JVM 调优参数

```
-Xms2g -Xmx2g -XX:+UseG1GC -XX:+UseStringDeduplication -Dfile.encoding=UTF-8
```

---

## 八、关键设计亮点

1. **动态切片算法**：根据表复杂度自适应调整切片粒度，避免大表 OOM、小表效率低
2. **虚拟线程高并发**：`Executors.newVirtualThreadPerTaskExecutor()` 实现轻量级百万并发
3. **流式零拷贝解析**：CSV → Line Protocol 直接操作 `byte[]`，避免大量 String 对象产生 GC 压力
4. **断点续传**：MySQL checkpoint + 乐观锁，重启秒级跳过已完成任务
5. **反压控制**：`BlockingQueue` + `Semaphore` 双重限流，保护源端和目标端
6. **宽表 Unpivot**：将 InfluxDB 宽表统一展开为 Lindorm 窄表格式存储
7. **随机抖动退避**：重试时 200~500ms 随机抖动，防止所有线程同步死睡
8. **毒丸优雅停机**：通过 `WriteBatch.poisonPill()` 通知消费者线程安全退出

---

## 九、辅助脚本

| 文件 | 说明 |
|------|------|
| `influx_tag_field.sh` | InfluxDB 1.8 全表字段精确统计脚本，输出 Tag/Field 数量与列表至 CSV |
| `influx_tag_field.csv` | 字段统计结果数据 |
| `.gitignore` | Git 忽略规则 |