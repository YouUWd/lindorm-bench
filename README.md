# Lindorm TSDB 高性能数据迁移与 Benchmark 工具

基于 **Java 21 虚拟线程 (Virtual Threads)** 与 **Spring Boot 3.3** 构建的超高性能、分布式断点续传 **InfluxDB -> Lindorm TSDB** 数据迁移与基准测试工具。

---

## 🏛️ 项目架构 (Architecture)

本项目采用**生产者-消费切片 (Task Chunking)** + **分布式断点持久化 (MySQL Checkpoint)** 架构，结合 Java 21 虚拟线程的高并发能力，实现百万级/秒时序数据的极致平滑迁移。

```mermaid
flowchart TD
    subgraph Source["源端数据源 (Intranet LAN)"]
        InfluxDB[InfluxDB 时序数据库]
    scope
    
    subgraph App["Lindorm-Bench 迁移引擎 (Java 21 Virtual Threads)"]
        Consumer[InfluxDbMigrationConsumer]
        
        subgraph Phase1["Phase 1: 切片发现引擎"]
            TagDiscovery["设备探活 (SHOW TAG VALUES)"]
            ChunkGenerator["时间窗口拆分 (1h/24h 粒度)"]
        end
        
        subgraph Checkpoint["断点续传控制器 (MySQL)"]
            MySQL[("MySQL (migration_chunks 表)\n唯一索引 uk_chunk 幂等")]
        end
        
        subgraph Phase2["Phase 2: 虚拟线程并发迁移引擎"]
            VT1["Virtual Thread 1"]
            VT2["Virtual Thread 2"]
            VTN["Virtual Thread N"]
        end
        
        subgraph Writer["目标端写入器 (LindormTsdbHttpWriter)"]
            Semaphore["Semaphore 并发控制 (Max HTTP)"]
            LineProtocol["Line Protocol 零拷贝组包"]
            GZIP["GZIP 流量压缩 (可选)"]
        end
    end
    
    subgraph Target["目标端 (Public / Intranet)"]
        Lindorm[Lindorm TSDB]
    end
    
    InfluxDB --> TagDiscovery
    TagDiscovery --> ChunkGenerator
    ChunkGenerator -->|INSERT IGNORE| MySQL
    
    MySQL -->|SELECT PENDING/FAILED| Consumer
    Consumer --> Phase2
    
    VT1 -->|SELECT * FROM ... WHERE device AND time| InfluxDB
    VT2 -->|SELECT * FROM ... WHERE device AND time| InfluxDB
    VTN -->|SELECT * FROM ... WHERE device AND time| InfluxDB
    
    VT1 --> Writer
    VT2 --> Writer
    VTN --> Writer
    
    Writer -->|HTTP POST Line Protocol| Lindorm
    Writer -->|UPDATE status='COMPLETED'| MySQL
```

---

## 🔄 数据流向 (Data Flow)

1. **Phase 1: 测点探活与切片预构建 (Discover & Chunking)**
   - 连接源端 InfluxDB，按通配符规则扫描目标 `Measurement`（如 `device_msg*`）；
   - 执行 `SHOW TAG VALUES` 探活获取全量设备 ID (`device_id`)；
   - 根据配置的时间范围 `start-time` ~ `end-time` 及粒度 `chunk-duration-hours`（如 1 小时），切分为 Task Chunks；
   - 通过 `INSERT IGNORE` 将切片幂等持久化至 MySQL `migration_chunks` 表（依托联合唯一索引 `uk_chunk` 保证重跑不覆盖已有进度）。

2. **Phase 2: 并发拉取与状态驱动 (State-Driven Parallel Migration)**
   - 从 MySQL 查询 `status IN ('PENDING', 'FAILED')` 的未完成切片任务；
   - 使用 Java 21 虚拟线程池并发调度切片；
   - 每个虚拟线程向源端 InfluxDB 发起精细化范围查询（以 UTC 时间戳定位）；
   - 提取数据集并实时转化为 Lindorm 兼容的 InfluxDB Line Protocol 格式。

3. **Phase 3: 批处理提交与断点更新 (Batch Write & Checkpoint Update)**
   - 组装成 Batch（如 3000~5000 行/包），通过 HTTP POST 批量写往 Lindorm TSDB Endpoint；
   - 提交成功后，实时触发 MySQL `UPDATE migration_chunks SET status='COMPLETED'` 标记切片完成；
   - 若中途强行中断或报错，下一次启动时自动**秒级跳过已完成切片，无缝续传**。

---

## ⚙️ 配置文件说明 (`application.yml`)

项目所有关键运行参数均已解耦至 `src/main/resources/application.yml`，无任何硬编码：

```yaml
spring:
  main:
    web-application-type: none       # 纯 CLI 模式，不启动 Web 容器
  threads:
    virtual:
      enabled: true                  # 开启 Java 21 虚拟线程支持
  datasource:
    url: jdbc:mysql://192.168.60.101:3306/lindorm_bench?...
    username: root
    password: jdec_platform123
    hikari:
      maximum-pool-size: 60          # 数据库连接池（匹配高并发切片更新）
      minimum-idle: 20

app:
  # 1. 迁移任务切片控制 (应用级)
  migration:
    measurements: 'device_msg*'      # 待迁移的 Measurement（支持通配符 *）
    device-tag: id                   # 设备唯一标识 Tag 名称
    start-time: '2025-01-01 00:00:00'# 迁移窗口开始时间
    end-time: '2025-01-02 00:00:00'  # 迁移窗口结束时间
    chunk-duration-hours: 1          # 切片粒度（小时）
    max-concurrent-queries: 20       # 并发拉取切片数（建议 20~30）
    timezone: 'Asia/Shanghai'        # 业务时间戳时区
    narrow-measurement: 'device_msg_change' # 特殊窄表名称

  # 2. 源端 InfluxDB 数据源
  influxdb:
    url: http://192.168.60.251:8086
    username: user_jiuding
    password: Aa123456_root=
    database: jiuding_2025
    gzip: false                      # 内网拉取建议关闭 GZIP 节省 CPU
    connect-timeout: 10              # HTTP 建连超时（秒）
    read-timeout: 60                 # HTTP 读取超时（秒）
    write-timeout: 10

  # 3. 目标端 Lindorm TSDB 写入配置
  lindorm:
    tsdb:
      writer-type: http              # 'http' 真实写入 / 'dry-run' 仅分析不写入
      url: http://ld-bp118x178f669j470-proxy-tsdb-pub.lindorm.rds.aliyuncs.com:8242
      username: root
      password: ""
      database: jdec
      table: influxdb_device_metrics # 目标表名
      max-concurrent-requests: 20    # 写入 Lindorm 最大并发 HTTP 数（建议 20~30）
      batch-size: 3000               # 单次 HTTP 提交行协议条数（建议 3000~5000）
      gzip: true                     # 跨公网写入建议开启 GZIP 节省带宽
      connect-timeout: 10
      read-timeout: 30
```

---

## 🛠️ 开发与运维指导文档 (Developer & Guide)

### 1. 环境准备
- **JDK 21+**（必须启用 Virtual Threads 特性）
- **Maven 3.8+**
- **MySQL 5.7+ / 8.0+**（存储断点信息，会自动创建 `migration_chunks` 表）

### 2. 编译打包
```bash
mvn clean package -DskipTests
```

### 3. 本地运行与调试
直接使用 Spring Boot 插件启动：
```bash
mvn spring-boot:run
```

或使用打包后的 Jar 包独立运行：
```bash
java -jar target/lindorm-bench-1.0.0-SNAPSHOT.jar
```

### 4. 性能调优与降压指南
当迁移过程中发现源端 InfluxDB 或目标端 Lindorm 压力过大时：
- **Lindorm 出现 HTTP 503 / Timeout / 内存高**：
  - 降低 `app.lindorm.tsdb.max-concurrent-requests`（如从 100 降至 20）；
  - 降低 `app.lindorm.tsdb.batch-size`（如从 20000 降至 3000）。
- **InfluxDB 查询慢 / 拒绝连接**：
  - 降低 `app.migration.max-concurrent-queries`（如从 100 降至 20）。
- **网络传输瓶颈**：
  - 若读写均在公网，将 `app.influxdb.gzip` 与 `app.lindorm.tsdb.gzip` 均设为 `true`；
  - 若读写均在阿里云同一 VPC 内网，将两者均设为 `false` 获得最高 throughput。

---

## 📜 关键目录结构

```
lindorm-bench/
├── src/main/java/com/lindorm/bench/
│   ├── GatewayApplication.java              # 应用主入口 (CommandLineRunner)
│   ├── consumer/
│   │   └── InfluxDbMigrationConsumer.java   # 迁移核心控制引擎 (Phase 1 & Phase 2)
│   ├── repository/
│   │   └── CheckpointRepository.java        # 断点续传 MySQL 持久化仓储
│   ├── writer/
│   │   ├── LindormTsdbHttpWriter.java       # Lindorm HTTP 批量写入组件
│   │   └── DryRunMetricsWriter.java         # 空跑统计分析写入器
│   └── spi/
│       ├── MetricsWriter.java               # 写入器 SPI 接口
│       └── MetricTask.java                  # 内存批处理任务包装
└── src/main/resources/
    └── application.yml                      # 应用核心配置文件
```
