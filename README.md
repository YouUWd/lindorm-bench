# Lindorm TSDB Benchmark Tool

A highly concurrent benchmarking tool for Alibaba Cloud Lindorm TSDB, built with Java 21 Virtual Threads and Spring Boot 3.3.

## Prerequisites
- Java 21+
- Maven 3.8+

## Build
```bash
mvn clean package -DskipTests
```

## Run
### Single Node
```bash
java -jar target/lindorm-bench-1.0.0-SNAPSHOT.jar --lindorm.bench.jdbc-url=jdbc:lindorm:tsdb:url=http://your-endpoint:8242
```

### Distributed Mode (e.g. 3 nodes)
Node 0:
```bash
java -jar target/lindorm-bench-1.0.0-SNAPSHOT.jar --lindorm.bench.shard.node-id=0 --lindorm.bench.shard.total-nodes=3
```
Node 1:
```bash
java -jar target/lindorm-bench-1.0.0-SNAPSHOT.jar --lindorm.bench.shard.node-id=1 --lindorm.bench.shard.total-nodes=3
```
Node 2:
```bash
java -jar target/lindorm-bench-1.0.0-SNAPSHOT.jar --lindorm.bench.shard.node-id=2 --lindorm.bench.shard.total-nodes=3
```

## Configuration
See `src/main/resources/application.yml` to adjust `batchSize`, `qpsPerDevice`, `durationSeconds`, and device/type numbers.

## Metrics
Metrics are exposed in Prometheus format at:
```
http://localhost:8080/actuator/prometheus
```
A JSON report `lindorm_bench_report.json` is generated at the end of the benchmark.
