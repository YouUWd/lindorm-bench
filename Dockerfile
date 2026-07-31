# ===================================================================
# Lindorm vs InfluxDB 读性能对比测试平台 Dockerfile
# ===================================================================

# 使用 Eclipse Temurin 官方 JDK 21 基础镜像 (Ubuntu Jammy)
FROM swr.cn-north-4.myhuaweicloud.com/ddn-k8s/docker.io/library/eclipse-temurin:21-jre-jammy

# 设置工作目录
WORKDIR /app

# 设置时区为 Asia/Shanghai
ENV TZ=Asia/Shanghai
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

# 默认激活生产环境配置文件 (application-prod.yml)
ENV SPRING_PROFILES_ACTIVE=prod

# JVM 参数设置 (G1 垃圾回收器 + 针对 2G~4G 容器内存优化)
ENV JAVA_OPTS="-Xms1g -Xmx2g -XX:+UseG1GC -XX:+UseStringDeduplication -Dfile.encoding=UTF-8"

# 直接将上传到 target/ 目录下的 jar 包复制进镜像
COPY target/lindorm-bench-*.jar /app/app.jar

# 暴露 8080 Web 端口
EXPOSE 8080

# 挂载物理日志目录
VOLUME /app/logs

# 启动容器 (保持 Web 容器运行在 8080 端口，激活 prod 配置)
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/app.jar --spring.profiles.active=${SPRING_PROFILES_ACTIVE}"]
