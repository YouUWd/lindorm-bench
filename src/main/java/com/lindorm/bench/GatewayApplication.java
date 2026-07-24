package com.lindorm.bench;

import com.lindorm.bench.consumer.InfluxDbMigrationConsumer;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Lindorm Bench 数据迁移工具主入口启动类。
 * <p>
 * 该类作为 Spring Boot 批处理 CLI 应用的入口，负责初始化 Spring ApplicationContext 容器，
 * 并在命令行模式下启动 InfluxDB 迁移消费者逻辑，主线程阻塞等待任务完全完成后优雅退出。
 */
@SpringBootApplication
@EnableScheduling
public class GatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }

    /**
     * 应用启动后的命令行执行器逻辑。
     *
     * @param ctx Spring 应用上下文
     * @param migrationConsumer 自动注入的 InfluxDB 迁移消费者 Bean
     * @return CommandLineRunner 实例
     */
    @Bean
    public CommandLineRunner run(ApplicationContext ctx, InfluxDbMigrationConsumer migrationConsumer) {
        return args -> {
            // 启动迁移消费者线程并阻塞等待完成
            migrationConsumer.start();
            migrationConsumer.join();
        };
    }
}
