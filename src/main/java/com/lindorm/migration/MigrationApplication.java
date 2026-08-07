package com.lindorm.migration;

import com.lindorm.migration.config.AppProperties;
import com.lindorm.migration.core.ChunkManager;
import com.lindorm.migration.core.MigrationOrchestrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;

import org.springframework.core.env.Environment;

@SpringBootApplication
@EnableConfigurationProperties(AppProperties.class)
public class MigrationApplication {

    private static final Logger log = LoggerFactory.getLogger(MigrationApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(MigrationApplication.class, args);
    }

    @Bean
    public CommandLineRunner run(ChunkManager chunkManager, 
                                 MigrationOrchestrator orchestrator,
                                 AppProperties appProperties,
                                 Environment env,
                                 ApplicationContext ctx) {
        return args -> {
            log.info("Starting Lindorm Migration Tool...");

            // 0. 输出 yml 所有实际生效的数据
            appProperties.logEffectiveConfig(log, env.getActiveProfiles());

            // 1. 初始化并生成/校验所有 Chunk 任务
            try {
                chunkManager.initializeTasks();
            } catch (Exception e) {
                log.error("Failed to initialize chunk tasks", e);
                SpringApplication.exit(ctx, () -> 1);
                return;
            }
            
            // 2. 启动核心生产者-消费者编排器
            orchestrator.start();
            
            log.info("Migration orchestrator started. Monitor will report progress.");
        };
    }
}
