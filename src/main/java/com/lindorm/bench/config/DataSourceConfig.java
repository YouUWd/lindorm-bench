package com.lindorm.bench.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;

@Configuration
public class DataSourceConfig {

    private final BenchmarkProperties properties;

    public DataSourceConfig(BenchmarkProperties properties) {
        this.properties = properties;
    }

    @Bean
    public DataSource dataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(properties.getJdbcUrl());
        config.setDriverClassName("com.aliyun.lindorm.table.client.Driver");
        
        BenchmarkProperties.PoolConfig poolProps = properties.getPool();
        if (poolProps != null) {
            config.setMaximumPoolSize(poolProps.getMaxSize());
            config.setMinimumIdle(poolProps.getMinIdle());
            config.setConnectionTimeout(poolProps.getConnectionTimeoutMs());
            config.setMaxLifetime(poolProps.getMaxLifetimeMs());
        }
        
        return new HikariDataSource(config);
    }
}
