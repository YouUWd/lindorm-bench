package com.lindorm.bench.schema;

import com.lindorm.bench.config.BenchmarkProperties;
import com.lindorm.bench.model.DeviceRegistry;
import com.lindorm.bench.model.DeviceType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Statement;

@Component
public class SchemaInitializer {
    private static final Logger log = LoggerFactory.getLogger(SchemaInitializer.class);

    private final DataSource dataSource;
    private final DeviceRegistry registry;
    private final BenchmarkProperties properties;

    public SchemaInitializer(DataSource dataSource, DeviceRegistry registry, BenchmarkProperties properties) {
        this.dataSource = dataSource;
        this.registry = registry;
        this.properties = properties;
    }

    public void initialize() {
        if (properties.getSchema() == null || !properties.getSchema().isAutoCreateTables()) {
            log.info("Schema auto-create is disabled, skipping table creation.");
            return;
        }

        log.info("Starting schema initialization for {} device types...", registry.getAllTypes().size());
        
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            
            for (DeviceType type : registry.getAllTypes()) {
                try {
                    stmt.execute("DROP TABLE IF EXISTS " + type.getTableName());
                } catch (Exception e) {
                    log.warn("Could not drop table {}", type.getTableName(), e);
                }
                String sql = type.buildCreateTableSql();
                stmt.execute(sql);
            }
            log.info("Schema initialization completed.");
        } catch (Exception e) {
            log.error("Failed to initialize schema", e);
            throw new RuntimeException("Schema initialization failed", e);
        }
    }
}
