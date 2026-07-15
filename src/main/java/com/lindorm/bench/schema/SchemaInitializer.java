package com.lindorm.bench.schema;

import com.lindorm.bench.config.BenchmarkProperties;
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
    private final BenchmarkProperties properties;

    public SchemaInitializer(DataSource dataSource, BenchmarkProperties properties) {
        this.dataSource = dataSource;
        this.properties = properties;
    }

    public void initialize() {
        if (properties.getSchema() == null || !properties.getSchema().isAutoCreateTables()) {
            log.info("Schema auto-create is disabled, skipping table creation.");
            return;
        }

        int tableCount = properties.getTableCount();
        int fieldCount = properties.getWrite().getFieldCount();
        log.info("Starting schema initialization for {} tables, each with {} payload fields...", tableCount, fieldCount);

        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {

            for (int i = 1; i <= tableCount; i++) {
                String tableName = "stress_table_" + i;
                try {
                    log.info("Dropping table if exists: {}", tableName);
                    stmt.execute("DROP TABLE IF EXISTS " + tableName);
                } catch (Exception e) {
                    log.warn("Could not drop table {}", tableName, e);
                }

                String createSql = buildCreateTableSql(tableName, fieldCount);
                log.info("Creating table: {}", tableName);
                stmt.execute(createSql);
            }
            log.info("Schema initialization completed.");
        } catch (Exception e) {
            log.error("Failed to initialize schema", e);
            throw new RuntimeException("Schema initialization failed", e);
        }
    }

    private String buildCreateTableSql(String tableName, int fieldCount) {
        StringBuilder sql = new StringBuilder();
        sql.append("CREATE TABLE IF NOT EXISTS ").append(tableName).append(" (\n");
        sql.append("    id          VARCHAR TAG,\n");
        sql.append("    time        TIMESTAMP,\n");
        for (int i = 1; i <= fieldCount; i++) {
            sql.append("    p").append(i).append(" VARCHAR");
            if (i < fieldCount) {
                sql.append(",\n");
            } else {
                sql.append("\n");
            }
        }
        sql.append(")");
        return sql.toString();
    }
}
