package com.marketdata.config.database;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import javax.sql.DataSource;

@Configuration
public class DataSourceConfig {

    @Value("${spring.datasource.url}")
    private String jdbcUrl;

    @Value("${spring.datasource.username}")
    private String username;

    @Value("${spring.datasource.password}")
    private String password;

    @Bean
    @Primary
    public DataSource dataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(username);
        config.setPassword(password);
        config.setDriverClassName("org.postgresql.Driver");

        // Pool Sizing
        config.setMaximumPoolSize(25);
        config.setMinimumIdle(10);
        config.setPoolName("MarketData-HikariCP");

        // Timeouts
        config.setConnectionTimeout(20000); // 20s
        config.setIdleTimeout(300000);       // 5m
        config.setMaxLifetime(1200000);     // 20m
        config.setValidationTimeout(3000);   // 3s

        // PostgreSQL & Timescale performance tweaks
        config.addDataSourceProperty("cachePrepStmts", "true");
        config.addDataSourceProperty("prepStmtCacheSize", "250");
        config.addDataSourceProperty("prepStmtCacheSqlLimit", "2048");
        config.addDataSourceProperty("useServerPrepStmts", "true");
        config.addDataSourceProperty("reWriteBatchedInserts", "true"); // Crucial for bulk candle/tick batch writes

        return new HikariDataSource(config);
    }
}