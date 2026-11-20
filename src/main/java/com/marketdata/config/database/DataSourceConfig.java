package com.marketdata.config.database;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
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

    /**
     * E2 fix: this bean previously hardcoded pool sizing/timeouts directly on a
     * {@code HikariConfig} object, which silently shadowed the
     * {@code spring.datasource.hikari.*} block in application.yml -- editing that
     * yml block (e.g. to tune connection-timeout for faster DB-outage failover)
     * had zero effect, because this manually-constructed bean never read it.
     * Binding with {@code @ConfigurationProperties(prefix = "spring.datasource.hikari")}
     * is the same mechanism Spring Boot's own Hikari autoconfiguration uses, so the
     * yml block (pool size, timeouts, data-source-properties) now actually takes effect.
     */
    @Bean
    @Primary
    @ConfigurationProperties(prefix = "spring.datasource.hikari")
    public DataSource dataSource() {
        HikariDataSource dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(jdbcUrl);
        dataSource.setUsername(username);
        dataSource.setPassword(password);
        dataSource.setDriverClassName("org.postgresql.Driver");
        return dataSource;
    }
}