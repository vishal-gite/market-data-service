package com.marketdata.datalake.iceberg;

import java.io.Serializable;

/**
 * Environment-parameterized configuration for the Iceberg {@code JdbcCatalog} and its
 * S3-compatible (Garage) warehouse location. All values come from job arguments /
 * environment variables at job submission time - nothing is hardcoded, matching the
 * platform-wide "no hardcoded production values" rule from earlier phases.
 */
public final class IcebergBootstrapConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String jdbcUri;
    private final String jdbcUser;
    private final String jdbcPassword;
    private final String warehouseLocation;
    private final String s3Endpoint;
    private final String s3AccessKey;
    private final String s3SecretKey;

    public IcebergBootstrapConfig(String jdbcUri, String jdbcUser, String jdbcPassword,
                                   String warehouseLocation, String s3Endpoint,
                                   String s3AccessKey, String s3SecretKey) {
        this.jdbcUri = jdbcUri;
        this.jdbcUser = jdbcUser;
        this.jdbcPassword = jdbcPassword;
        this.warehouseLocation = warehouseLocation;
        this.s3Endpoint = s3Endpoint;
        this.s3AccessKey = s3AccessKey;
        this.s3SecretKey = s3SecretKey;
    }

    /** Builds config from a Flink {@code ParameterTool}-style string map / env vars at job startup. */
    public static IcebergBootstrapConfig fromEnv(java.util.Map<String, String> env) {
        return new IcebergBootstrapConfig(
                require(env, "ICEBERG_JDBC_URI"),
                env.getOrDefault("ICEBERG_JDBC_USER", "postgres"),
                env.getOrDefault("ICEBERG_JDBC_PASSWORD", ""),
                require(env, "ICEBERG_WAREHOUSE"),
                env.get("DATALAKE_S3_ENDPOINT"),
                env.get("DATALAKE_S3_ACCESS_KEY_ID"),
                env.get("DATALAKE_S3_SECRET_ACCESS_KEY")
        );
    }

    private static String require(java.util.Map<String, String> env, String key) {
        String value = env.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing required configuration: " + key);
        }
        return value;
    }

    public String jdbcUri() {
        return jdbcUri;
    }

    public String jdbcUser() {
        return jdbcUser;
    }

    public String jdbcPassword() {
        return jdbcPassword;
    }

    public String warehouseLocation() {
        return warehouseLocation;
    }

    public String s3Endpoint() {
        return s3Endpoint;
    }

    public String s3AccessKey() {
        return s3AccessKey;
    }

    public String s3SecretKey() {
        return s3SecretKey;
    }
}
