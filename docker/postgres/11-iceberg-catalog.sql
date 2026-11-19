-- Phase 7: dedicated database for the Iceberg JDBC catalog (flink-datalake/).
-- Kept separate from market_data_db so Iceberg's own catalog tables
-- (iceberg_tables, iceberg_namespace_properties) never share a schema/migration
-- history with the Flyway-managed application schema.
CREATE DATABASE iceberg_catalog;
GRANT ALL PRIVILEGES ON DATABASE iceberg_catalog TO market_user;

\connect iceberg_catalog
GRANT USAGE, CREATE ON SCHEMA public TO market_user;
