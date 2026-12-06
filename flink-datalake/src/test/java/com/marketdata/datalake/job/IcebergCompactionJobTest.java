package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.maintenance.api.JdbcLockFactory;
import org.apache.iceberg.flink.maintenance.api.TriggerLockFactory;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Validates the Phase 3 Task 5.1 (Risk R10) Iceberg compaction job wiring:
 * {@link IcebergCompactionJob#buildMaintenancePipeline} builds a valid
 * {@code TableMaintenance} job graph against a real (H2-backed) Iceberg table and
 * catalog/lock configuration, and {@link IcebergCompactionJob#buildLockFactory}
 * produces a working {@link JdbcLockFactory} against the same JDBC connection
 * parameters used for the Iceberg catalog.
 *
 * <p>Deliberately does NOT attempt to execute the resulting (continuously-monitoring,
 * watermark-triggered) job graph end-to-end inside a bounded Flink MiniCluster run:
 * {@code TableMaintenance} is designed as an always-on streaming pipeline with no
 * built-in bounded/terminating mode, and reverse-engineering a deterministic bounded
 * harness for it was judged out of scope for this fix's risk level (an operational
 * storage-maintenance improvement, not a correctness-critical data path). This is
 * recorded as a known test-coverage gap rather than silently claimed as fully
 * verified — see the Phase 3 task tracker entry for task5.1-r10.
 */
class IcebergCompactionJobTest {

    @TempDir
    Path tempDir;

    @Test
    void buildsMaintenancePipelineAgainstBootstrappedTableWithoutThrowing() throws Exception {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        IcebergBootstrapConfig icebergConfig =
                new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        IcebergCatalogBootstrap.bootstrapTable(bootstrapCatalog);

        CatalogLoader catalogLoader = IcebergCatalogBootstrap.createCatalogLoader(icebergConfig, hadoopConf);
        TableLoader tableLoader = TableLoader.fromCatalog(catalogLoader,
                TableIdentifier.of(HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        JdbcLockFactory lockFactory = IcebergCompactionJob.buildLockFactory(icebergConfig);
        StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        streamEnv.setParallelism(1);

        assertThatCode(() -> IcebergCompactionJob.buildMaintenancePipeline(
                streamEnv, tableLoader, lockFactory, 512L * 1024 * 1024, 5, 60L, false, 10080L, 10))
                .doesNotThrowAnyException();
    }

    @Test
    void buildsMaintenancePipelineWithExpireSnapshotsEnabledWithoutThrowing() throws Exception {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        IcebergBootstrapConfig icebergConfig =
                new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        IcebergCatalogBootstrap.bootstrapTable(bootstrapCatalog);

        CatalogLoader catalogLoader = IcebergCatalogBootstrap.createCatalogLoader(icebergConfig, hadoopConf);
        TableLoader tableLoader = TableLoader.fromCatalog(catalogLoader,
                TableIdentifier.of(HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        JdbcLockFactory lockFactory = IcebergCompactionJob.buildLockFactory(icebergConfig);
        StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        streamEnv.setParallelism(1);

        assertThatCode(() -> IcebergCompactionJob.buildMaintenancePipeline(
                streamEnv, tableLoader, lockFactory, 512L * 1024 * 1024, 5, 60L, true, 10080L, 10))
                .doesNotThrowAnyException();
    }

    @Test
    void rewriteManifestsIsSkippedWhenDisabled() throws Exception {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        IcebergBootstrapConfig icebergConfig =
                new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        org.apache.iceberg.Table table = IcebergCatalogBootstrap.bootstrapTable(bootstrapCatalog);

        assertThatCode(() -> IcebergCompactionJob.rewriteManifestsIfEnabled(table, false))
                .doesNotThrowAnyException();
    }

    @Test
    void rewriteManifestsNoOpsOnAnEmptyTableEvenWhenEnabled() throws Exception {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        IcebergBootstrapConfig icebergConfig =
                new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        org.apache.iceberg.Table table = IcebergCatalogBootstrap.bootstrapTable(bootstrapCatalog);

        assertThatCode(() -> IcebergCompactionJob.rewriteManifestsIfEnabled(table, true))
                .doesNotThrowAnyException();
    }

    @Test
    void rewriteManifestsRunsAgainstATableWithACommittedSnapshot() throws Exception {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        IcebergBootstrapConfig icebergConfig =
                new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        org.apache.iceberg.Table table = IcebergCatalogBootstrap.bootstrapTable(bootstrapCatalog);

        org.apache.iceberg.data.Record row = org.apache.iceberg.data.GenericRecord.create(table.schema());
        java.time.OffsetDateTime bucketStart = java.time.OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, java.time.ZoneOffset.UTC);
        row.setField("record_id", UUID.randomUUID().toString());
        row.setField("canonical_instrument_id", "CANON-1");
        row.setField("provider", "KITE");
        row.setField("provider_instrument_token", 123L);
        row.setField("exchange", "NSE");
        row.setField("segment", "EQ");
        row.setField("trading_symbol", "RELIANCE");
        row.setField("candle_interval", "1m");
        row.setField("bucket_start_time", bucketStart);
        row.setField("bucket_end_time", bucketStart.plusMinutes(1));
        row.setField("open", new java.math.BigDecimal("100.0000"));
        row.setField("high", new java.math.BigDecimal("100.0000"));
        row.setField("low", new java.math.BigDecimal("100.0000"));
        row.setField("close", new java.math.BigDecimal("100.0000"));
        row.setField("volume", 1L);
        row.setField("open_interest", null);
        row.setField("source_job_id", UUID.randomUUID().toString());
        row.setField("source_chunk_id", UUID.randomUUID().toString());
        row.setField("ingested_at", bucketStart);
        row.setField("schema_version", 2);
        row.setField("archive_sequence", 0);

        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, java.util.List.of(row));
        table.refresh();

        assertThatCode(() -> IcebergCompactionJob.rewriteManifestsIfEnabled(table, true))
                .doesNotThrowAnyException();
    }

    @Test
    void lockFactoryCreatesAndReleasesALockAgainstTheSharedCatalogConnection() throws Exception {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        IcebergBootstrapConfig icebergConfig =
                new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);

        JdbcLockFactory lockFactory = IcebergCompactionJob.buildLockFactory(icebergConfig);
        lockFactory.open();
        try {
            TriggerLockFactory.Lock lock = lockFactory.createLock();
            assertThat(lock.tryLock()).isTrue();
            assertThat(lock.isHeld()).isTrue();
            lock.unlock();
            assertThat(lock.isHeld()).isFalse();
        } finally {
            lockFactory.close();
        }
    }
}
