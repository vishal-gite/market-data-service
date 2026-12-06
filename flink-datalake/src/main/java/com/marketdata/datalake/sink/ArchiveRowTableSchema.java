package com.marketdata.datalake.sink;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.types.Row;

/**
 * Flink {@link TableSchema} mirroring {@link
 * com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema#SCHEMA} field-for-field
 * and in the same order as {@link ArchiveRecordRowConverter#toRow}, required by
 * Iceberg's {@code FlinkSink.forRow(DataStream, TableSchema)} API.
 */
public final class ArchiveRowTableSchema {

    /**
     * {@link TypeInformation} for the {@code DataStream<Row>} feeding the Iceberg sink.
     *
     * <p>This is built directly from {@link Types} rather than derived from {@link #SCHEMA} via
     * {@code TableSchema.toRowType()}: Flink's legacy type-information converter cannot represent
     * {@code TIMESTAMP_WITH_LOCAL_TIME_ZONE} (its only reverse conversion target is {@link
     * java.time.Instant}, which the legacy converter does not support). {@link Types#INSTANT}
     * covers this directly and keeps the runtime row type fully explicit.
     */
    public static final TypeInformation<Row> ROW_TYPE_INFO = new RowTypeInfo(
            new TypeInformation[] {
                Types.STRING, Types.STRING, Types.STRING, Types.LONG, Types.STRING, Types.STRING,
                Types.STRING, Types.STRING, Types.INSTANT, Types.INSTANT, Types.BIG_DEC,
                Types.BIG_DEC, Types.BIG_DEC, Types.BIG_DEC, Types.LONG, Types.LONG, Types.STRING,
                Types.STRING, Types.INSTANT, Types.INT, Types.INT
            },
            new String[] {
                "record_id", "canonical_instrument_id", "provider", "provider_instrument_token",
                "exchange", "segment", "trading_symbol", "candle_interval", "bucket_start_time",
                "bucket_end_time", "open", "high", "low", "close", "volume", "open_interest",
                "source_job_id", "source_chunk_id", "ingested_at", "schema_version", "archive_sequence"
            });

    public static final TableSchema SCHEMA = TableSchema.builder()
            .field("record_id", DataTypes.STRING().notNull())
            .field("canonical_instrument_id", DataTypes.STRING().notNull())
            .field("provider", DataTypes.STRING().notNull())
            .field("provider_instrument_token", DataTypes.BIGINT().notNull())
            .field("exchange", DataTypes.STRING().notNull())
            .field("segment", DataTypes.STRING().notNull())
            .field("trading_symbol", DataTypes.STRING().notNull())
            .field("candle_interval", DataTypes.STRING().notNull())
            .field("bucket_start_time", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).notNull())
            .field("bucket_end_time", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).notNull())
            .field("open", DataTypes.DECIMAL(18, 4).notNull())
            .field("high", DataTypes.DECIMAL(18, 4).notNull())
            .field("low", DataTypes.DECIMAL(18, 4).notNull())
            .field("close", DataTypes.DECIMAL(18, 4).notNull())
            .field("volume", DataTypes.BIGINT().notNull())
            .field("open_interest", DataTypes.BIGINT())
            .field("source_job_id", DataTypes.STRING().notNull())
            .field("source_chunk_id", DataTypes.STRING().notNull())
            .field("ingested_at", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).notNull())
            .field("schema_version", DataTypes.INT().notNull())
            .field("archive_sequence", DataTypes.INT())
            .build();

    private ArchiveRowTableSchema() {
    }
}
