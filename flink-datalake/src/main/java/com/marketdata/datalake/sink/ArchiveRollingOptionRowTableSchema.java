package com.marketdata.datalake.sink;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.types.Row;

/**
 * Flink {@link TableSchema} mirroring {@link
 * com.marketdata.datalake.iceberg.RollingOptionIcebergSchema#SCHEMA} field-for-field and in the
 * same order as {@link ArchiveRollingOptionRecordRowConverter#toRow} (Batch 8, closes KI-50),
 * required by Iceberg's {@code FlinkSink.forRow(DataStream, TableSchema)} API. See {@link
 * ArchiveRowTableSchema}'s javadoc for why {@link #ROW_TYPE_INFO} is built directly from {@link
 * Types} rather than derived from {@link #SCHEMA}.
 */
public final class ArchiveRollingOptionRowTableSchema {

    public static final TypeInformation<Row> ROW_TYPE_INFO = new RowTypeInfo(
            new TypeInformation[] {
                Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
                Types.STRING, Types.STRING, Types.INT, Types.STRING, Types.STRING, Types.INSTANT,
                Types.BIG_DEC, Types.BIG_DEC, Types.BIG_DEC, Types.BIG_DEC, Types.LONG, Types.LONG,
                Types.BIG_DEC, Types.BIG_DEC, Types.BIG_DEC, Types.STRING, Types.STRING,
                Types.INSTANT, Types.INT, Types.INT
            },
            new String[] {
                "record_id", "rolling_series_id", "dataset_category", "source_provider",
                "underlying_security_id", "exchange_segment", "instrument_type", "expiry_flag",
                "expiry_code", "strike_label", "option_type", "observation_time", "open", "high",
                "low", "close", "volume", "open_interest", "actual_strike", "underlying_spot",
                "implied_volatility", "source_job_id", "source_chunk_id", "ingested_at",
                "schema_version", "interval_minutes"
            });

    public static final TableSchema SCHEMA = TableSchema.builder()
            .field("record_id", DataTypes.STRING().notNull())
            .field("rolling_series_id", DataTypes.STRING().notNull())
            .field("dataset_category", DataTypes.STRING().notNull())
            .field("source_provider", DataTypes.STRING().notNull())
            .field("underlying_security_id", DataTypes.STRING().notNull())
            .field("exchange_segment", DataTypes.STRING().notNull())
            .field("instrument_type", DataTypes.STRING().notNull())
            .field("expiry_flag", DataTypes.STRING().notNull())
            .field("expiry_code", DataTypes.INT().notNull())
            .field("strike_label", DataTypes.STRING().notNull())
            .field("option_type", DataTypes.STRING().notNull())
            .field("observation_time", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).notNull())
            .field("open", DataTypes.DECIMAL(18, 4))
            .field("high", DataTypes.DECIMAL(18, 4))
            .field("low", DataTypes.DECIMAL(18, 4))
            .field("close", DataTypes.DECIMAL(18, 4))
            .field("volume", DataTypes.BIGINT())
            .field("open_interest", DataTypes.BIGINT())
            .field("actual_strike", DataTypes.DECIMAL(18, 4))
            .field("underlying_spot", DataTypes.DECIMAL(18, 4))
            .field("implied_volatility", DataTypes.DECIMAL(18, 6))
            .field("source_job_id", DataTypes.STRING().notNull())
            .field("source_chunk_id", DataTypes.STRING().notNull())
            .field("ingested_at", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).notNull())
            .field("schema_version", DataTypes.INT().notNull())
            .field("interval_minutes", DataTypes.INT().notNull())
            .build();

    private ArchiveRollingOptionRowTableSchema() {
    }
}
