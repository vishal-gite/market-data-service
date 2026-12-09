package com.marketdata.datalake.iceberg;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;

/**
 * Iceberg table schema for Dhan ATM-relative rolling-option historical observations
 * ({@code historical.rolling_option_observations}) -- Batch 8 (closes KI-50).
 *
 * <p>Deliberately a <strong>separate table</strong> from {@link HistoricalCandleIcebergSchema}
 * (same {@code historical} namespace, distinct table name): a rolling-option observation does
 * not identify one immutable exchange-listed options contract the way an exact-contract candle
 * does (see {@code com.marketdata.historical.dhan.rollingoption.RollingOptionObservation}'s
 * javadoc in the main module). Mixing the two under one logical dataset identity would let a
 * downstream consumer silently misinterpret a rolling ATM series as a single contract's
 * historical price history -- the mandate's "exact-contract versus rolling-option identity"
 * requirement forbids this.
 *
 * <p>{@code actual_strike}, {@code open}/{@code high}/{@code low}/{@code close}, {@code volume},
 * {@code open_interest}, {@code underlying_spot} and {@code implied_volatility} are all
 * {@code optional}: Dhan's rolling-option endpoint only returns the fields the caller explicitly
 * requested ({@code RollingOptionSeriesRequest#requiredData()}), so {@code null} here always
 * means "not requested", never "observed zero" -- the same never-fabricate convention used
 * throughout S1. Prices use {@code decimal(18,4)} (never floating point), matching the candle
 * schema's financial-precision convention.
 *
 * <p>{@code interval_minutes} (field id 26, Part 5 / C2 fix, additive) is the series' candle
 * interval in minutes -- previously only present in the operational
 * {@code rolling_option_ingestion_jobs} row and never carried through to archived data. Rows
 * written before this fix do not have this column backfilled; Iceberg resolves it as a schema
 * migration (existing readers/writers remain compatible, new reads simply see the added field).
 */
public final class RollingOptionIcebergSchema {

    public static final String NAMESPACE = "historical";
    public static final String TABLE_NAME = "rolling_option_observations";

    public static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "record_id", Types.StringType.get()),
            Types.NestedField.required(2, "rolling_series_id", Types.StringType.get()),
            Types.NestedField.required(3, "dataset_category", Types.StringType.get()),
            Types.NestedField.required(4, "source_provider", Types.StringType.get()),
            Types.NestedField.required(5, "underlying_security_id", Types.StringType.get()),
            Types.NestedField.required(6, "exchange_segment", Types.StringType.get()),
            Types.NestedField.required(7, "instrument_type", Types.StringType.get()),
            Types.NestedField.required(8, "expiry_flag", Types.StringType.get()),
            Types.NestedField.required(9, "expiry_code", Types.IntegerType.get()),
            Types.NestedField.required(10, "strike_label", Types.StringType.get()),
            Types.NestedField.required(11, "option_type", Types.StringType.get()),
            Types.NestedField.required(12, "observation_time", Types.TimestampType.withZone()),
            Types.NestedField.optional(13, "open", Types.DecimalType.of(18, 4)),
            Types.NestedField.optional(14, "high", Types.DecimalType.of(18, 4)),
            Types.NestedField.optional(15, "low", Types.DecimalType.of(18, 4)),
            Types.NestedField.optional(16, "close", Types.DecimalType.of(18, 4)),
            Types.NestedField.optional(17, "volume", Types.LongType.get()),
            Types.NestedField.optional(18, "open_interest", Types.LongType.get()),
            Types.NestedField.optional(19, "actual_strike", Types.DecimalType.of(18, 4)),
            Types.NestedField.optional(20, "underlying_spot", Types.DecimalType.of(18, 4)),
            Types.NestedField.optional(21, "implied_volatility", Types.DecimalType.of(18, 6)),
            Types.NestedField.required(22, "source_job_id", Types.StringType.get()),
            Types.NestedField.required(23, "source_chunk_id", Types.StringType.get()),
            Types.NestedField.required(24, "ingested_at", Types.TimestampType.withZone()),
            Types.NestedField.required(25, "schema_version", Types.IntegerType.get()),
            Types.NestedField.required(26, "interval_minutes", Types.IntegerType.get())
    );

    private RollingOptionIcebergSchema() {
    }
}
