package com.marketdata.datalake.sink;

import com.marketdata.datalake.model.ArchiveRollingOptionRecord;
import org.apache.flink.types.Row;

/**
 * Converts an {@link ArchiveRollingOptionRecord} into a Flink {@link Row} in the exact column
 * order of {@link com.marketdata.datalake.iceberg.RollingOptionIcebergSchema#SCHEMA} (Batch 8,
 * closes KI-50), mirroring {@link ArchiveRecordRowConverter} for {@code FlinkSink.forRow(...)}.
 */
public final class ArchiveRollingOptionRecordRowConverter {

    private ArchiveRollingOptionRecordRowConverter() {
    }

    public static Row toRow(ArchiveRollingOptionRecord record) {
        Row row = new Row(26);
        row.setField(0, record.getRecordId());
        row.setField(1, record.getRollingSeriesId());
        row.setField(2, record.getDatasetCategory());
        row.setField(3, record.getSourceProvider());
        row.setField(4, record.getUnderlyingSecurityId());
        row.setField(5, record.getExchangeSegment());
        row.setField(6, record.getInstrumentType());
        row.setField(7, record.getExpiryFlag());
        row.setField(8, record.getExpiryCode());
        row.setField(9, record.getStrikeLabel());
        row.setField(10, record.getOptionType());
        row.setField(11, record.getObservationTime());
        row.setField(12, record.getOpen());
        row.setField(13, record.getHigh());
        row.setField(14, record.getLow());
        row.setField(15, record.getClose());
        row.setField(16, record.getVolume());
        row.setField(17, record.getOpenInterest());
        row.setField(18, record.getActualStrike());
        row.setField(19, record.getUnderlyingSpot());
        row.setField(20, record.getImpliedVolatility());
        row.setField(21, record.getSourceJobId());
        row.setField(22, record.getSourceChunkId());
        row.setField(23, record.getIngestedAt());
        row.setField(24, record.getSchemaVersion());
        row.setField(25, record.getIntervalMinutes());
        return row;
    }
}
