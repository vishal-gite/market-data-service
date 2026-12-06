package com.marketdata.datalake.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ArchiveRecordValidatorTest {

    private ArchiveCandleRecord validRecord() {
        ArchiveCandleRecord record = new ArchiveCandleRecord();
        record.setSchemaVersion(1);
        record.setRecordId(UUID.randomUUID().toString());
        record.setCanonicalInstrumentId(UUID.randomUUID().toString());
        record.setProvider("KITE");
        record.setProviderInstrumentToken(123456L);
        record.setExchange("NSE");
        record.setSegment("EQ");
        record.setTradingSymbol("RELIANCE");
        record.setInterval("DAY");
        Instant start = Instant.parse("2024-01-01T09:15:00Z");
        record.setBucketStartTime(start);
        record.setBucketEndTime(start.plus(1, ChronoUnit.DAYS));
        record.setOpen(new BigDecimal("2500.00"));
        record.setHigh(new BigDecimal("2550.00"));
        record.setLow(new BigDecimal("2490.00"));
        record.setClose(new BigDecimal("2510.00"));
        record.setVolume(1_000_000L);
        record.setOpenInterest(null);
        record.setSourceJobId(UUID.randomUUID().toString());
        record.setSourceChunkId(UUID.randomUUID().toString());
        record.setIngestedAt(Instant.now());
        record.setSourceSystem("s1-historical-backfill");
        return record;
    }

    @Test
    void validRecordPassesValidation() {
        assertThat(ArchiveRecordValidator.validate(validRecord())).isEmpty();
    }

    @Test
    void rejectsUnsupportedSchemaVersion() {
        ArchiveCandleRecord record = validRecord();
        record.setSchemaVersion(3);
        Optional<String> reason = ArchiveRecordValidator.validate(record);
        assertThat(reason).isPresent();
        assertThat(reason.get()).contains("schemaVersion");
    }

    @Test
    void acceptsSchemaVersion2WithArchiveSequence() {
        ArchiveCandleRecord record = validRecord();
        record.setSchemaVersion(2);
        record.setArchiveSequence(3);
        assertThat(ArchiveRecordValidator.validate(record)).isEmpty();
    }

    @Test
    void rejectsNegativeArchiveSequence() {
        ArchiveCandleRecord record = validRecord();
        record.setSchemaVersion(2);
        record.setArchiveSequence(-1);
        Optional<String> reason = ArchiveRecordValidator.validate(record);
        assertThat(reason).isPresent();
        assertThat(reason.get()).contains("archiveSequence");
    }

    @Test
    void rejectsMissingCanonicalInstrumentId() {
        ArchiveCandleRecord record = validRecord();
        record.setCanonicalInstrumentId(null);
        assertThat(ArchiveRecordValidator.validate(record)).isPresent();
    }

    @Test
    void rejectsInvertedBucketTimes() {
        ArchiveCandleRecord record = validRecord();
        record.setBucketEndTime(record.getBucketStartTime().minusSeconds(60));
        Optional<String> reason = ArchiveRecordValidator.validate(record);
        assertThat(reason).isPresent();
        assertThat(reason.get()).contains("bucketEndTime");
    }

    @Test
    void rejectsNegativeVolume() {
        ArchiveCandleRecord record = validRecord();
        record.setVolume(-1L);
        assertThat(ArchiveRecordValidator.validate(record)).isPresent();
    }

    @Test
    void rejectsInvalidOhlcWhereHighIsBelowClose() {
        ArchiveCandleRecord record = validRecord();
        record.setHigh(new BigDecimal("2400.00")); // below close (2510.00)
        Optional<String> reason = ArchiveRecordValidator.validate(record);
        assertThat(reason).isPresent();
        assertThat(reason.get()).contains("OHLC relationship");
    }

    @Test
    void rejectsNegativePrice() {
        ArchiveCandleRecord record = validRecord();
        record.setLow(new BigDecimal("-1.00"));
        assertThat(ArchiveRecordValidator.validate(record)).isPresent();
    }

    @Test
    void rejectsMissingTraceabilityIds() {
        ArchiveCandleRecord record = validRecord();
        record.setSourceJobId(null);
        Optional<String> reason = ArchiveRecordValidator.validate(record);
        assertThat(reason).isPresent();
        assertThat(reason.get()).contains("sourceJobId");
    }

    @Test
    void rejectsNegativeOpenInterestWhenPresent() {
        ArchiveCandleRecord record = validRecord();
        record.setOpenInterest(-5L);
        assertThat(ArchiveRecordValidator.validate(record)).isPresent();
    }
}
