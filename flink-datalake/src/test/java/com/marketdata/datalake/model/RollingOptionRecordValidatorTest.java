package com.marketdata.datalake.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RollingOptionRecordValidatorTest {

    private ArchiveRollingOptionRecord validRecord() {
        ArchiveRollingOptionRecord record = new ArchiveRollingOptionRecord();
        record.setSchemaVersion(1);
        record.setRecordId(UUID.randomUUID().toString());
        record.setRollingSeriesId(UUID.randomUUID().toString());
        record.setDatasetCategory("ATM_RELATIVE_ROLLING_OPTION");
        record.setSourceProvider("DHAN");
        record.setUnderlyingSecurityId("13");
        record.setExchangeSegment("NSE_FNO");
        record.setInstrumentType("OPTIDX");
        record.setExpiryFlag("CURRENT");
        record.setExpiryCode(0);
        record.setStrikeLabel("ATM");
        record.setOptionType("CE");
        record.setObservationTime(Instant.parse("2024-01-01T09:15:00Z"));
        record.setSourceJobId(UUID.randomUUID().toString());
        record.setSourceChunkId(UUID.randomUUID().toString());
        record.setIngestedAt(Instant.now());
        record.setIntervalMinutes(5);
        return record;
    }

    @Test
    void acceptsAValidRecordWithAllFinancialFieldsMissing() {
        // All nullable financial fields deliberately unset -- "not requested" is valid.
        assertThat(RollingOptionRecordValidator.validate(validRecord())).isEmpty();
    }

    @Test
    void acceptsAValidRecordWithAllFinancialFieldsPopulated() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setOpen(new BigDecimal("100.00"));
        record.setHigh(new BigDecimal("110.00"));
        record.setLow(new BigDecimal("95.00"));
        record.setClose(new BigDecimal("105.00"));
        record.setVolume(5000L);
        record.setOpenInterest(1200L);
        record.setActualStrike(new BigDecimal("22000.00"));
        record.setUnderlyingSpot(new BigDecimal("21980.50"));
        record.setImpliedVolatility(new BigDecimal("0.185200"));

        assertThat(RollingOptionRecordValidator.validate(record)).isEmpty();
    }

    @Test
    void rejectsMissingRollingSeriesId() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setRollingSeriesId(null);

        Optional<String> reason = RollingOptionRecordValidator.validate(record);

        assertThat(reason).isPresent();
        assertThat(reason.get()).contains("rollingSeriesId");
    }

    @Test
    void rejectsMissingDatasetCategory() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setDatasetCategory(" ");

        assertThat(RollingOptionRecordValidator.validate(record)).contains(
                "missing datasetCategory (required to distinguish rolling-option data from exact-contract candles)");
    }

    @Test
    void rejectsNegativeVolume() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setVolume(-1L);

        assertThat(RollingOptionRecordValidator.validate(record)).contains("negative volume");
    }

    @Test
    void rejectsNegativeOpenInterest() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setOpenInterest(-5L);

        assertThat(RollingOptionRecordValidator.validate(record)).contains("negative openInterest");
    }

    @Test
    void rejectsNegativeActualStrike() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setActualStrike(new BigDecimal("-100"));

        assertThat(RollingOptionRecordValidator.validate(record)).contains("negative actualStrike");
    }

    @Test
    void rejectsNegativeImpliedVolatility() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setImpliedVolatility(new BigDecimal("-0.1"));

        assertThat(RollingOptionRecordValidator.validate(record)).contains("negative impliedVolatility");
    }

    @Test
    void rejectsInvertedOhlcRelationshipOnlyWhenAllFourArePresent() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setOpen(new BigDecimal("100"));
        record.setHigh(new BigDecimal("90")); // high below open: invalid
        record.setLow(new BigDecimal("80"));
        record.setClose(new BigDecimal("95"));

        assertThat(RollingOptionRecordValidator.validate(record)).contains(
                "invalid OHLC relationship (high must be >= open/low/close; low must be <= open/close)");
    }

    @Test
    void acceptsPartialOhlcSubsetWithoutRelationshipCheck() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setClose(new BigDecimal("105.00")); // only close requested/populated

        assertThat(RollingOptionRecordValidator.validate(record)).isEmpty();
    }

    @Test
    void rejectsUnsupportedSchemaVersion() {
        ArchiveRollingOptionRecord record = validRecord();
        record.setSchemaVersion(99);

        assertThat(RollingOptionRecordValidator.validate(record)).isPresent();
    }

    @Test
    void rejectsNonPositiveIntervalMinutes() {
        // Part 5 / C2: intervalMinutes is required so archived data alone reveals the
        // series' observation frequency -- a zero/negative value is never valid.
        ArchiveRollingOptionRecord record = validRecord();
        record.setIntervalMinutes(0);

        assertThat(RollingOptionRecordValidator.validate(record)).contains(
                "missing or non-positive intervalMinutes (required to know the series' observation frequency)");
    }
}
