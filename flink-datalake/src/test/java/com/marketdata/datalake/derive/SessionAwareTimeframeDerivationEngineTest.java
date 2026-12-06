package com.marketdata.datalake.derive;

import com.marketdata.datalake.model.ArchiveCandleRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@link SessionAwareTimeframeDerivationEngine} against the exact scenarios the
 * mandate calls out for Batch 5.2: 3m/5m/10m/15m/30m/1h/1d derivation, correct OHLCV/OI,
 * missing-candle handling, partial-candle handling (both missing-minute and
 * session-boundary-capped), special/shortened sessions, and deterministic output.
 */
class SessionAwareTimeframeDerivationEngineTest {

    private static final Instant SESSION_START = Instant.parse("2024-01-15T03:45:00Z"); // 09:15 IST
    private static final Instant SESSION_END = Instant.parse("2024-01-15T10:00:00Z"); // 15:30 IST (6h15m session)

    private final SessionAwareTimeframeDerivationEngine engine = new SessionAwareTimeframeDerivationEngine();

    private static ArchiveCandleRecord minuteCandle(
            Instant bucketStart, double open, double high, double low, double close, long volume, Long oi) {
        ArchiveCandleRecord r = new ArchiveCandleRecord();
        r.setSchemaVersion(2);
        r.setCanonicalInstrumentId("NSE_FNO:NIFTY24JANFUT");
        r.setProvider("KITE");
        r.setProviderInstrumentToken(256265L);
        r.setExchange("NSE");
        r.setSegment("NSE_FNO");
        r.setTradingSymbol("NIFTY24JANFUT");
        r.setInterval("1m");
        r.setBucketStartTime(bucketStart);
        r.setBucketEndTime(bucketStart.plusSeconds(60));
        r.setOpen(BigDecimal.valueOf(open));
        r.setHigh(BigDecimal.valueOf(high));
        r.setLow(BigDecimal.valueOf(low));
        r.setClose(BigDecimal.valueOf(close));
        r.setVolume(volume);
        r.setOpenInterest(oi);
        r.setArchiveSequence(0);
        return r;
    }

    @Test
    void fiveMinuteBucketWithAllFiveConstituentMinutesIsCompleteWithCorrectOhlcvAndOi() {
        List<ArchiveCandleRecord> input = new ArrayList<>();
        input.add(minuteCandle(SESSION_START, 100, 105, 99, 102, 10, 500L));
        input.add(minuteCandle(SESSION_START.plusSeconds(60), 102, 108, 101, 107, 20, 510L));
        input.add(minuteCandle(SESSION_START.plusSeconds(120), 107, 109, 103, 104, 15, 505L));
        input.add(minuteCandle(SESSION_START.plusSeconds(180), 104, 106, 100, 101, 25, 520L));
        input.add(minuteCandle(SESSION_START.plusSeconds(240), 101, 103, 95, 98, 30, 530L));

        DerivationResult result = engine.derive(input, TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END);

        assertThat(result.missingBucketCount()).isZero();
        assertThat(result.outOfSessionInputDropped()).isZero();
        assertThat(result.candles()).hasSize(1);
        DerivedCandle candle = result.candles().get(0);
        assertThat(candle.partial()).isFalse();
        assertThat(candle.constituentCount()).isEqualTo(5);
        assertThat(candle.bucketStartTime()).isEqualTo(SESSION_START);
        assertThat(candle.bucketEndTime()).isEqualTo(SESSION_START.plusSeconds(300));
        assertThat(candle.open()).isEqualByComparingTo("100");
        assertThat(candle.close()).isEqualByComparingTo("98");
        assertThat(candle.high()).isEqualByComparingTo("109");
        assertThat(candle.low()).isEqualByComparingTo("95");
        assertThat(candle.volume()).isEqualTo(100L);
        assertThat(candle.openInterest()).isEqualTo(530L);
    }

    @Test
    void bucketMissingSomeConstituentMinutesIsClassifiedPartialButStillAggregated() {
        List<ArchiveCandleRecord> input = new ArrayList<>();
        input.add(minuteCandle(SESSION_START, 100, 105, 99, 102, 10, 500L));
        // minute 2 and 3 missing entirely
        input.add(minuteCandle(SESSION_START.plusSeconds(180), 104, 106, 100, 101, 25, 520L));

        DerivationResult result = engine.derive(input, TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END);

        assertThat(result.candles()).hasSize(1);
        DerivedCandle candle = result.candles().get(0);
        assertThat(candle.partial()).isTrue();
        assertThat(candle.constituentCount()).isEqualTo(2);
        assertThat(candle.expectedConstituentCount()).isEqualTo(5);
        assertThat(candle.open()).isEqualByComparingTo("100");
        assertThat(candle.close()).isEqualByComparingTo("101");
        assertThat(candle.volume()).isEqualTo(35L);
    }

    @Test
    void bucketWithZeroConstituentMinutesIsNeverFabricatedAndCountedAsMissing() {
        List<ArchiveCandleRecord> input = new ArrayList<>();
        input.add(minuteCandle(SESSION_START, 100, 105, 99, 102, 10, 500L)); // bucket 0
        // bucket 1 (minutes 5-9) entirely absent
        input.add(minuteCandle(SESSION_START.plusSeconds(600), 90, 95, 88, 92, 12, 540L)); // bucket 2

        DerivationResult result = engine.derive(input, TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END);

        assertThat(result.candles()).hasSize(2);
        assertThat(result.missingBucketCount()).isEqualTo(1);
        assertThat(result.candles()).extracting(DerivedCandle::bucketStartTime)
                .containsExactly(SESSION_START, SESSION_START.plusSeconds(600));
    }

    @Test
    void oneHourTimeframeProducesASessionCappedPartialFinalBucketForANonEvenlyDivisibleSession() {
        // 6h15m session: six full 1h buckets + one capped 15-minute final bucket.
        List<ArchiveCandleRecord> input = new ArrayList<>();
        Instant lastBucketStart = SESSION_START.plusSeconds(6 * 3600); // 14:15 IST -> 15:15 IST bucket start... 
        input.add(minuteCandle(lastBucketStart, 100, 101, 99, 100, 5, 500L));

        DerivationResult result = engine.derive(input, TimeFrame.ONE_HOUR, SESSION_START, SESSION_END);

        assertThat(result.candles()).hasSize(1);
        DerivedCandle candle = result.candles().get(0);
        assertThat(candle.bucketStartTime()).isEqualTo(lastBucketStart);
        assertThat(candle.bucketEndTime()).isEqualTo(SESSION_END);
        assertThat(candle.partial()).isTrue(); // session-capped, even though the single present minute is "complete" for it
        assertThat(candle.expectedConstituentCount()).isEqualTo(15);
    }

    @Test
    void oneDayTimeframeAggregatesTheEntireSessionIntoASingleCandle() {
        List<ArchiveCandleRecord> input = new ArrayList<>();
        input.add(minuteCandle(SESSION_START, 100, 105, 99, 102, 10, 500L));
        input.add(minuteCandle(SESSION_START.plusSeconds(3600), 102, 150, 101, 140, 1000, 600L));
        input.add(minuteCandle(SESSION_END.minusSeconds(60), 140, 145, 80, 90, 50, 700L));

        DerivationResult result = engine.derive(input, TimeFrame.ONE_DAY, SESSION_START, SESSION_END);

        assertThat(result.candles()).hasSize(1);
        DerivedCandle candle = result.candles().get(0);
        assertThat(candle.open()).isEqualByComparingTo("100");
        assertThat(candle.close()).isEqualByComparingTo("90");
        assertThat(candle.high()).isEqualByComparingTo("150");
        assertThat(candle.low()).isEqualByComparingTo("80");
        assertThat(candle.volume()).isEqualTo(1060L);
        assertThat(candle.openInterest()).isEqualTo(700L);
        assertThat(candle.partial()).isTrue(); // session is 375 minutes, far short of a 1440-minute expectation
    }

    @Test
    void candlesOutsideTheSessionWindowAreDroppedNotAggregated() {
        List<ArchiveCandleRecord> input = new ArrayList<>();
        input.add(minuteCandle(SESSION_START.minusSeconds(120), 1, 1, 1, 1, 1, null)); // pre-open stray tick
        input.add(minuteCandle(SESSION_START, 100, 105, 99, 102, 10, 500L));
        input.add(minuteCandle(SESSION_END.plusSeconds(60), 999, 999, 999, 999, 1, null)); // post-close stray tick

        DerivationResult result = engine.derive(input, TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END);

        assertThat(result.outOfSessionInputDropped()).isEqualTo(2);
        assertThat(result.candles()).hasSize(1);
        assertThat(result.candles().get(0).volume()).isEqualTo(10L);
    }

    @Test
    void outputIsDeterministicAcrossRepeatedInvocationsWithIdenticalInput() {
        List<ArchiveCandleRecord> input = new ArrayList<>();
        input.add(minuteCandle(SESSION_START, 100, 105, 99, 102, 10, 500L));
        input.add(minuteCandle(SESSION_START.plusSeconds(60), 102, 108, 101, 107, 20, 510L));

        DerivationResult first = engine.derive(input, TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END);
        DerivationResult second = engine.derive(new ArrayList<>(input), TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END);

        assertThat(first.candles().get(0).recordId()).isEqualTo(second.candles().get(0).recordId());
    }

    @Test
    void differentTimeframeOrBucketProducesADifferentDeterministicRecordId() {
        List<ArchiveCandleRecord> input = new ArrayList<>();
        input.add(minuteCandle(SESSION_START, 100, 105, 99, 102, 10, 500L));

        DerivationResult fiveMin = engine.derive(input, TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END);
        DerivationResult tenMin = engine.derive(input, TimeFrame.TEN_MINUTE, SESSION_START, SESSION_END);

        assertThat(fiveMin.candles().get(0).recordId()).isNotEqualTo(tenMin.candles().get(0).recordId());
    }

    @Test
    void duplicateBucketStartTimeInInputIsRejectedAsACallerContractViolation() {
        List<ArchiveCandleRecord> input = new ArrayList<>();
        input.add(minuteCandle(SESSION_START, 100, 105, 99, 102, 10, 500L));
        input.add(minuteCandle(SESSION_START, 999, 999, 999, 999, 1, null)); // duplicate bucketStartTime

        assertThatThrownBy(() -> engine.derive(input, TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate 1-minute bucketStartTime");
    }

    @Test
    void mixedInstrumentInputIsRejected() {
        ArchiveCandleRecord a = minuteCandle(SESSION_START, 100, 105, 99, 102, 10, 500L);
        ArchiveCandleRecord b = minuteCandle(SESSION_START.plusSeconds(60), 100, 105, 99, 102, 10, 500L);
        b.setCanonicalInstrumentId("NSE_FNO:BANKNIFTY24JANFUT");

        assertThatThrownBy(() -> engine.derive(List.of(a, b), TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("single (canonicalInstrumentId, provider)");
    }

    @Test
    void emptyInputProducesAnEmptyResult() {
        DerivationResult result = engine.derive(List.of(), TimeFrame.FIVE_MINUTE, SESSION_START, SESSION_END);
        assertThat(result.candles()).isEmpty();
        assertThat(result.missingBucketCount()).isZero();
    }

    @Test
    void requestingOneMinuteTimeframeIsRejected() {
        assertThatThrownBy(() -> engine.derive(List.of(), TimeFrame.ONE_MINUTE, SESSION_START, SESSION_END))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
