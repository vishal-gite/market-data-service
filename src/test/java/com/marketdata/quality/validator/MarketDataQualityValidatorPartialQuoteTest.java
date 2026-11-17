package com.marketdata.quality.validator;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.quality.anomaly.AnomalyDetector;
import com.marketdata.quality.deduplication.MemoryBoundedTickDeduplicator;
import com.marketdata.quality.metrics.QualityMetricsRecorder;
import com.marketdata.quality.model.QualityCheckResult;
import com.marketdata.quality.quarantine.QuarantineHandler;
import com.marketdata.quality.rule.MonotonicVolumeRule;
import com.marketdata.quality.rule.OpenInterestSanityRule;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MarketDataQualityValidatorPartialQuoteTest {

    @Test
    void ltpOnlyTicksWithMissingVolumeAndOiPassAndPreserveLastKnownState() {
        AnomalyDetector anomalyDetector = mock(AnomalyDetector.class);
        when(anomalyDetector.detectSpike(any(), any())).thenReturn(Optional.empty());
        MarketDataQualityValidatorImpl validator = new MarketDataQualityValidatorImpl(
                List.of(new MonotonicVolumeRule(), new OpenInterestSanityRule()),
                anomalyDetector,
                new MemoryBoundedTickDeduplicator(),
                mock(QuarantineHandler.class),
                mock(QualityMetricsRecorder.class)
        );
        Instant firstTime = Instant.parse("2026-11-11T06:00:00Z");
        Instrument instrument = new Instrument(501, UUID.randomUUID(), 55, "TEST", "TEST",
                BigDecimal.ZERO, new BigDecimal("0.05"), 25, InstrumentType.CE, "NFO-OPT", "NFO", true);

        assertTrue(validator.validate(tick(501, "22000.00", null, null, firstTime), "test", instrument).isValid());
        assertTrue(validator.validate(tick(501, "22000.10", 120L, 15L, firstTime.plusSeconds(1)), "test", instrument).isValid());
        assertTrue(validator.validate(tick(501, "22000.20", null, null, firstTime.plusSeconds(2)), "test", instrument).isValid());
        QualityCheckResult decreasedVolume = validator.validate(
                tick(501, "22000.30", 119L, 15L, firstTime.plusSeconds(3)), "test", instrument);

        assertFalse(decreasedVolume.isValid());
    }

    private NormalizedTick tick(long token, String price, Long volume, Long openInterest, Instant timestamp) {
        return NormalizedTick.withoutDepth(
                token,
                timestamp,
                new BigDecimal(price),
                null,
                volume,
                null,
                openInterest,
                null,
                null,
                timestamp,
                TimestampSource.EXCHANGE_WIRE
        );
    }
}
