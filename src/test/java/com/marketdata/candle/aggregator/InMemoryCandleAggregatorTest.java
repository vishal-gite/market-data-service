package com.marketdata.candle.aggregator;

import com.marketdata.candle.builder.RollingCandleBuffer;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.correction.LateTickHandler;
import com.marketdata.candle.model.CandleKey;
import com.marketdata.candle.model.MutableCandleBucket;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

class InMemoryCandleAggregatorTest {

    @Test
    void lateArrivingTickUpdatesStillOpenPreviousMinuteBucket() {
        Instant bucketStart = Instant.parse("2026-11-11T07:09:00Z");
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:10:02Z"), ZoneOffset.UTC);
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        MutableCandleBucket previousMinute = buffer.getOrCreateBucket(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE);
        previousMinute.updateWithTick(new BigDecimal("22000.00"), 100L, 15L);
        LateTickHandler lateTickHandler = mock(LateTickHandler.class);
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(),
                buffer,
                mock(CandleIntegrityValidator.class),
                lateTickHandler,
                mock(ApplicationEventPublisher.class),
                clock
        );

        aggregator.processTick(tick(bucketStart.plusSeconds(59), 110L));

        assertEquals(2, previousMinute.getTickCount());
        assertEquals(110L, previousMinute.getLastDayVolume());
        verifyNoInteractions(lateTickHandler);
    }

    private NormalizedTick tick(Instant timestamp, Long volume) {
        return NormalizedTick.withoutDepth(
                501,
                timestamp,
                new BigDecimal("22000.10"),
                null,
                volume,
                null,
                null,
                null,
                null,
                timestamp,
                TimestampSource.EXCHANGE_WIRE
        );
    }
}
