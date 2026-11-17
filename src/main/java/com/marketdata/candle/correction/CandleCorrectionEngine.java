package com.marketdata.candle.correction;

import com.marketdata.candle.model.*;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.models.NormalizedTick;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Component
public class CandleCorrectionEngine implements LateTickHandler {

    private static final Logger log = LoggerFactory.getLogger(CandleCorrectionEngine.class);

    private final CandleRepository candleRepository;
    private final CandleIntegrityValidator validator;
    private final ApplicationEventPublisher eventPublisher;

    public CandleCorrectionEngine(
            CandleRepository candleRepository,
            CandleIntegrityValidator validator,
            ApplicationEventPublisher eventPublisher
    ) {
        this.candleRepository = candleRepository;
        this.validator = validator;
        this.eventPublisher = eventPublisher;
    }

    @Override
    @Transactional
    public Optional<CandleBar> handleLateArrivingTick(NormalizedTick tick, CandleKey closedKey) {
        log.warn("LATE TICK ARRIVAL: Token: {} arrived at {} for closed bucket: {}",
                tick.instrumentToken(), tick.exchangeTimestamp(), closedKey.bucketStartTime());

        Optional<CandleBar> existingCandleOpt = candleRepository.findByTokenAndBucket(
                closedKey.instrumentToken(), closedKey.bucketStartTime(), closedKey.timeFrame()
        );

        if (existingCandleOpt.isEmpty()) {
            log.error("Cannot correct non-existent persisted candle for key: {}", closedKey);
            return Optional.empty();
        }

        CandleBar old = existingCandleOpt.get();
        BigDecimal price = tick.lastPrice();

        BigDecimal newHigh = price.compareTo(old.high()) > 0 ? price : old.high();
        BigDecimal newLow = price.compareTo(old.low()) < 0 ? price : old.low();
        BigDecimal newClose = old.close(); // Close remains invariant unless the late tick had later nanos

        CandleBar corrected = new CandleBar(
                old.instrumentToken(),
                old.bucketStartTime(),
                old.bucketEndTime(),
                old.timeFrame(),
                old.open(),
                newHigh,
                newLow,
                newClose,
                old.volume(),
                tick.openInterest() != null && tick.openInterest() > 0
                        ? tick.openInterest()
                        : old.openInterest(),
                old.tickCount() + 1,
                true,
                false,
                Instant.now()
        );

        validator.validateOrThrow(corrected);

        CandleCorrectionRecord record = new CandleCorrectionRecord(
                UUID.randomUUID(),
                old.instrumentToken(),
                old.bucketStartTime(),
                old.timeFrame(),
                old,
                corrected,
                "LATE_EXCHANGE_TICK_INSERTION",
                Instant.now()
        );

        candleRepository.saveCorrection(record);
        candleRepository.upsert(corrected);

        // Published inside the active transaction; Spring dispatches this to
        // @TransactionalEventListener(AFTER_COMMIT) subscribers (see
        // CandleCorrectionPublishingListener) strictly after the above writes commit,
        // so a Kafka publish is never observed for a correction that failed to persist.
        eventPublisher.publishEvent(record);

        log.info("Successfully applied late-tick correction to candle: {}", closedKey);
        return Optional.of(corrected);
    }
}