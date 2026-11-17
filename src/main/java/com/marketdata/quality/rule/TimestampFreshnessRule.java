package com.marketdata.quality.rule;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.TickSanityState;
import com.marketdata.quality.model.ValidationSeverity;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

@Component
public class TimestampFreshnessRule implements QualityRule {

    private final Clock clock;
    private final Duration maxAllowedFutureDrift;
    private final Duration maxAllowedStaleness;

    public TimestampFreshnessRule(
            Clock clock,
            @Value("${marketdata.quality.max-future-drift-ms:1500}") long maxFutureDriftMs,
            @Value("${marketdata.quality.max-staleness-ms:10000}") long maxStalenessMs
    ) {
        this.clock = clock;
        this.maxAllowedFutureDrift = Duration.ofMillis(maxFutureDriftMs);
        this.maxAllowedStaleness = Duration.ofMillis(maxStalenessMs);
    }

    @Override
    public String getName() {
        return "TIMESTAMP_FRESHNESS_RULE";
    }

    @Override
    public int getOrder() {
        return 4;
    }

    @Override
    public Optional<QualityViolationRecord> evaluate(NormalizedTick tick, TickSanityState previousState) {
        Instant exchangeTime = tick.exchangeTimestamp();
        if (exchangeTime == null) {
            return Optional.empty();
        }

        Instant systemNow = clock.instant();

        // 1. Future Drift Check
        if (exchangeTime.isAfter(systemNow.plus(maxAllowedFutureDrift))) {
            return Optional.of(new QualityViolationRecord(
                    QualityViolationType.FUTURE_EXCHANGE_TIMESTAMP,
                    ValidationSeverity.WARNING,
                    getName(),
                    "Exchange timestamp is positioned in the future beyond acceptable NTP drift threshold",
                    exchangeTime.toString(),
                    systemNow.toString()
            ));
        }

        // 2. Severe Staleness Check
        if (exchangeTime.isBefore(systemNow.minus(maxAllowedStaleness))) {
            return Optional.of(new QualityViolationRecord(
                    QualityViolationType.STALE_EXCHANGE_TIMESTAMP,
                    ValidationSeverity.WARNING,
                    getName(),
                    "Tick arrived with stale exchange timestamp older than 10 seconds",
                    exchangeTime.toString(),
                    systemNow.toString()
            ));
        }

        return Optional.empty();
    }
}