package com.marketdata.quality.rule;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.TickSanityState;
import com.marketdata.quality.model.ValidationSeverity;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Optional;

@Component
public class PriceBoundsRule implements QualityRule {

    private static final BigDecimal UPPER_HARD_CEILING = new BigDecimal("10000000"); // 1 Crore per share ceiling

    @Override
    public String getName() {
        return "PRICE_BOUNDS_RULE";
    }

    @Override
    public int getOrder() {
        return 1; // Highest priority
    }

    @Override
    public Optional<QualityViolationRecord> evaluate(NormalizedTick tick, TickSanityState previousState) {
        BigDecimal price = tick.lastPrice();

        if (price == null || price.compareTo(BigDecimal.ZERO) <= 0) {
            return Optional.of(new QualityViolationRecord(
                    QualityViolationType.ZERO_OR_NEGATIVE_PRICE,
                    ValidationSeverity.CRITICAL,
                    getName(),
                    "Last traded price must be strictly positive",
                    String.valueOf(price),
                    "> 0.0"
            ));
        }

        if (price.compareTo(UPPER_HARD_CEILING) > 0) {
            return Optional.of(new QualityViolationRecord(
                    QualityViolationType.PRICE_OUT_OF_CIRCUIT_BOUNDS,
                    ValidationSeverity.CRITICAL,
                    getName(),
                    "Last traded price exceeded absurd upper ceiling",
                    price.toPlainString(),
                    UPPER_HARD_CEILING.toPlainString()
            ));
        }

        return Optional.empty();
    }
}