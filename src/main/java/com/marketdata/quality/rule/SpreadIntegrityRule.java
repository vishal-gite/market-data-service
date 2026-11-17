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
public class SpreadIntegrityRule implements QualityRule {

    @Override
    public String getName() {
        return "SPREAD_INTEGRITY_RULE";
    }

    @Override
    public int getOrder() {
        return 2;
    }

    @Override
    public Optional<QualityViolationRecord> evaluate(NormalizedTick tick, TickSanityState previousState) {
        // Average Price vs LTP extreme divergence check (if averagePrice is published by exchange)
        if (tick.averagePrice() != null && tick.averagePrice().compareTo(BigDecimal.ZERO) > 0) {
            BigDecimal diff = tick.lastPrice().subtract(tick.averagePrice()).abs();
            BigDecimal maxAllowedDivergence = tick.averagePrice().multiply(new BigDecimal("0.50")); // 50% max deviation from ATP

            if (diff.compareTo(maxAllowedDivergence) > 0) {
                return Optional.of(new QualityViolationRecord(
                        QualityViolationType.CROSSED_MARKET_DEPTH,
                        ValidationSeverity.WARNING,
                        getName(),
                        "LTP has drifted more than 50% away from Day Average Traded Price",
                        tick.lastPrice().toPlainString(),
                        tick.averagePrice().toPlainString()
                ));
            }
        }
        return Optional.empty();
    }
}