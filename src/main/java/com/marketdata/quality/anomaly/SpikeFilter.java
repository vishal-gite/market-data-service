package com.marketdata.quality.anomaly;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.TickSanityState;
import com.marketdata.quality.model.ValidationSeverity;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Optional;

@Component
public class SpikeFilter implements AnomalyDetector {

    private final BigDecimal maxAllowedSingleTickJumpPercent;

    public SpikeFilter(@Value("${marketdata.quality.max-single-tick-jump-percent:15.0}") double maxJumpPercent) {
        this.maxAllowedSingleTickJumpPercent = BigDecimal.valueOf(maxJumpPercent);
    }

    @Override
    public Optional<QualityViolationRecord> detectSpike(NormalizedTick currentTick, TickSanityState previousState) {
        if (previousState == null || previousState.lastPrice() == null || previousState.lastPrice().compareTo(BigDecimal.ZERO) <= 0) {
            return Optional.empty();
        }

        BigDecimal prevPrice = previousState.lastPrice();
        BigDecimal currentPrice = currentTick.lastPrice();

        BigDecimal delta = currentPrice.subtract(prevPrice).abs();
        BigDecimal jumpPercent = delta.divide(prevPrice, 4, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(100));

        if (jumpPercent.compareTo(maxAllowedSingleTickJumpPercent) > 0) {
            return Optional.of(new QualityViolationRecord(
                    QualityViolationType.ABNORMAL_PRICE_SPIKE,
                    ValidationSeverity.CRITICAL,
                    "SPIKE_FILTER",
                    "Price changed abnormally beyond single-tick circuit jump threshold",
                    jumpPercent.toPlainString() + "%",
                    maxAllowedSingleTickJumpPercent.toPlainString() + "%"
            ));
        }

        return Optional.empty();
    }
}