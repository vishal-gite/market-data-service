package com.marketdata.subscription.selection;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

@Component
public class InstrumentDataQualityEvaluator {

    public Evaluation evaluate(LiquidityObservation observation, Instant now, Duration maxAge) {
        if (observation == null) return new Evaluation(false, false, "NO_OBSERVATION");
        if (observation.observedAt() == null) return new Evaluation(false, false, "OBSERVATION_TIME_MISSING");
        Duration age = Duration.between(observation.observedAt(), now);
        if (age.isNegative()) return new Evaluation(false, true, "OBSERVATION_IN_FUTURE");
        if (age.compareTo(maxAge) > 0) return new Evaluation(false, true, "STALE_OBSERVATION");
        return new Evaluation(true, true, observation.fullDepth() ? "FRESH_FULL" : "FRESH_WITHOUT_DEPTH");
    }

    public record Evaluation(boolean fresh, boolean observed, String reason) {}
}
