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
import java.util.concurrent.ConcurrentHashMap;

@Component
public class SpikeFilter implements AnomalyDetector {

    private final BigDecimal maxAllowedSingleTickJumpPercent;
    private final int sustainedMoveConfirmationTicks;

    /**
     * Tracks, per instrument token, a streak of consecutive quarantined ticks that agree with
     * each other (within the same jump threshold) but still diverge from the last ACCEPTED
     * baseline. The accepted baseline (TickSanityState held by MarketDataQualityValidatorImpl)
     * only ever advances on acceptance, so without this a genuine, sustained price move (e.g. the
     * first trade after a long quiet period on an illiquid option) would be compared against the
     * same stale pre-move baseline forever and every subsequent, legitimate tick at the new price
     * level would be quarantined indefinitely. Confirmed live: 60 consecutive quarantines for one
     * instrument, all ABNORMAL_PRICE_SPIKE against a single ~35-minute-stale baseline.
     */
    private record PendingSustainedMove(BigDecimal lastObservedPrice, int consecutiveAgreeingTicks) {}

    private final ConcurrentHashMap<Long, PendingSustainedMove> pendingMoves = new ConcurrentHashMap<>();

    public SpikeFilter(
            @Value("${marketdata.quality.max-single-tick-jump-percent:15.0}") double maxJumpPercent,
            @Value("${marketdata.quality.spike-sustained-move-confirmation-ticks:3}") int sustainedMoveConfirmationTicks
    ) {
        this.maxAllowedSingleTickJumpPercent = BigDecimal.valueOf(maxJumpPercent);
        this.sustainedMoveConfirmationTicks = sustainedMoveConfirmationTicks;
    }

    @Override
    public Optional<QualityViolationRecord> detectSpike(NormalizedTick currentTick, TickSanityState previousState) {
        long token = currentTick.instrumentToken();

        if (previousState == null || previousState.lastPrice() == null || previousState.lastPrice().compareTo(BigDecimal.ZERO) <= 0) {
            pendingMoves.remove(token);
            return Optional.empty();
        }

        BigDecimal prevAcceptedPrice = previousState.lastPrice();
        BigDecimal currentPrice = currentTick.lastPrice();
        BigDecimal jumpVsAcceptedBaseline = percentJump(currentPrice, prevAcceptedPrice);

        if (jumpVsAcceptedBaseline.compareTo(maxAllowedSingleTickJumpPercent) <= 0) {
            // Back within tolerance of the last accepted price: normal tick, no sustained-move
            // confirmation in progress.
            pendingMoves.remove(token);
            return Optional.empty();
        }

        // Exceeds the threshold vs. the accepted baseline. Determine whether this tick is
        // self-consistent with the immediately preceding quarantined tick(s) for this token
        // (a genuine, stable new price level), as opposed to erratic/unrelated bad prints.
        PendingSustainedMove pending = pendingMoves.get(token);
        boolean agreesWithPendingStreak = pending != null
                && percentJump(currentPrice, pending.lastObservedPrice()).compareTo(maxAllowedSingleTickJumpPercent) <= 0;
        int consecutiveAgreeingTicks = agreesWithPendingStreak ? pending.consecutiveAgreeingTicks() + 1 : 1;

        if (consecutiveAgreeingTicks >= sustainedMoveConfirmationTicks) {
            // Confirmed sustained move: accept this tick so the quality-state baseline advances to
            // the new, legitimate level (see MarketDataQualityValidatorImpl#updateState).
            pendingMoves.remove(token);
            return Optional.empty();
        }

        pendingMoves.put(token, new PendingSustainedMove(currentPrice, consecutiveAgreeingTicks));
        return Optional.of(new QualityViolationRecord(
                QualityViolationType.ABNORMAL_PRICE_SPIKE,
                ValidationSeverity.CRITICAL,
                "SPIKE_FILTER",
                "Price changed abnormally beyond single-tick circuit jump threshold",
                jumpVsAcceptedBaseline.toPlainString() + "%",
                maxAllowedSingleTickJumpPercent.toPlainString() + "%"
        ));
    }

    private static BigDecimal percentJump(BigDecimal current, BigDecimal reference) {
        BigDecimal delta = current.subtract(reference).abs();
        return delta.divide(reference, 4, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(100));
    }
}