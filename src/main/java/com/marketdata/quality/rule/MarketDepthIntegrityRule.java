package com.marketdata.quality.rule;

import com.marketdata.common.models.DepthEntry;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.TickSanityState;
import com.marketdata.quality.model.ValidationSeverity;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * R13 fix: genuine bid/ask crossed-or-locked order book check. {@code CROSSED_MARKET_DEPTH}
 * (see {@link SpreadIntegrityRule}) is a pre-existing, differently-named LTP-vs-ATP divergence
 * check and is left untouched; this rule adds the actually-missing validation that the best bid
 * must be strictly below the best ask whenever both sides of the book carry a quoted quantity.
 */
@Component
public class MarketDepthIntegrityRule implements QualityRule {

    @Override
    public String getName() {
        return "MARKET_DEPTH_INTEGRITY_RULE";
    }

    @Override
    public int getOrder() {
        return 6;
    }

    @Override
    public Optional<QualityViolationRecord> evaluate(NormalizedTick tick, TickSanityState previousState) {
        OrderBookDepth depth = tick.marketDepth();
        if (depth == null) {
            return Optional.empty();
        }
        DepthEntry bestBid = bestLevel(depth.bids());
        DepthEntry bestAsk = bestLevel(depth.asks());
        if (bestBid == null || bestAsk == null) {
            return Optional.empty();
        }

        BigDecimal bidPrice = bestBid.price();
        BigDecimal askPrice = bestAsk.price();
        if (bidPrice == null || askPrice == null
                || bidPrice.compareTo(BigDecimal.ZERO) <= 0 || askPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return Optional.empty();
        }

        if (bidPrice.compareTo(askPrice) >= 0) {
            return Optional.of(new QualityViolationRecord(
                    QualityViolationType.CROSSED_OR_LOCKED_ORDER_BOOK,
                    ValidationSeverity.CRITICAL,
                    getName(),
                    "Best bid is not strictly below best ask (crossed or locked order book)",
                    "bid=" + bidPrice.toPlainString() + ", ask=" + askPrice.toPlainString(),
                    "bid < ask"
            ));
        }

        return Optional.empty();
    }

    /** First entry with a quoted quantity, or {@code null} if the side is entirely empty. */
    private DepthEntry bestLevel(DepthEntry[] levels) {
        if (levels == null) {
            return null;
        }
        for (DepthEntry level : levels) {
            if (level != null && level.quantity() > 0) {
                return level;
            }
        }
        return null;
    }
}
