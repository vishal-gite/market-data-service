package com.marketdata.subscription.selection;

import com.marketdata.common.models.DepthEntry;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.OrderBookDepth;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
public class InMemoryMarketObservationProvider implements MarketObservationProvider {

    private final ConcurrentMap<Long, LiquidityObservation> latest = new ConcurrentHashMap<>();

    @EventListener
    public void onTick(NormalizedTick tick) {
        if (tick == null) return;
        OrderBookDepth depth = tick.marketDepth();
        DepthEntry bid = firstUsable(depth == null ? null : depth.bids());
        DepthEntry ask = firstUsable(depth == null ? null : depth.asks());
        LiquidityObservation observation = new LiquidityObservation(
                nonNegative(tick.totalVolume()),
                nonNegative(tick.openInterest()),
                nonNegative(tick.oiDayHigh()),
                nonNegative(tick.oiDayLow()),
                tick.totalBuyQuantity() == null ? null : nonNegative(tick.totalBuyQuantity().longValue()),
                tick.totalSellQuantity() == null ? null : nonNegative(tick.totalSellQuantity().longValue()),
                bid == null ? null : positive(bid.price()),
                bid == null ? null : nonNegative((long) bid.quantity()),
                ask == null ? null : positive(ask.price()),
                ask == null ? null : nonNegative((long) ask.quantity()),
                tick.systemIngressTimestamp(),
                tick.exchangeTimestamp(),
                "KITE_WEBSOCKET",
                depth != null
        );
        latest.put(tick.instrumentToken(), observation);
    }

    @Override
    public Optional<LiquidityObservation> latest(long instrumentToken) {
        return Optional.ofNullable(latest.get(instrumentToken));
    }

    private static DepthEntry firstUsable(DepthEntry[] entries) {
        if (entries == null) return null;
        for (DepthEntry entry : entries) {
            if (entry != null && entry.quantity() > 0 && positive(entry.price()) != null) return entry;
        }
        return null;
    }

    private static Long nonNegative(Long value) {
        return value != null && value >= 0 ? value : null;
    }

    private static BigDecimal positive(BigDecimal value) {
        return value != null && value.compareTo(BigDecimal.ZERO) > 0 ? value : null;
    }
}
