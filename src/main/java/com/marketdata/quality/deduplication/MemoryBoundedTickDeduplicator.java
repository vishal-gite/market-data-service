package com.marketdata.quality.deduplication;

import com.marketdata.common.models.NormalizedTick;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;

@Component
public class MemoryBoundedTickDeduplicator implements TickDeduplicator {

    // Token -> Hash of (lastPrice, totalVolume, openInterest, exchangeTimestamp)
    private final ConcurrentHashMap<Long, Long> tokenSignatureCache = new ConcurrentHashMap<>(4096);
    private final int maxTrackedInstruments;

    @Autowired
    public MemoryBoundedTickDeduplicator(
            @Value("${marketdata.quality.max-tracked-instruments:262144}") int maxTrackedInstruments) {
        if (maxTrackedInstruments <= 0) {
            throw new IllegalArgumentException("marketdata.quality.max-tracked-instruments must be positive");
        }
        this.maxTrackedInstruments = maxTrackedInstruments;
    }

    public MemoryBoundedTickDeduplicator() {
        this(262144);
    }

    @Override
    public boolean isDuplicate(NormalizedTick tick) {
        long signature = computeFastSignature(tick);
        Long previousSignature = tokenSignatureCache.get(tick.instrumentToken());

        return previousSignature != null && previousSignature == signature;
    }

    @Override
    public void recordAccepted(NormalizedTick tick) {
        long token = tick.instrumentToken();
        long signature = computeFastSignature(tick);
        if (tokenSignatureCache.replace(token, signature) != null) {
            return;
        }
        synchronized (tokenSignatureCache) {
            if (!tokenSignatureCache.containsKey(token) && tokenSignatureCache.size() >= maxTrackedInstruments) {
                throw new IllegalStateException("Deduplication state capacity reached");
            }
            tokenSignatureCache.put(token, signature);
        }
    }

    @Override
    public void clear() {
        synchronized (tokenSignatureCache) {
            tokenSignatureCache.clear();
        }
    }

    private long computeFastSignature(NormalizedTick tick) {
        long result = 1;
        result = 31 * result + tick.instrumentToken();
        result = 31 * result + (tick.lastPrice() != null ? tick.lastPrice().hashCode() : 0);
        result = appendNullableLong(result, tick.totalVolume());
        result = appendNullableLong(result, tick.openInterest());
        result = 31 * result + (tick.exchangeTimestamp() != null ? tick.exchangeTimestamp().toEpochMilli() : 0);
        return result;
    }

    private long appendNullableLong(long result, Long value) {
        result = 31 * result + (value == null ? 0 : 1);
        return 31 * result + (value == null ? 0 : Long.hashCode(value));
    }
}