package com.marketdata.normalization.unit;

import com.marketdata.ingestion.model.RawTickType;
import org.springframework.stereotype.Component;

@Component
public class VolumeAndOiNormalizer {

    public Integer normalizeLastTradedQuantity(int rawQty, RawTickType tickType) {
        if (tickType == RawTickType.LTP || tickType == RawTickType.INDEX_QUOTE) {
            return null; // Explicitly missing, not zero
        }
        return Math.max(0, rawQty);
    }

    public Long normalizeCumulativeVolume(long rawVolume, RawTickType tickType) {
        if (tickType == RawTickType.LTP || tickType == RawTickType.INDEX_QUOTE) {
            return null; // Explicitly missing
        }
        return Math.max(0L, rawVolume);
    }

    public Long normalizeOpenInterest(long rawOi, RawTickType tickType) {
        if (tickType != RawTickType.FULL_OI) {
            return null; // Explicitly missing unless it's a FULL_OI packet
        }
        return Math.max(0L, rawOi);
    }

    public Integer normalizeOrderBookTotalQuantity(int rawTotalQty, RawTickType tickType) {
        if (tickType == RawTickType.LTP || tickType == RawTickType.INDEX_QUOTE) {
            return null;
        }
        return Math.max(0, rawTotalQty);
    }
}