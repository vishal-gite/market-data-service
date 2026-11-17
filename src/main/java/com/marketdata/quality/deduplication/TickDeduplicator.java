package com.marketdata.quality.deduplication;

import com.marketdata.common.models.NormalizedTick;

public interface TickDeduplicator {
    boolean isDuplicate(NormalizedTick tick);
    void recordAccepted(NormalizedTick tick);
    void clear();
}