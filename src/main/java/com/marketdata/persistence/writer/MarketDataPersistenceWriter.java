package com.marketdata.persistence.writer;

import com.marketdata.persistence.entity.TickEntity;

public interface MarketDataPersistenceWriter {
    void bufferTickForPersistence(TickEntity tickEntity);
    void flushPendingBatches();
    void drainAllRemaining();
}