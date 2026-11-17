package com.marketdata.persistence.writer;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.mapper.PersistenceEntityMapper;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

@Component
public class PersistenceEventListener {

    private final PersistenceEntityMapper mapper;
    private final RedisQuoteCacheWriter quoteCacheWriter;
    private final MarketDataPersistenceWriter persistenceWriter;

    public PersistenceEventListener(
            PersistenceEntityMapper mapper,
            RedisQuoteCacheWriter quoteCacheWriter,
            MarketDataPersistenceWriter persistenceWriter
    ) {
        this.mapper = mapper;
        this.quoteCacheWriter = quoteCacheWriter;
        this.persistenceWriter = persistenceWriter;
    }

    @EventListener
    public void onNormalizedMarketEvent(EnrichedNormalizedEvent event) {
        // 1. Update L1 + L2 Redis Quote Snapshot Cache
        QuoteSnapshot snapshot = mapper.toQuoteSnapshot(event);
        quoteCacheWriter.updateQuoteCache(snapshot);

        // 2. Enqueue into lock-free TimescaleDB Micro-Batch Buffer
        TickEntity tickEntity = mapper.toTickEntity(event.tick());
        persistenceWriter.bufferTickForPersistence(tickEntity);
    }
}