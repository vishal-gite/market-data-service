package com.marketdata.persistence.batch;

import com.marketdata.persistence.writer.MarketDataPersistenceWriter;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class BatchFlushScheduler {

    private static final Logger log = LoggerFactory.getLogger(BatchFlushScheduler.class);

    private final MarketDataPersistenceWriter persistenceWriter;

    public BatchFlushScheduler(MarketDataPersistenceWriter persistenceWriter) {
        this.persistenceWriter = persistenceWriter;
    }

    @Scheduled(fixedDelayString = "${marketdata.buffer.flush-interval:1000}")
    public void scheduledFlush() {
        persistenceWriter.flushPendingBatches();
    }

    @PreDestroy
    public void flushAllOnShutdown() {
        log.info("Shutting down persistence layer: Draining all remaining buffered ticks to TimescaleDB...");
        persistenceWriter.drainAllRemaining();
    }
}