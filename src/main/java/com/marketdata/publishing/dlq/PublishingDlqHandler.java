package com.marketdata.publishing.dlq;

import com.marketdata.publishing.model.MarketEventEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class PublishingDlqHandler {

    private static final Logger log = LoggerFactory.getLogger(PublishingDlqHandler.class);

    private final FallbackDiskSpooler diskSpooler;

    public PublishingDlqHandler(FallbackDiskSpooler diskSpooler) {
        this.diskSpooler = diskSpooler;
    }

    public <T> void routeToFallback(MarketEventEnvelope<T> envelope, Throwable failureReason) {
        log.warn("Diverting dropped market event to fallback spool. Token: {}, EventType: {}, Cause: {}",
                envelope.metadata().instrumentToken(),
                envelope.metadata().eventType(),
                failureReason.getMessage());

        diskSpooler.spoolToFile(envelope);
    }
}