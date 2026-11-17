package com.marketdata.ingestion.adapter;

import com.marketdata.ingestion.model.RawQuotePacket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;

@Component
public class KiteMarketDataAdapter implements MarketDataAdapter {

    private static final Logger log = LoggerFactory.getLogger(KiteMarketDataAdapter.class);

    private final ApplicationEventPublisher eventPublisher;

    public KiteMarketDataAdapter(ApplicationEventPublisher eventPublisher) {
        this.eventPublisher = eventPublisher;
    }

    @Override
    public void routeRawPacket(RawQuotePacket rawPacket) {
        // Dispatches the parsed packet directly to downstream Normalization Listeners
        eventPublisher.publishEvent(rawPacket);
    }
}