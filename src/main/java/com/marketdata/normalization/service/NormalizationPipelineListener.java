package com.marketdata.normalization.service;

import com.marketdata.ingestion.model.RawQuotePacket;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

@Component
public class NormalizationPipelineListener {

    private final MarketDataNormalizationService normalizationService;

    public NormalizationPipelineListener(MarketDataNormalizationService normalizationService) {
        this.normalizationService = normalizationService;
    }

    @EventListener
    public void onRawQuotePacketDecoded(RawQuotePacket rawPacket) {
        normalizationService.normalizeAndRoute(rawPacket);
    }
}