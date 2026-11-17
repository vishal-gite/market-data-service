package com.marketdata.persistence.mapper;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.persistence.entity.CandleEntity;
import com.marketdata.persistence.entity.TickEntity;

public interface PersistenceEntityMapper {
    TickEntity toTickEntity(NormalizedTick tick);
    CandleEntity toCandleEntity(CandleBar candleBar);
    QuoteSnapshot toQuoteSnapshot(EnrichedNormalizedEvent event);
}