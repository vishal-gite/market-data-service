package com.marketdata.normalization.unit;

import com.marketdata.instrument.model.Instrument;
import com.marketdata.normalization.model.PriceScaleSpec;

import java.math.BigDecimal;

public interface PriceUnitConverter {
    PriceScaleSpec resolveScaleSpec(Instrument instrument);
    BigDecimal toNormalizedPrice(long rawWirePrice, PriceScaleSpec spec);
    BigDecimal quantizeToTickSize(BigDecimal price, BigDecimal tickSize, int scale);
}