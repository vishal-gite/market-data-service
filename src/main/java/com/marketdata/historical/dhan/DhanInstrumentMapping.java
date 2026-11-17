package com.marketdata.historical.dhan;

import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.UUID;

public record DhanInstrumentMapping(
        long instrumentToken,
        UUID versionId,
        String securityId,
        String exchangeSegment,
        String instrument,
        String identityExchange,
        String identitySegment,
        String identityUnderlying,
        String identitySymbol,
        InstrumentType identityInstrumentType,
        LocalDate identityExpiry,
        BigDecimal identityStrike,
        OptionType identityOptionRight,
        int identityLotSize,
        BigDecimal identityTickSize
) {}
