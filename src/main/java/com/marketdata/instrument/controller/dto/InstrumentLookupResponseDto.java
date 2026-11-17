package com.marketdata.instrument.controller.dto;

import com.marketdata.instrument.model.InstrumentType;

import java.math.BigDecimal;

public record InstrumentLookupResponseDto(
        long instrumentToken,
        long exchangeToken,
        String tradingSymbol,
        String name,
        BigDecimal tickSize,
        int lotSize,
        InstrumentType instrumentType,
        String exchange,
        String segment
) {}