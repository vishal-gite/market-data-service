package com.marketdata.instrument.validator;

import com.marketdata.instrument.parser.InstrumentParser.ParsedMasterResult;

public interface InstrumentValidator {
    void validateMasterOrThrow(ParsedMasterResult masterResult);
}