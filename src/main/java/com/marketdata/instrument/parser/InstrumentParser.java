package com.marketdata.instrument.parser;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;

import java.io.InputStream;
import java.util.List;
import java.util.UUID;

public interface InstrumentParser {
    ParsedMasterResult parse(InputStream inputStream, UUID versionId);

    record ParsedMasterResult(
            List<Instrument> instruments,
            List<DerivativeContract> derivatives,
            int totalProcessedCount
    ) {}
}