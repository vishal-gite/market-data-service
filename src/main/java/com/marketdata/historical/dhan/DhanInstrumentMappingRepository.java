package com.marketdata.historical.dhan;

import java.util.List;

public interface DhanInstrumentMappingRepository {
    List<DhanInstrumentMapping> findByInstrumentToken(long instrumentToken);
}
