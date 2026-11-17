package com.marketdata.instrument.service;

import com.marketdata.instrument.model.MasterVersionRecord;

import java.util.Optional;
import java.util.UUID;

public interface InstrumentMasterService {
    MasterVersionRecord syncMasterDaily();
    Optional<MasterVersionRecord> getCurrentActiveVersion();
    void rollbackToVersion(UUID versionId);
    void initializeCacheOnStartup();
}