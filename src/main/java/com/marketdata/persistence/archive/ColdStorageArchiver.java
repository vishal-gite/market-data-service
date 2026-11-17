package com.marketdata.persistence.archive;

import com.marketdata.persistence.entity.ArchiveManifestEntity;

import java.time.LocalDate;

public interface ColdStorageArchiver {
    ArchiveManifestEntity archiveTradingDayTicks(LocalDate tradingDate);
}