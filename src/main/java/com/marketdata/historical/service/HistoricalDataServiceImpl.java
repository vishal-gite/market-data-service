package com.marketdata.historical.service;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.backfill.BackfillTaskCoordinator;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.model.BackfillAuditRecord;
import com.marketdata.historical.model.BackfillChunkFailure;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.repository.InstrumentRepository;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.controller.exception.HistoricalFeatureUnavailableException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class HistoricalDataServiceImpl implements HistoricalDataService {

    private static final Logger log = LoggerFactory.getLogger(HistoricalDataServiceImpl.class);

    private final BackfillTaskCoordinator coordinator;
    private final HistoricalMarketDataProvider historicalClient;
    private final HistoricalBackfillRepository repository;
    private final InstrumentRepository instrumentRepository;
    private final ApplicationProperties properties;

    public HistoricalDataServiceImpl(
            BackfillTaskCoordinator coordinator,
            HistoricalMarketDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            InstrumentRepository instrumentRepository,
            ApplicationProperties properties
    ) {
        this.coordinator = coordinator;
        this.historicalClient = historicalClient;
        this.repository = repository;
        this.instrumentRepository = instrumentRepository;
        this.properties = properties;
    }

    @Override
    public UUID submitBackfillJob(
            long instrumentToken,
            String symbol,
            Instant from,
            Instant to,
            TimeFrame timeFrame,
            boolean isDerivative
    ) {
        if (!properties.historical().enabled() || !historicalClient.isEntitlementActive()) {
            throw new HistoricalFeatureUnavailableException("Historical backfill is disabled or the selected provider is not ready");
        }
        var knownInstrument = instrumentRepository.findKnownByToken(instrumentToken)
                .orElseThrow(() -> new InvalidHistoricalRequestException("Instrument token is not present in retained instrument-master snapshots"));
        if (!knownInstrument.tradingSymbol().equalsIgnoreCase(symbol)) {
            throw new InvalidHistoricalRequestException("Trading symbol does not match the retained instrument-master token");
        }
        boolean derivative = knownInstrument.instrumentType() == InstrumentType.CE
                || knownInstrument.instrumentType() == InstrumentType.PE
                || knownInstrument.instrumentType() == InstrumentType.FUT;
        HistoricalInterval interval = HistoricalInterval.resolve(timeFrame, properties.historical().defaultInterval());
        return coordinator.submitJob(instrumentToken, symbol, from, to, interval, derivative);
    }

    @Override
    public Optional<BackfillJobProgress> getJobStatus(UUID jobId) {
        return repository.findJobById(jobId);
    }

    @Override
    public boolean resumeBackfillJob(UUID jobId) {
        if (repository.findJobById(jobId).isEmpty()) {
            throw new HistoricalJobNotFoundException("Historical backfill job not found: " + jobId);
        }
        if (!properties.historical().enabled() || !historicalClient.isEntitlementActive()) {
            throw new HistoricalFeatureUnavailableException("Historical backfill is disabled or the selected provider is not ready");
        }
        return coordinator.resumeJob(jobId);
    }

    @Override
    public boolean cancelBackfillJob(UUID jobId) {
        if (repository.findJobById(jobId).isEmpty()) {
            throw new HistoricalJobNotFoundException("Historical backfill job not found: " + jobId);
        }
        return coordinator.cancelJob(jobId);
    }

    @Override
    public BackfillAuditRecord getReconciliation(UUID jobId) {
        BackfillJobProgress job = repository.findJobById(jobId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Historical backfill job not found: " + jobId));
        List<BackfillChunkFailure> rejected = repository.findFailedChunks(jobId);
        int pendingChunks = Math.max(job.totalChunks() - job.completedChunks() - rejected.size(), 0);
        return new BackfillAuditRecord(
                job.jobId(),
                job.instrumentToken(),
                job.totalChunks(),
                job.completedChunks(),
                rejected.size(),
                pendingChunks,
                job.totalCandlesPersisted(),
                job.state(),
                rejected
        );
    }

    @Override
    public List<CandleBar> fetchMissingGapSynchronously(
            long instrumentToken,
            Instant from,
            Instant to,
            boolean isDerivative
    ) {
        log.info("SYNCHRONOUS GAP RECOVERY: Fetching missing interval for token: {} [{} to {}]", instrumentToken, from, to);
        List<HistoricalCandleRecord> rawCandles = historicalClient.fetchCandles(
                instrumentToken,
                from,
                to,
                HistoricalInterval.MINUTE,
                false,
                isDerivative
        );

        if (rawCandles.isEmpty()) {
            return List.of();
        }

        // Write directly to TimescaleDB
        repository.batchUpsertHistoricalCandles(rawCandles);

        List<CandleBar> bars = new ArrayList<>(rawCandles.size());
        for (HistoricalCandleRecord r : rawCandles) {
            bars.add(new CandleBar(
                    r.instrumentToken(),
                    r.bucketStartTime(),
                    r.bucketEndTime(),
                    TimeFrame.ONE_MINUTE,
                    r.open(),
                    r.high(),
                    r.low(),
                    r.close(),
                    r.volume(),
                    r.openInterest(),
                    1,
                    true,
                    false,
                    Instant.now()
            ));
        }

        return bars;
    }
}