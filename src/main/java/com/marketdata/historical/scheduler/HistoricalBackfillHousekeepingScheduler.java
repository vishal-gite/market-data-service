package com.marketdata.historical.scheduler;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.backfill.BackfillTaskCoordinator;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.scheduling.annotation.Scheduled;

@Component
public class HistoricalBackfillHousekeepingScheduler {

    private static final Logger log = LoggerFactory.getLogger(HistoricalBackfillHousekeepingScheduler.class);

    private final HistoricalBackfillRepository repository;
    private final BackfillTaskCoordinator coordinator;
    private final ApplicationProperties properties;
    private final HistoricalMarketDataProvider historicalClient;

    public HistoricalBackfillHousekeepingScheduler(
            HistoricalBackfillRepository repository,
            BackfillTaskCoordinator coordinator,
            HistoricalMarketDataProvider historicalClient,
            ApplicationProperties properties
    ) {
        this.repository = repository;
        this.coordinator = coordinator;
        this.historicalClient = historicalClient;
        this.properties = properties;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void resumeInterruptedJobs() {
        resumeAvailableJobs();
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.recovery-check-interval:60000}")
    public void resumeAvailableJobs() {
        if (!properties.historical().enabled() || !historicalClient.isEntitlementActive()) {
            return;
        }
        var jobs = repository.findResumableJobs();
        int resumed = 0;
        for (var job : jobs) {
            if (coordinator.resumeJob(job.jobId())) {
                resumed++;
            }
        }
        if (resumed > 0) {
            log.info("Resumed {} interrupted historical backfill jobs after application startup", resumed);
        }
    }
}
