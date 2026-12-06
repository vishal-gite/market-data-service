package com.marketdata.instrument.scheduler;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.angelone.AngelOneTestProperties;
import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.instrument.angelone.AngelOneInstrumentMappingSyncService;
import com.marketdata.instrument.dhan.DhanInstrumentMappingSyncService;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Capability B/C regression: Dhan and Angel One instrument mapping sync must be re-invoked on a
 * recurring (not merely startup-once) cadence, mirroring Kite's existing daily cron re-sync
 * ({@link InstrumentMasterScheduler}), so contracts first observed after process startup are not
 * permanently missed from the canonical mapping archive.
 */
class ProviderInstrumentMappingSyncSchedulerTest {

    @Test
    void dailyDhanSyncInvokesSyncWhenLiveFeedEnabled() throws InterruptedException {
        DhanInstrumentMappingSyncService dhanService = mock(DhanInstrumentMappingSyncService.class);
        AngelOneInstrumentMappingSyncService angelService = mock(AngelOneInstrumentMappingSyncService.class);
        CountDownLatch latch = new CountDownLatch(1);
        when(dhanService.sync()).thenAnswer(invocation -> {
            latch.countDown();
            return null;
        });
        ProviderInstrumentMappingSyncScheduler scheduler = new ProviderInstrumentMappingSyncScheduler(
                DhanTestProperties.liveEnabled(), dhanService, angelService);

        scheduler.scheduleDailyDhanMappingSync();

        assertTrue(latch.await(5, TimeUnit.SECONDS), "expected dhanService.sync() to be invoked");
        verifyNoInteractions(angelService);
    }

    @Test
    void dailyDhanSyncSkippedWhenLiveFeedDisabled() {
        DhanInstrumentMappingSyncService dhanService = mock(DhanInstrumentMappingSyncService.class);
        AngelOneInstrumentMappingSyncService angelService = mock(AngelOneInstrumentMappingSyncService.class);
        ApplicationProperties disabled = HistoricalTestProperties.create();
        ProviderInstrumentMappingSyncScheduler scheduler = new ProviderInstrumentMappingSyncScheduler(
                disabled, dhanService, angelService);

        scheduler.scheduleDailyDhanMappingSync();

        verifyNoInteractions(dhanService, angelService);
    }

    @Test
    void dailyAngelOneSyncInvokesSyncWhenLiveFeedEnabled() throws InterruptedException {
        DhanInstrumentMappingSyncService dhanService = mock(DhanInstrumentMappingSyncService.class);
        AngelOneInstrumentMappingSyncService angelService = mock(AngelOneInstrumentMappingSyncService.class);
        CountDownLatch latch = new CountDownLatch(1);
        when(angelService.sync()).thenAnswer(invocation -> {
            latch.countDown();
            return null;
        });
        ProviderInstrumentMappingSyncScheduler scheduler = new ProviderInstrumentMappingSyncScheduler(
                AngelOneTestProperties.liveEnabled(), dhanService, angelService);

        scheduler.scheduleDailyAngelOneMappingSync();

        assertTrue(latch.await(5, TimeUnit.SECONDS), "expected angelService.sync() to be invoked");
        verifyNoInteractions(dhanService);
    }

    @Test
    void dailyAngelOneSyncSkippedWhenLiveFeedDisabled() {
        DhanInstrumentMappingSyncService dhanService = mock(DhanInstrumentMappingSyncService.class);
        AngelOneInstrumentMappingSyncService angelService = mock(AngelOneInstrumentMappingSyncService.class);
        ApplicationProperties disabled = HistoricalTestProperties.create();
        ProviderInstrumentMappingSyncScheduler scheduler = new ProviderInstrumentMappingSyncScheduler(
                disabled, dhanService, angelService);

        scheduler.scheduleDailyAngelOneMappingSync();

        verifyNoInteractions(dhanService, angelService);
    }
}
