package com.marketdata.subscription.manager;

import com.marketdata.subscription.service.SubscriptionService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import com.marketdata.subscription.repository.SubscriptionRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class SubscriptionLifecycleManager {

    private static final Logger log = LoggerFactory.getLogger(SubscriptionLifecycleManager.class);

    private final SubscriptionService subscriptionService;
    private final SubscriptionRepository subscriptionRepository;
    private final Counter successfulCycles;
    private final Counter failedCycles;
    private final Timer cycleDuration;
    private final AtomicInteger activeSubscriptionCount = new AtomicInteger();

    public SubscriptionLifecycleManager(
            SubscriptionService subscriptionService,
            SubscriptionRepository subscriptionRepository,
            MeterRegistry meterRegistry
    ) {
        this.subscriptionService = subscriptionService;
        this.subscriptionRepository = subscriptionRepository;
        this.successfulCycles = meterRegistry.counter("marketdata.subscription.reconciliation.success");
        this.failedCycles = meterRegistry.counter("marketdata.subscription.reconciliation.failure");
        this.cycleDuration = meterRegistry.timer("marketdata.subscription.reconciliation.duration");
        Gauge.builder("marketdata.subscriptions.active", activeSubscriptionCount, AtomicInteger::get)
                .description("Active and dispatched subscription records in the latest reconciliation snapshot")
                .register(meterRegistry);
    }

    /**
     * Scheduled background reconciliation check running every 30 seconds
     * to verify alignment between dynamic strategy targets and active subscriptions.
     */
    @Scheduled(fixedRateString = "${marketdata.subscription.reconciliation-interval-ms:30000}")
    public void runScheduledReconciliation() {
        long startedAt = System.nanoTime();
        try {
            subscriptionService.executeReconciliation();
            successfulCycles.increment();
            try {
                activeSubscriptionCount.set(subscriptionRepository.findAllActive().size());
            } catch (Exception e) {
                log.warn("Could not refresh active subscription count after reconciliation", e);
            }
        } catch (Exception e) {
            failedCycles.increment();
            log.error("Scheduled subscription reconciliation cycle failed unexpectedly", e);
        } finally {
            cycleDuration.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS);
        }
    }
}