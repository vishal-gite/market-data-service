package com.marketdata.subscription.scheduler;

import com.marketdata.subscription.service.SubscriptionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "marketdata.live", name = "role", havingValue = "GATEWAY", matchIfMissing = true)
public class SubscriptionMaintenanceScheduler {

    private static final Logger log = LoggerFactory.getLogger(SubscriptionMaintenanceScheduler.class);

    private final SubscriptionService subscriptionService;

    public SubscriptionMaintenanceScheduler(SubscriptionService subscriptionService) {
        this.subscriptionService = subscriptionService;
    }

    /**
     * Pre-Market Warmup: Runs at 09:14:00 AM IST on Trading Days
     */
    @Scheduled(cron = "0 14 9 * * MON-FRI", zone = "Asia/Kolkata")
    public void runPreMarketWarmup() {
        log.info("Running pre-market subscription alignment check...");
        subscriptionService.executeReconciliation();
    }

    /**
     * Intraday Periodic Alignment: Runs every 3 minutes during market hours (09:15 to 15:30 IST)
     */
    @Scheduled(cron = "0 */3 9-15 * * MON-FRI", zone = "Asia/Kolkata")
    public void runIntradayReconciliation() {
        log.debug("Executing regular intraday ATM strike reconciliation scan...");
        subscriptionService.executeReconciliation();
    }

    /**
     * Post-Market Cleanup: Runs at 15:35:00 PM IST
     */
    @Scheduled(cron = "0 35 15 * * MON-FRI", zone = "Asia/Kolkata")
    public void runPostMarketCleanup() {
        log.info("Market closed. Evicting expired contracts and pruning state...");
        subscriptionService.executeReconciliation();
    }
}