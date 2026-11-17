package com.marketdata.observability.alert;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class MarketDataAlertDispatcher {

    private static final Logger log = LoggerFactory.getLogger(MarketDataAlertDispatcher.class);

    private final AlertThrottleManager throttleManager;
    private final List<AlertNotificationChannel> channels;

    public MarketDataAlertDispatcher(
            AlertThrottleManager throttleManager,
            List<AlertNotificationChannel> channels
    ) {
        this.throttleManager = throttleManager;
        this.channels = channels;
    }

    public void dispatchAlert(OperationalAlert alert) {
        if (!throttleManager.shouldDispatch(alert.alertCode())) {
            log.debug("Alert throttled: [{}] {}", alert.alertCode(), alert.title());
            return;
        }

        // Standard Console Log
        if (alert.severity() == AlertSeverity.FATAL || alert.severity() == AlertSeverity.CRITICAL) {
            log.error("CRITICAL OPERATIONAL ALERT! [{}] - {} : {}",
                    alert.alertCode(), alert.title(), alert.description());
        } else {
            log.warn("OPERATIONAL ALERT [{}] - {} : {}",
                    alert.alertCode(), alert.title(), alert.description());
        }

        // Broadcast to external channels (Slack, PagerDuty, OpsGenie)
        for (AlertNotificationChannel channel : channels) {
            try {
                channel.dispatch(alert);
            } catch (Exception e) {
                log.error("Failed to dispatch alert to channel: {}", channel.getChannelName(), e);
            }
        }
    }
}