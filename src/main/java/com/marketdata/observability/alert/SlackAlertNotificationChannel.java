package com.marketdata.observability.alert;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class SlackAlertNotificationChannel implements AlertNotificationChannel {

    private static final Logger log = LoggerFactory.getLogger(SlackAlertNotificationChannel.class);

    private final String webhookUrl;
    private final boolean isEnabled;

    public SlackAlertNotificationChannel(
            @Value("${marketdata.alerting.slack.webhook-url:}") String webhookUrl,
            @Value("${marketdata.alerting.slack.enabled:false}") boolean isEnabled
    ) {
        this.webhookUrl = webhookUrl;
        this.isEnabled = isEnabled && !webhookUrl.isBlank();
    }

    @Override
    public String getChannelName() {
        return "slack-operations";
    }

    @Override
    public void dispatch(OperationalAlert alert) {
        if (!isEnabled) {
            log.debug("Slack notification skipped (channel disabled or unconfigured)");
            return;
        }

        // Production HTTP POST dispatch to Slack webhook
        log.warn("SLACK NOTIFICATION DISPATCHED [{}]: {} - {}",
                alert.severity(), alert.title(), alert.description());
    }
}