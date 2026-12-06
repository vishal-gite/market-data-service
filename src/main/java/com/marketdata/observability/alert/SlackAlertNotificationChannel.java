package com.marketdata.observability.alert;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.Map;

@Component
public class SlackAlertNotificationChannel implements AlertNotificationChannel {

    private static final Logger log = LoggerFactory.getLogger(SlackAlertNotificationChannel.class);

    private final RestClient restClient;
    private final String webhookUrl;
    private final boolean isEnabled;

    @Autowired
    public SlackAlertNotificationChannel(
            RestClient.Builder restClientBuilder,
            @Value("${marketdata.alerting.slack.webhook-url:}") String webhookUrl,
            @Value("${marketdata.alerting.slack.enabled:false}") boolean isEnabled
    ) {
        this(restClientBuilder.build(), webhookUrl, isEnabled);
    }

    /** Package-private constructor so tests can inject a mock {@link RestClient} without a Spring context. */
    SlackAlertNotificationChannel(RestClient restClient, String webhookUrl, boolean isEnabled) {
        this.restClient = restClient;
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

        String text = String.format("[%s] %s - %s", alert.severity(), alert.title(), alert.description());
        try {
            restClient.post()
                    .uri(webhookUrl)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("text", text))
                    .retrieve()
                    .toBodilessEntity();
            log.info("SLACK NOTIFICATION DISPATCHED [{}]: {} - {}",
                    alert.severity(), alert.title(), alert.description());
        } catch (ResourceAccessException networkError) {
            log.error("Failed to reach Slack webhook (network error): {}", alert.alertCode(), networkError);
        } catch (RestClientException httpError) {
            log.error("Slack webhook rejected notification: {}", alert.alertCode(), httpError);
        }
    }
}