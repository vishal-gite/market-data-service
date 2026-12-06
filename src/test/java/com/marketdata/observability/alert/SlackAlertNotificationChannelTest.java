package com.marketdata.observability.alert;

import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Phase 3 Task 5.3 (R16): {@code SlackAlertNotificationChannel} previously logged a
 * "dispatched" line with zero HTTP call, so operators could believe Slack alerting was
 * live when it was a no-op. These tests verify a real HTTP POST is attempted against the
 * configured webhook and that the channel never throws back into
 * {@code MarketDataAlertDispatcher} on a webhook failure.
 */
class SlackAlertNotificationChannelTest {

    private static final OperationalAlert ALERT = OperationalAlert.create(
            "ALERT_CODE", AlertSeverity.CRITICAL, "title", "description", "subsystem", Map.of()
    );

    @Test
    @SuppressWarnings("unchecked")
    void postsToTheConfiguredWebhookWhenEnabled() {
        RestClient restClient = mock(RestClient.class, org.mockito.Mockito.RETURNS_DEEP_STUBS);
        when(restClient.post().uri("https://hooks.slack.com/services/test")
                .contentType(any())
                .body(any())
                .retrieve()
                .toBodilessEntity())
                .thenReturn(ResponseEntity.ok().build());

        SlackAlertNotificationChannel channel = new SlackAlertNotificationChannel(
                restClient, "https://hooks.slack.com/services/test", true);

        channel.dispatch(ALERT);

        verify(restClient, org.mockito.Mockito.atLeastOnce()).post();
    }

    @Test
    void doesNotCallSlackWhenDisabled() {
        RestClient restClient = mock(RestClient.class);

        SlackAlertNotificationChannel channel = new SlackAlertNotificationChannel(
                restClient, "https://hooks.slack.com/services/test", false);

        channel.dispatch(ALERT);

        verify(restClient, never()).post();
    }

    @Test
    void doesNotCallSlackWhenWebhookUrlIsBlankEvenIfEnabledFlagIsTrue() {
        RestClient restClient = mock(RestClient.class);

        SlackAlertNotificationChannel channel = new SlackAlertNotificationChannel(restClient, "", true);

        channel.dispatch(ALERT);

        verify(restClient, never()).post();
    }

    @Test
    @SuppressWarnings("unchecked")
    void swallowsWebhookFailuresWithoutPropagatingBackToTheDispatcher() {
        RestClient restClient = mock(RestClient.class, org.mockito.Mockito.RETURNS_DEEP_STUBS);
        when(restClient.post().uri("https://hooks.slack.com/services/test")
                .contentType(any())
                .body(any())
                .retrieve()
                .toBodilessEntity())
                .thenThrow(new ResourceAccessException("connection refused"));

        SlackAlertNotificationChannel channel = new SlackAlertNotificationChannel(
                restClient, "https://hooks.slack.com/services/test", true);

        assertDoesNotThrow(() -> channel.dispatch(ALERT));
    }
}
