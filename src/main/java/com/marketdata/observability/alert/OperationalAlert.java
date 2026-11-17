package com.marketdata.observability.alert;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public record OperationalAlert(
        UUID alertId,
        String alertCode,
        AlertSeverity severity,
        String title,
        String description,
        String affectedSubsystem,
        Instant timestamp,
        Map<String, String> contextData
) {
    public OperationalAlert {
        Objects.requireNonNull(alertCode, "alertCode cannot be null");
        Objects.requireNonNull(severity, "severity cannot be null");
        Objects.requireNonNull(title, "title cannot be null");
    }

    public static OperationalAlert create(
            String alertCode,
            AlertSeverity severity,
            String title,
            String description,
            String subsystem,
            Map<String, String> context
    ) {
        return new OperationalAlert(
                UUID.randomUUID(),
                alertCode,
                severity,
                title,
                description,
                subsystem,
                Instant.now(),
                context
        );
    }
}