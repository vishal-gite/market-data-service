package com.marketdata.observability.logging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;

@Component
public class StructuredAuditLogger {

    private static final Logger auditLog = LoggerFactory.getLogger("AUDIT_LOGGER");

    public void logSecurityEvent(String eventType, String user, String action, String outcome, Map<String, Object> metadata) {
        auditLog.info("SECURITY_AUDIT: timestamp={}, eventType={}, user={}, action={}, outcome={}, metadata={}",
                Instant.now(), eventType, user, action, outcome, metadata);
    }

    public void logOperationalEvent(String component, String event, String details) {
        auditLog.info("OPERATIONAL_AUDIT: timestamp={}, component={}, event={}, details={}",
                Instant.now(), component, event, details);
    }
}