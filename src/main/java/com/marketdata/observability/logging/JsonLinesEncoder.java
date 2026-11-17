package com.marketdata.observability.logging;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.encoder.EncoderBase;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

public final class JsonLinesEncoder extends EncoderBase<ILoggingEvent> {

    private static final Pattern TRACE_ID = Pattern.compile("[0-9]{10}");
    private static final Pattern SECRET = Pattern.compile(
            "(?i)(authorization\\s*[:=]\\s*(?:bearer\\s+)?|(?:password|api[_-]?key|secret|access[_-]?token)\\s*[:=]\\s*)[^\\s,;]+"
    );
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final String service;
    private final String environment;

    public JsonLinesEncoder() {
        this.service = System.getenv().getOrDefault("LOG_SERVICE", "S1");
        this.environment = System.getenv().getOrDefault("APP_ENVIRONMENT", "local");
    }

    @Override
    public byte[] encode(ILoggingEvent event) {
        Map<String, String> mdc = event.getMDCPropertyMap();
        String candidate = mdc.get(MdcLoggingContext.KEY_TRACE_ID);
        String traceId = candidate != null && TRACE_ID.matcher(candidate).matches()
                ? candidate : "0000000000";
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("traceId", traceId);
        record.put("timestamp", Instant.ofEpochMilli(event.getTimeStamp()).toString());
        record.put("level", event.getLevel().toString());
        record.put("service", service);
        record.put("environment", environment);
        record.put("message", sanitize(event.getFormattedMessage()));
        record.put("logger", event.getLoggerName());
        new TreeMap<>(mdc).forEach((key, value) -> {
            if (!key.equals(MdcLoggingContext.KEY_TRACE_ID) && !isTraceContextField(key)
                    && !key.toLowerCase().matches(
                    ".*(password|secret|api.?key|access.?token|authorization).*")) {
                record.put(key, sanitize(value));
            }
        });
        if (event.getThrowableProxy() != null) {
            record.put("exceptionType", event.getThrowableProxy().getClassName());
        }
        try {
            return (objectMapper.writeValueAsString(record) + "\n").getBytes(StandardCharsets.UTF_8);
        } catch (JsonProcessingException e) {
            return ("{\"traceId\":\"0000000000\",\"level\":\"ERROR\","
                    + "\"service\":\"" + service + "\",\"message\":\"log serialization failed\"}\n")
                    .getBytes(StandardCharsets.UTF_8);
        }
    }

    @Override
    public byte[] headerBytes() {
        return null;
    }

    @Override
    public byte[] footerBytes() {
        return null;
    }

    private String sanitize(String value) {
        return value == null ? null : SECRET.matcher(value).replaceAll("$1[REDACTED]");
    }

    private boolean isTraceContextField(String key) {
        return key.equalsIgnoreCase(MdcLoggingContext.KEY_TRACESTATE)
                || key.equalsIgnoreCase("baggage");
    }
}
