package com.marketdata.auth.controller.exception;

import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;

public final class KiteTokenExchangeException extends AuthException {

    private final String category;
    private final String errorType;
    private final Integer upstreamStatus;
    private final String diagnosticMessage;

    private KiteTokenExchangeException(
            String category,
            String errorType,
            Integer upstreamStatus,
            String diagnosticMessage,
            Throwable cause
    ) {
        super("Kite token exchange failed [" + category + "]: " + diagnosticMessage, cause);
        this.category = category;
        this.errorType = errorType;
        this.upstreamStatus = upstreamStatus;
        this.diagnosticMessage = diagnosticMessage;
    }

    public static KiteTokenExchangeException from(KiteException exception, String... sensitiveValues) {
        String remoteMessage = exception.message;
        String safeMessage = redact(remoteMessage, sensitiveValues);
        if (safeMessage == null || safeMessage.isBlank()) {
            safeMessage = "Kite returned no error message.";
        }

        String errorType = exception.getClass().getSimpleName();
        return new KiteTokenExchangeException(
                classify(errorType, safeMessage),
                errorType,
                exception.code > 0 ? exception.code : null,
                safeMessage,
                exception
        );
    }

    public static KiteTokenExchangeException apiUnavailable(Throwable cause) {
        return new KiteTokenExchangeException(
                "KITE_API_UNAVAILABLE",
                cause.getClass().getSimpleName(),
                null,
                "Kite Connect could not be reached. Start a fresh login and retry.",
                cause
        );
    }

    public static KiteTokenExchangeException invalidResponse(Throwable cause) {
        return new KiteTokenExchangeException(
                "INVALID_KITE_RESPONSE",
                cause.getClass().getSimpleName(),
                null,
                "Kite Connect returned an unreadable response. Start a fresh login and retry.",
                cause
        );
    }

    public String category() {
        return category;
    }

    public String errorType() {
        return errorType;
    }

    public Integer upstreamStatus() {
        return upstreamStatus;
    }

    public String diagnosticMessage() {
        return diagnosticMessage;
    }

    private static String classify(String errorType, String message) {
        String normalized = message.toLowerCase(java.util.Locale.ROOT);
        if (normalized.contains("checksum")) {
            return "CHECKSUM_FAILURE";
        }
        boolean mentionsApiCredential = normalized.contains("api key")
                || normalized.contains("api_key")
                || normalized.contains("api secret")
                || normalized.contains("api_secret")
                || normalized.contains("credential");
        boolean mentionsRequestToken = normalized.contains("request token")
                || normalized.contains("request_token");
        if (mentionsApiCredential && mentionsRequestToken) {
            return "CREDENTIALS_OR_REQUEST_TOKEN_INVALID";
        }
        if (mentionsApiCredential) {
            return "INVALID_CREDENTIALS";
        }
        if (mentionsRequestToken
                || normalized.contains("expired")
                || normalized.contains("reused")
                || normalized.contains("already used")) {
            return "REQUEST_TOKEN_INVALID_OR_EXPIRED";
        }
        if ("TokenException".equals(errorType)) {
            return "TOKEN_REJECTED";
        }
        return "KITE_TOKEN_EXCHANGE_FAILED";
    }

    private static String redact(String message, String... sensitiveValues) {
        if (message == null) {
            return null;
        }

        String safeMessage = message;
        for (String sensitiveValue : sensitiveValues) {
            if (sensitiveValue != null && !sensitiveValue.isBlank()) {
                safeMessage = safeMessage.replace(sensitiveValue, "[REDACTED]");
            }
        }
        safeMessage = safeMessage.replaceAll(
                "(?i)(request_token|access_token|api_key|api_secret|checksum)(\\s*[=:]\\s*)[^\\s,;]+",
                "$1$2[REDACTED]"
        );
        if (safeMessage.length() > 300) {
            safeMessage = safeMessage.substring(0, 300) + "...";
        }
        return safeMessage;
    }
}
