package com.marketdata.observability.logging;

import ch.qos.logback.classic.pattern.MessageConverter;
import ch.qos.logback.classic.spi.ILoggingEvent;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class SensitiveDataMaskingConverter extends MessageConverter {

    // Matches Kite tokens, secrets, or bearer tokens
    private static final Pattern SENSITIVE_TOKEN_PATTERN =
            Pattern.compile("(?i)(access_token|api_secret|password|key|token)[\"'\\s:=]+([a-zA-Z0-9]{16,64})");

    @Override
    public String convert(ILoggingEvent event) {
        String message = event.getFormattedMessage();
        if (message == null || message.isEmpty()) {
            return message;
        }

        Matcher matcher = SENSITIVE_TOKEN_PATTERN.matcher(message);
        if (matcher.find()) {
            StringBuffer sb = new StringBuffer();
            do {
                String fullMatch = matcher.group();
                String rawValue = matcher.group(2);
                String masked = rawValue.substring(0, 4) + "********" + rawValue.substring(rawValue.length() - 2);
                matcher.appendReplacement(sb, matcher.group(1) + "=\"" + masked + "\"");
            } while (matcher.find());
            matcher.appendTail(sb);
            return sb.toString();
        }

        return message;
    }
}