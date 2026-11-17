package com.marketdata.auth.validator;

import com.marketdata.auth.controller.exception.AuthException;
import org.springframework.stereotype.Component;

import java.util.regex.Pattern;

@Component
public class AuthCallbackValidator {

    private static final Pattern TOKEN_PATTERN = Pattern.compile("^[a-zA-Z0-9]{32}$");

    public void validateCallbackParameters(String requestToken, String status, String action) {
        if (status == null || !"success".equalsIgnoreCase(status)) {
            throw new AuthException("Broker authorization failed or was denied by user. Status: " + status);
        }
        if (requestToken == null || requestToken.isBlank()) {
            throw new AuthException("Callback does not contain a valid request_token");
        }
        if (!TOKEN_PATTERN.matcher(requestToken).matches()) {
            throw new AuthException("Malformed request_token received in auth callback");
        }
        if (action != null && !"login".equalsIgnoreCase(action)) {
            throw new AuthException("Unexpected auth action in callback: " + action);
        }
    }
}