package com.marketdata.auth.service;

import java.io.IOException;
import java.net.URI;
import java.util.Map;

/**
 * Minimal JSON-over-HTTPS POST transport for the Angel One SmartAPI REST auth endpoints,
 * abstracted so {@link AngelOneAuthServiceImpl} can be unit-tested without network access.
 */
@FunctionalInterface
public interface AngelOneHttpTransport {

    record Response(int statusCode, String body) {
    }

    Response post(URI uri, Map<String, String> headers, String jsonBody) throws IOException, InterruptedException;
}
