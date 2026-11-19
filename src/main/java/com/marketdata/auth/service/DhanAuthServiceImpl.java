package com.marketdata.auth.service;

import com.marketdata.config.application.ApplicationProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class DhanAuthServiceImpl implements DhanAuthService {

    private static final Logger log = LoggerFactory.getLogger(DhanAuthServiceImpl.class);

    private final ApplicationProperties properties;
    private final AtomicInteger rejectionReasonCode = new AtomicInteger();

    public DhanAuthServiceImpl(ApplicationProperties properties) {
        this.properties = properties;
    }

    @Override
    public Optional<String> getAccessToken() {
        if (rejectionReasonCode.get() != 0) {
            return Optional.empty();
        }
        return wellFormed(properties.provider().dhan().accessToken());
    }

    @Override
    public Optional<String> getClientId() {
        return wellFormed(properties.provider().dhan().clientId());
    }

    @Override
    public boolean hasUsableCredentials() {
        return getAccessToken().isPresent() && getClientId().isPresent();
    }

    @Override
    public void markCredentialsRejected(int reasonCode) {
        rejectionReasonCode.set(reasonCode);
        log.error("Dhan rejected the configured static credentials (reason {}). A static Dhan access token "
                + "cannot be refreshed automatically: regenerate it in the Dhan web console and restart.", reasonCode);
    }

    @Override
    public int rejectionReasonCode() {
        return rejectionReasonCode.get();
    }

    private static Optional<String> wellFormed(String value) {
        if (value == null || value.isBlank() || value.chars().anyMatch(Character::isWhitespace)) {
            return Optional.empty();
        }
        return Optional.of(value);
    }
}
