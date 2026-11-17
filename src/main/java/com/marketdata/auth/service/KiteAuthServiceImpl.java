package com.marketdata.auth.service;

import com.marketdata.auth.controller.exception.AuthException;
import com.marketdata.auth.controller.exception.TokenExpiredException;
import com.marketdata.auth.event.KiteSessionAuthenticatedEvent;
import com.marketdata.auth.model.AuthSession;
import com.marketdata.auth.model.AuthStatus;
import com.marketdata.auth.provider.KiteAuthProvider;
import com.marketdata.auth.repository.AccessTokenRepository;
import com.marketdata.auth.validator.AuthCallbackValidator;
import com.marketdata.config.application.ApplicationProperties;
import com.zerodhatech.models.User;
import org.springframework.context.ApplicationEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class KiteAuthServiceImpl implements KiteAuthService {

    private static final Logger log = LoggerFactory.getLogger(KiteAuthServiceImpl.class);
    private static final String PROVIDER_NAME = "ZERODHA_KITE";

    private final KiteAuthProvider authProvider;
    private final AccessTokenRepository tokenRepository;
    private final TokenEncryptionService encryptionService;
    private final AuthCallbackValidator callbackValidator;
    private final ApplicationProperties properties;
    private final Clock clock;
    private final ApplicationEventPublisher eventPublisher;

    // High performance in-memory cache of current active session (Zero-DB latency during WebSocket reconnects)
    private final AtomicReference<AuthSession> cachedSession = new AtomicReference<>();

    public KiteAuthServiceImpl(
            KiteAuthProvider authProvider,
            AccessTokenRepository tokenRepository,
            TokenEncryptionService encryptionService,
            AuthCallbackValidator callbackValidator,
            ApplicationProperties properties,
            Clock clock,
            ApplicationEventPublisher eventPublisher
    ) {
        this.authProvider = authProvider;
        this.tokenRepository = tokenRepository;
        this.encryptionService = encryptionService;
        this.callbackValidator = callbackValidator;
        this.properties = properties;
        this.clock = clock;
        this.eventPublisher = eventPublisher;
    }

    @Override
    public String generateLoginUrl() {
        return authProvider.getLoginUrl();
    }

    @Override
    @Transactional
    public AuthSession processCallback(String requestToken, String status, String action) {
        callbackValidator.validateCallbackParameters(requestToken, status, action);
        log.info("Processing Kite Connect auth callback");

        User user = authProvider.exchangeToken(requestToken);
        if (user == null || user.accessToken == null || user.accessToken.isBlank()) {
            throw new AuthException("Kite returned an empty access token");
        }

        // Encrypt tokens before writing to storage
        String encryptedAccessToken = encryptionService.encrypt(user.accessToken);
        String encryptedPublicToken = user.publicToken != null ? encryptionService.encrypt(user.publicToken) : null;

        // Kite tokens expire around 06:00 AM IST of the next calendar day
        Instant expiryTime = calculateNextExpiry(clock.instant());

        // Deactivate older active sessions in DB
        tokenRepository.deactivateAll(PROVIDER_NAME);

        AuthSession newSession = AuthSession.createNew(
                PROVIDER_NAME,
                properties.provider().kite().apiKey(),
                encryptedAccessToken,
                encryptedPublicToken,
                user.userId,
                user.userName,
                expiryTime
        );

        tokenRepository.save(newSession);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    activateSession(newSession, user.userId, expiryTime);
                }
            });
        } else {
            activateSession(newSession, user.userId, expiryTime);
        }

        return newSession;
    }

    @Override
    public Optional<String> getValidDecryptedAccessToken() {
        AuthSession session = getOrLoadActiveSession();
        if (session == null) {
            log.warn("No active Kite session found in cache or database");
            return Optional.empty();
        }

        Instant now = clock.instant();
        if (session.isExpired(now)) {
            log.error("Current session expired at: {}, now is: {}", session.expiresAt(), now);
            tokenRepository.updateStatus(session.id(), AuthStatus.EXPIRED);
            cachedSession.set(null);
            return Optional.empty();
        }

        // Decrypt on-the-fly for client usage
        String decryptedToken = encryptionService.decrypt(session.encryptedAccessToken());
        return Optional.of(decryptedToken);
    }

    @Override
    public AuthStatus validateCurrentSession() {
        return getCurrentSessionDetails().status();
    }

    @Override
    public AuthSessionDetails getCurrentSessionDetails() {
        Optional<String> optionalToken = getValidDecryptedAccessToken();
        if (optionalToken.isEmpty()) {
            return new AuthSessionDetails(AuthStatus.NOT_CONFIGURED, null, null);
        }

        AuthSession session = getOrLoadActiveSession();
        if (session == null) {
            return new AuthSessionDetails(AuthStatus.NOT_CONFIGURED, null, null);
        }

        try {
            authProvider.getProfile(optionalToken.get());
            return new AuthSessionDetails(AuthStatus.ACTIVE, session.userId(), session.expiresAt());
        } catch (Exception e) {
            log.error("Broker returned error validating session token. Marking as INVALID", e);
            tokenRepository.updateStatus(session.id(), AuthStatus.INVALID);
            cachedSession.set(null);
            return new AuthSessionDetails(AuthStatus.INVALID, null, null);
        }
    }

    @Override
    @Transactional
    public void revokeSession() {
        AuthSession session = cachedSession.get();
        if (session != null) {
            tokenRepository.updateStatus(session.id(), AuthStatus.REVOKED);
            cachedSession.set(null);
        }
        tokenRepository.deactivateAll(PROVIDER_NAME);
        log.info("Kite auth session successfully revoked");
    }

    private AuthSession getOrLoadActiveSession() {
        AuthSession session = cachedSession.get();
        if (session != null) {
            return session;
        }

        Optional<AuthSession> dbSession = tokenRepository.findActiveSession(PROVIDER_NAME);
        if (dbSession.isPresent()) {
            cachedSession.set(dbSession.get());
            return dbSession.get();
        }
        return null;
    }

    private void activateSession(AuthSession session, String userId, Instant expiryTime) {
        cachedSession.set(session);
        log.info("New Kite session successfully initialized for user: {}, expires at: {}", userId, expiryTime);
        eventPublisher.publishEvent(new KiteSessionAuthenticatedEvent());
    }

    private Instant calculateNextExpiry(Instant fromTime) {
        // Enforce 06:00 AM IST of next day as the hard boundary for Zerodha tokens
        ZoneId istZone = ZoneId.of("Asia/Kolkata");
        ZonedDateTime nowIst = fromTime.atZone(istZone);
        ZonedDateTime nextSixAm = nowIst.toLocalDate().plusDays(1).atTime(6, 0).atZone(istZone);
        return nextSixAm.toInstant();
    }
}