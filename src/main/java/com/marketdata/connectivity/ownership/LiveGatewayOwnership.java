package com.marketdata.connectivity.ownership;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.subscription.selection.RestrictedLiveUniverse;
import org.springframework.beans.factory.annotation.Autowired;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;

/** Process admission for the one live gateway sharing this database. */
@Component
@DependsOnDatabaseInitialization
public class LiveGatewayOwnership {

    public enum Role { GATEWAY, HISTORICAL }

    private static final Logger log = LoggerFactory.getLogger(LiveGatewayOwnership.class);
    private final JdbcTemplate jdbc;
    private final Role role;
    private final boolean otherLiveIngressEnabled;
    private final boolean restrictedLive;
    private final UUID ownerId = UUID.randomUUID();
    private volatile boolean acceptingLiveWork;

    LiveGatewayOwnership(JdbcTemplate jdbc, Role role, ApplicationProperties properties, boolean sidecarEnabled) {
        this(jdbc, role, properties, sidecarEnabled, null);
    }

    @Autowired
    public LiveGatewayOwnership(JdbcTemplate jdbc, @Value("${marketdata.live.role:GATEWAY}") Role role,
                                ApplicationProperties properties,
                                @Value("${marketdata.rust-sidecar.enabled:false}") boolean sidecarEnabled,
                                RestrictedLiveUniverse restrictedUniverse) {
        this.jdbc = jdbc;
        this.role = role;
        restrictedLive = restrictedUniverse != null && restrictedUniverse.enabled();
        var provider = properties.provider();
        otherLiveIngressEnabled = sidecarEnabled
                || provider.dhan() != null && provider.dhan().liveFeedEnabled()
                || provider.angelOne() != null && provider.angelOne().liveFeedEnabled();
    }

    @PostConstruct
    void initialize() {
        if (restrictedLive && otherLiveIngressEnabled) {
            throw new IllegalStateException("Restricted live scope cannot admit independently configured feeds");
        }
        if (role == Role.HISTORICAL) {
            if (otherLiveIngressEnabled) {
                throw new IllegalStateException("Historical role requires live provider and sidecar inputs to be disabled");
            }
            return;
        }
        int admitted = jdbc.update("""
                INSERT INTO live_gateway_ownership (singleton, owner_id)
                VALUES (true, ?) ON CONFLICT (singleton) DO NOTHING
                """, ownerId);
        if (admitted != 1) {
            throw new IllegalStateException("A live gateway claim already exists. Follow the fenced replacement runbook.");
        }
        acceptingLiveWork = true;
        log.info("Live gateway claimed owner {}", ownerId);
    }

    public boolean acceptsLiveWork() {
        return acceptingLiveWork;
    }

    public void requireLiveWork() {
        if (!acceptingLiveWork) {
            throw new IllegalStateException("This process does not own the live gateway");
        }
    }

    /** Called within the same transaction as recovered live writes. */
    public void lockCurrentOwner() {
        requireLiveWork();
        var active = jdbc.query("SELECT owner_id FROM live_gateway_ownership WHERE singleton FOR SHARE",
                rows -> rows.next() ? rows.getObject(1, UUID.class) : null);
        if (!ownerId.equals(active)) {
            throw new IllegalStateException("Live tick recovery lost its gateway claim");
        }
    }

    @EventListener(ContextClosedEvent.class)
    void stopAdmitting() {
        acceptingLiveWork = false;
        // A shutdown notification does not prove that every asynchronous publisher
        // has stopped. Only the fenced operator procedure can clear this claim.
    }
}
