package com.marketdata.rustsidecar.mapping;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingChangedEvent;
import com.marketdata.instrument.canonical.MappingDelta;
import com.marketdata.instrument.canonical.MappingSnapshot;
import com.marketdata.instrument.canonical.MappingSnapshotEntry;
import com.marketdata.rustsidecar.lifecycle.RustSidecarHealthyEvent;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import com.marketdata.rustsidecar.protocol.SidecarMessage;

/**
 * Bridges {@link MappingChangedEvent} (published by
 * {@code CanonicalInstrumentMappingServiceImpl} whenever a mapping registration
 * produces a real change) to the Rust sidecar's mapping-sync control messages.
 *
 * <p>Kept in {@code com.marketdata.rustsidecar} (not {@code instrument.canonical})
 * so that package never needs to know the sidecar exists — the event is the only
 * coupling point, avoiding a dependency cycle (see {@link MappingChangedEvent}'s
 * javadoc).
 *
 * <p>Consistent with the project-wide "Rust failure must not stop S1" philosophy
 * (mandate Section 7.3/4.4): the sidecar is optional (disabled by default, see
 * {@code RustSidecarEnabledCondition}), and this listener never throws out of
 * {@link #onMappingChanged} — a disconnected, disabled, or misbehaving sidecar
 * only means its mapping table falls behind, never that Java-side mapping
 * registration/resolution is affected.
 */
@Component
public class RustMappingSyncService {

    private static final Logger log = LoggerFactory.getLogger(RustMappingSyncService.class);

    private final Optional<RustSidecarLifecycleManager> lifecycleManager;
    private final CanonicalInstrumentMappingService mappingService;

    /**
     * The sync version this listener last successfully pushed to the sidecar (0 =
     * nothing pushed yet, i.e. the sidecar still needs its initial full snapshot).
     * Reset to the fresh snapshot's version whenever a full {@code MappingSnapshot}
     * is pushed (initial load, or fallback after a rejected delta).
     */
    private final AtomicLong lastPushedVersion = new AtomicLong(0);

    public RustMappingSyncService(
            Optional<RustSidecarLifecycleManager> lifecycleManager,
            CanonicalInstrumentMappingService mappingService
    ) {
        this.lifecycleManager = lifecycleManager;
        this.mappingService = mappingService;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void onMappingChanged(MappingChangedEvent event) {
        RustSidecarLifecycleManager manager = lifecycleManager.orElse(null);
        if (manager == null) {
            return; // sidecar disabled entirely -- nothing to sync.
        }
        if (manager.currentState() != RustSidecarLifecycleManager.State.HEALTHY) {
            log.debug("rust-mapping-sync: sidecar not healthy (state={}), skipping push for sync version {} -- "
                    + "will catch up on the next successful push once healthy", manager.currentState(), event.syncVersion());
            return;
        }
        try {
            pushCatchUp(manager);
        } catch (Exception e) {
            // Never let a sync failure propagate out of an event listener -- mapping
            // registration itself already succeeded and persisted; only the Rust
            // sidecar's copy is stale until the next successful push.
            log.warn("rust-mapping-sync: failed to push mapping update to sidecar (will retry on next change): {}", e.toString());
        }
    }

    /**
     * C3 mandate: a sidecar process that just (re)started has nothing but a prior,
     * possibly-stale in-memory mapping table — or none at all. Force a full
     * snapshot push (ignoring whatever {@link #lastPushedVersion} happened to be
     * before the restart, since that number describes the OLD process instance's
     * state, not the new one's) and only mark the sidecar ready for production raw
     * frames once that snapshot is confirmed pushed and acknowledged.
     */
    @EventListener
    public void onSidecarHealthy(RustSidecarHealthyEvent event) {
        RustSidecarLifecycleManager manager = event.lifecycleManager();
        lastPushedVersion.set(0);
        try {
            pushFullSnapshot(manager);
            manager.markMappingSynced();
            log.info("rust-mapping-sync: full mapping snapshot pushed and acknowledged after sidecar became healthy "
                    + "(version={}); sidecar now ready for production frames", lastPushedVersion.get());
        } catch (Exception e) {
            // Deliberately do NOT call markMappingSynced() here: the sidecar remains
            // reported HEALTHY at the transport level but NOT ready for production
            // frames (RustSidecarLifecycleManager#isReadyForProductionFrames()) until
            // a resync attempt actually succeeds. A later MappingChangedEvent or
            // another RustSidecarHealthyEvent (e.g. next heartbeat-triggered restart)
            // gives this another chance; nothing here silently claims success.
            log.error("rust-mapping-sync: CRITICAL - full mapping snapshot sync failed after sidecar became healthy; "
                    + "sidecar will NOT be marked ready for production frames until a sync succeeds: {}", e.toString());
        }
    }

    /**
     * Pushes whatever the sidecar needs to catch up to the service's current sync
     * version: an incremental delta if the sidecar already has a prior pushed
     * version, or a full snapshot if this is the very first push. Falls back to a
     * full snapshot automatically if a delta is rejected for a version mismatch.
     */
    private void pushCatchUp(RustSidecarLifecycleManager manager) throws Exception {
        long basePushed = lastPushedVersion.get();
        if (basePushed == 0) {
            pushFullSnapshot(manager);
            return;
        }
        Optional<MappingDelta> delta = mappingService.buildDeltaSince(basePushed);
        if (delta.isEmpty()) {
            return; // nothing new since the last successful push.
        }
        List<ControlMessage.MappingEntry> entries = toControlEntries(delta.get().entries());
        if (entries.isEmpty()) {
            // Every entry in the delta failed to translate (e.g. non-numeric provider
            // token) -- fall back to a full snapshot so the sidecar is not left
            // permanently stuck at a stale version with no way to progress.
            pushFullSnapshot(manager);
            return;
        }
        SidecarMessage response = manager.pushMappingDelta(delta.get().baseVersion(), delta.get().newVersion(), entries);
        if (response instanceof SidecarMessage.MappingDeltaAck ack) {
            lastPushedVersion.set(ack.newVersion());
        } else if (response instanceof SidecarMessage.MappingDeltaRejected rejected) {
            log.info("rust-mapping-sync: delta rejected (sidecar at {}, we assumed {}), falling back to full snapshot",
                    rejected.currentVersion(), basePushed);
            lastPushedVersion.set(0); // force a full snapshot path below.
            pushFullSnapshot(manager);
        }
    }

    private void pushFullSnapshot(RustSidecarLifecycleManager manager) throws Exception {
        MappingSnapshot snapshot = mappingService.buildFullSnapshot();
        List<ControlMessage.MappingEntry> entries = toControlEntries(snapshot.entries());
        SidecarMessage.MappingSnapshotAck ack = manager.pushMappingSnapshot(snapshot.version(), entries);
        lastPushedVersion.set(ack.snapshotVersion());
    }

    private List<ControlMessage.MappingEntry> toControlEntries(List<MappingSnapshotEntry> entries) {
        return entries.stream()
                .map(this::toControlEntry)
                .filter(java.util.Objects::nonNull)
                .toList();
    }

    private ControlMessage.MappingEntry toControlEntry(MappingSnapshotEntry entry) {
        long token;
        try {
            token = Long.parseLong(entry.providerInstrumentId());
        } catch (NumberFormatException e) {
            // The Rust wire protocol's provider_instrument_token is numeric (i64);
            // a non-numeric provider-native id cannot currently be synced to the
            // Rust hot path. This is a known limitation, documented in
            // docs/S1_PHASE_1_MAPPING.md, not a silent correctness bug: the mapping
            // remains fully resolvable on the Java side via
            // CanonicalInstrumentMappingService, only the Rust-side fast path is
            // unavailable for this specific entry.
            log.warn("rust-mapping-sync: cannot sync non-numeric provider instrument id '{}' for provider {} -- skipping entry",
                    entry.providerInstrumentId(), entry.provider());
            return null;
        }
        ControlMessage.MappingEntryStatus status = entry.status() == com.marketdata.instrument.canonical.MappingEntryStatus.ACTIVE
                ? ControlMessage.MappingEntryStatus.ACTIVE
                : ControlMessage.MappingEntryStatus.REVOKED;
        String provider = entry.provider().name().toLowerCase(java.util.Locale.ROOT);
        return new ControlMessage.MappingEntry(provider, token, entry.canonicalInstrumentId(), status);
    }
}
