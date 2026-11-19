package com.marketdata.rustsidecar.lifecycle;

import org.springframework.context.ApplicationEvent;

/**
 * Published every time {@link RustSidecarLifecycleManager} transitions the sidecar
 * process to {@link RustSidecarLifecycleManager.State#HEALTHY} (initial start AND
 * every subsequent restart).
 *
 * <p>C3 mandate: the Rust process keeps its instrument-mapping table and any
 * durably-spooled raw-frame recovery state in memory only. A transport-level
 * handshake succeeding says nothing about whether that in-memory state reflects
 * the current database — this event is the single signal both
 * {@code RustMappingSyncService} (force a full mapping snapshot push) and
 * {@code RustFrameForwardingBridge} (replay durably spooled raw frames, A1) key
 * off of to recover a restarted sidecar's state, rather than each inventing its
 * own restart-detection mechanism.</p>
 */
public class RustSidecarHealthyEvent extends ApplicationEvent {

    public RustSidecarHealthyEvent(RustSidecarLifecycleManager source) {
        super(source);
    }

    public RustSidecarLifecycleManager lifecycleManager() {
        return (RustSidecarLifecycleManager) getSource();
    }
}
