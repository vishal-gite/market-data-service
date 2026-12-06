package com.marketdata.instrument.snapshot;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.ProviderName;

/**
 * Default recorder used wherever a caller does not need real snapshot archival -- in
 * particular, the pre-existing (Phase 3) constructor overloads of the provider sync
 * services delegate to this no-op recorder so that none of their behavior changes, and
 * no existing test needs to be modified to accommodate the new Phase 4 capability.
 */
public final class NoOpInstrumentMasterSnapshotRecorder implements InstrumentMasterSnapshotRecorder {

    public static final NoOpInstrumentMasterSnapshotRecorder INSTANCE = new NoOpInstrumentMasterSnapshotRecorder();

    private static final SnapshotRecordingSession NO_OP_SESSION = new SnapshotRecordingSession() {
        @Override
        public void record(String providerInstrumentId, CanonicalInstrumentAttributes attributes) {
            // intentionally no-op
        }

        @Override
        public void complete(int totalParsed) {
            // intentionally no-op
        }

        @Override
        public void fail(String reason) {
            // intentionally no-op
        }
    };

    private NoOpInstrumentMasterSnapshotRecorder() {
    }

    @Override
    public SnapshotRecordingSession beginSnapshot(ProviderName provider) {
        return NO_OP_SESSION;
    }
}
