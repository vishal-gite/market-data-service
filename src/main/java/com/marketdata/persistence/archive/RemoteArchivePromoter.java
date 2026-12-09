package com.marketdata.persistence.archive;

import com.marketdata.persistence.entity.ArchiveManifestEntity;

/**
 * Batch 7: promotes a locally-staged (or interrupted mid-upload) cold-storage archive manifest
 * to a durably verified remote copy. This is the step that was designed into the
 * {@code archive_manifests} schema and {@link com.marketdata.persistence.entity.ArchiveStatus}
 * enum (which already declared {@code IN_PROGRESS}/{@code UPLOADED}/{@code VERIFIED} states) but
 * was never implemented -- before Batch 7, a manifest could only ever reach
 * {@code LOCAL_STAGED}, so {@code findVerifiedManifest} could never return a row and the
 * archival-gated retention drop in {@code HypertableLifecycleScheduler} could never run. See
 * {@code docs/11-knowledge-base/KNOWN_ISSUES.md} (KI-57).
 *
 * <p>Implementations must never delete or mutate the local staged file: it remains the
 * fallback source of truth if remote promotion fails, and is only ever cleaned up by
 * independent, explicitly-authorized retention policy (not by this interface).</p>
 */
public interface RemoteArchivePromoter {

    /**
     * Attempts to upload the given locally-staged manifest's archive file to durable remote
     * object storage and verify it byte-for-byte via checksum before marking it
     * {@link com.marketdata.persistence.entity.ArchiveStatus#VERIFIED}.
     *
     * @return the updated manifest (status {@code VERIFIED} on success, {@code FAILED} with a
     *         populated {@code errorMessage} otherwise). Never throws for ordinary upload or
     *         verification failures -- those are reported via the returned manifest's status
     *         so a scheduled caller can continue promoting the remaining pending manifests.
     */
    ArchiveManifestEntity promote(ArchiveManifestEntity stagedManifest);
}
