package com.marketdata.referencedata.corporateaction;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface CorporateActionRepository {

    /**
     * Idempotently imports one observation: identical content for the same
     * {@code (canonicalInstrumentId, actionType, exDate)} is a no-op; differing content
     * appends a new revision and marks the previously-current revision REVISED (never
     * overwritten in place, preserving audit history).
     */
    CorporateAction upsertRevision(CorporateActionImportRequest request);

    /** Marks the latest revision for {@code (canonicalInstrumentId, actionType, exDate)} as CANCELLED. */
    void cancel(UUID canonicalInstrumentId, CorporateActionType actionType, LocalDate exDate);

    /**
     * All ACTIVE corporate actions for {@code canonicalInstrumentId} known (published) as of
     * {@code asOfKnowledgeTimestamp} -- never includes a row whose
     * {@code sourcePublicationTimestamp} is after {@code asOfKnowledgeTimestamp}.
     */
    List<CorporateAction> findActiveAsOf(UUID canonicalInstrumentId, Instant asOfKnowledgeTimestamp);

    List<CorporateAction> findHistory(UUID canonicalInstrumentId, CorporateActionType actionType, LocalDate exDate);
}
