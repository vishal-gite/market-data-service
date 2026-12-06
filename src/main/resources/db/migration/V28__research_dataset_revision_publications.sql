-- Phase 5.4: reliable Kafka publication outbox for research-dataset-revision events.
--
-- Mirrors dataset_manifest_publications (Phase 4.3) exactly, per
-- docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md section 7.1/7.3: not a novel
-- mechanism, a parallel structurally-identical table. Logical publication identity is
-- (research_dataset_revision_id, event_type) so REVISION_PUBLISHED and REVISION_SUPERSEDED
-- for the same revision are tracked as independent, separately-retryable rows.
--
-- Purely additive: no existing table is modified.
CREATE TABLE research_dataset_revision_publications (
    research_dataset_revision_id   UUID NOT NULL REFERENCES research_dataset_revisions (id),
    event_type                     VARCHAR(32) NOT NULL,
    status                         VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    attempt_count                  INTEGER NOT NULL DEFAULT 1,
    last_error                     TEXT,
    created_at                     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT research_dataset_revision_publications_pk
        PRIMARY KEY (research_dataset_revision_id, event_type),
    CONSTRAINT research_dataset_revision_publications_event_type_check
        CHECK (event_type IN ('REVISION_PUBLISHED', 'REVISION_SUPERSEDED')),
    CONSTRAINT research_dataset_revision_publications_status_check
        CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED'))
);

CREATE INDEX research_dataset_revision_publications_retry_idx
    ON research_dataset_revision_publications (status, updated_at);
