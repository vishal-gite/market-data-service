CREATE TABLE verified_trading_session_evidence (
    evidence_id uuid PRIMARY KEY,
    segment text NOT NULL,
    session_date date NOT NULL,
    session_type text NOT NULL CHECK (session_type IN ('REGULAR', 'SPECIAL', 'CLOSED')),
    session_start timestamptz,
    session_end timestamptz,
    source_reference text NOT NULL,
    published_at timestamptz,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((session_type = 'CLOSED' AND session_start IS NULL AND session_end IS NULL)
        OR (session_type <> 'CLOSED' AND session_start IS NOT NULL AND session_end IS NOT NULL AND session_start < session_end)),
    CHECK (published_at IS NULL OR published_at <= recorded_at)
);
CREATE INDEX verified_trading_session_lookup
    ON verified_trading_session_evidence (segment, session_date, recorded_at DESC);
