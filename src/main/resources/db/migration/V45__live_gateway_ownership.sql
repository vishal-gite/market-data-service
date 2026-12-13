CREATE TABLE live_gateway_ownership (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    owner_id UUID NOT NULL UNIQUE,
    claimed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
