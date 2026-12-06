# Contract Identity and Reference Data Audit — Service 1

**Scope**: Read-only audit of contract/instrument identity concepts and reference data in
`vishalsgite/market-data-service`. Builds on, and does not re-litigate,
`docs\HISTORICAL_ARCHITECTURE_DECISIONS.md`'s confirmed decision that the V11 canonical
model is Service 1's live identity model, already wired into the Kafka partition key on
both the Java producer and the Rust consumer side. This document adds a **new**,
narrower finding not previously documented: a point-in-time-correctness gap in the
historical-archive publishing path specifically (not in the live-tick hot path, which is
unaffected). No source files were modified to produce this document.

Evidence labels used: `VERIFIED_IN_SOURCE`, `DOCUMENTED_NOT_LIVE_VERIFIED`, `TEST_VERIFIED`,
`BLOCKED`, `INFERRED`, `RECOMMENDED`.

---

## 1. Four distinct identity concepts

### 1.1 Underlying identity (e.g., "NIFTY 50" as a concept)

`VERIFIED_IN_SOURCE`. Represented as a plain string (`underlying VARCHAR`/`TEXT`) in every
layer that needs it: `derivative_contracts.underlying` (`V3__instrument_master.sql`),
`canonical_instruments.underlying` (`V11__canonical_instrument_mapping.sql`),
`dhan_historical_instrument_mappings.identity_underlying` (`V10`). There is **no dedicated
`underlyings` reference table** — "NIFTY 50" the concept is never itself a row with its own
surrogate key; it is a repeated string value across every contract that shares it. Benchmark
underlyings (NIFTY 50, NIFTY BANK, INDIA VIX, NIFTY FIN SERVICE) additionally have dedicated
Kite-token constants in `ExchangeConstants` (`TOKEN_NIFTY_50`, `TOKEN_NIFTY_BANK`,
`TOKEN_FIN_NIFTY`, `TOKEN_INDIA_VIX`) used for direct identification of the spot/index
*instrument itself* (which is also a tradable, tick-generating instrument in its own right,
not merely a grouping key for its derivatives). **Underlying identity is therefore a
normalized string attribute of every contract row, not a first-class entity with its own
identity lifecycle** (e.g., there is no "underlying was renamed" event type — a real NSE
event, as happened historically, e.g. index reconstitutions/renames, is not modeled).

### 1.2 Canonical contract identity (`com.marketdata.instrument.canonical`, V11 model)

`VERIFIED_IN_SOURCE`. `canonical_instruments.canonical_instrument_id UUID PRIMARY KEY` is a
**deterministic, content-addressed UUID**, not a random/sequential surrogate key:
`CanonicalInstrumentIdGenerator.generate(...)` computes
`UUID.nameUUIDFromBytes(identityKey.getBytes(UTF_8))`
(`src/main/java/com/marketdata/instrument/canonical/CanonicalInstrumentIdGenerator.java`,
line 21) where `identityKey` is the pipe-joined string
`exchange|segment|instrumentClass|underlying|expiryDate|strikePrice|optionType|tradingSymbol`.
This means **the same logical contract always produces the same canonical UUID regardless of
which provider or which registration call produced it** — two different brokers' mappings
for the same actual NIFTY 24000 CE Nov-expiry contract converge on one identical
`canonical_instrument_id`, by construction, with no coordination/lookup required. This is the
system's **confirmed, correct, provider-agnostic contract-identity primitive** — the design
goal stated in `docs\HISTORICAL_ARCHITECTURE_DECISIONS.md` is met in this table.

The canonical row carries the full defining contract shape — `instrument_class`
(`INDEX`/`EQUITY`/`FUTURE`/`OPTION`), `underlying`, `expiry_date`, `strike_price`,
`option_type` (`CE`/`PE`), `exchange`, `segment`, `lot_size`, `tick_size`, `trading_symbol`,
`status` (`ACTIVE`/`INACTIVE`/`DELISTED`), `contract_valid_from`/`contract_valid_to` — enforced
internally consistent by `ck_canonical_contract_shape` (options must carry
expiry+strike+option_type; futures must carry expiry only; index/equity must carry none of
the three).

### 1.3 Provider instrument ID (Kite `instrument_token`, Dhan `securityId`, Angel One's own ID)

`VERIFIED_IN_SOURCE`, and explicitly modeled as a **distinct, provider-namespaced
concept from canonical identity** (this is the entire point of the V11 migration, per its own
header comment: "Kite's token IS the de facto canonical identity [pre-V11]... does not
generalize to Dhan/Angel One"). `provider_instrument_mappings` carries `provider`
(`KITE`/`DHAN`/`ANGEL_ONE`, `ck_provider_mapping_provider`) + `provider_instrument_id
VARCHAR(64)` as the provider-native identifier, with `UNIQUE (provider, provider_instrument_id,
mapping_version)` and a partial unique index `uq_provider_mapping_active ON
provider_instrument_mappings (provider, provider_instrument_id) WHERE effective_to IS NULL`
guaranteeing **at most one currently-active mapping per (provider, provider-native-id) pair**
at the database level — i.e. the invariant "an expired or invalid mapping must not silently
resolve to a different instrument" is enforced structurally, not just in application code
(migration's own comment, `V11` lines ~70-75).

Separately, the pre-V11 Kite-specific schema (`exchange_instruments.instrument_token
BIGINT`, `derivative_contracts.instrument_token BIGINT`, both from `V1`/`V3`) still treats
Kite's `instrument_token` as the de facto primary key for the instrument-master snapshot
layer — this is the layer V11's own comment explicitly calls out as "not generalizing" to
other providers, confirming that **the instrument-master/derivative-contracts tables remain
Kite-token-centric**, while the canonical-identity layer (V11) is the provider-agnostic
abstraction built on top. `dhan_historical_instrument_mappings`
(`V10__dhan_historical_instrument_mappings.sql`) is Dhan's own bridge table, carrying
`security_id VARCHAR(32)`, `exchange_segment`, `dhan_instrument` plus a full parallel
`identity_*` column set (its own pre-cursor to the later, more general V11 design), joined
back to `exchange_instruments` via a composite FK on `(instrument_token, version_id)`.

### 1.4 Observation identity (a single tick/candle's identity)

`VERIFIED_IN_SOURCE`, and this is where the real-world identity resolution **actually
happens at write time, not query time**:

- **`market_ticks`** (`V1`): primary key `(time, instrument_token, tick_id)` — a tick row's
  *native* identity is the **Kite/provider `instrument_token`**, not the canonical id. `V12`
  (`V12__tick_canonical_identity_and_retention.sql`) adds a **nullable**,
  **non-foreign-keyed** `canonical_instrument_id UUID` column, deliberately: "a tick must
  never be dropped or rejected because the Phase 1 mapping resolver had a (transient) cache
  miss... NO FK: `market_ticks` is a high-volume hypertable on the tick-ingestion hot path; an
  FK lookup/constraint-check on every batch insert would add write-path latency" (migration's
  own comment). So **a persisted tick row carries BOTH identities**: the provider token
  (always, as its structural key) and the canonical id (best-effort, may be `NULL`).
- **`market_candles_1m`** (`V1`/`V2`): primary key `(bucket, instrument_token, timeframe)` —
  **candles carry NO canonical-identity column at all** (confirmed: no
  `canonical_instrument_id` was added to `market_candles_1m` in any migration through V12).
  Candles are keyed and queryable **only** by raw provider `instrument_token`.
- **`NormalizedTick`** (`src/main/java/com/marketdata/common/models/NormalizedTick.java`): the
  in-flight Java record used across the ingestion pipeline has **no
  `canonicalInstrumentId` field whatsoever** — this is the same gap already documented in
  `docs\HISTORICAL_ARCHITECTURE_DECISIONS.md` (resolution happens only at the Kafka-publish
  boundary, via a separately-constructed `EventMetadata`, not on the domain object itself);
  re-confirmed here by direct inspection, not re-discovered as new.
- **Kafka message key**: per `docs\HISTORICAL_ARCHITECTURE_DECISIONS.md` (already-confirmed,
  not re-litigated): `PartitionKeyResolver` uses `canonicalInstrumentId` when a cache hit
  occurs, else falls back to a provider-qualified key (`"kite:" + instrumentToken`), metered
  via `recordCanonicalIdFallback()`. **Net picture**: the canonical id is the *preferred*
  identity for routing/partitioning and for ad-hoc tick lookups (once backfilled), but the
  provider token remains the **only** identity that is unconditionally present everywhere,
  including on every historical OHLC candle — anyone needing to join candles across a
  provider migration (e.g. switching primary broker from Kite to Dhan) would have no
  canonical-id bridge available on the candle table itself and would have to join through
  `provider_instrument_mappings` externally at query time.

---

## 2. Point-in-time correctness

### 2.1 Versioning/temporal validity on the mapping table — `VERIFIED_IN_SOURCE`

`provider_instrument_mappings` is genuinely versioned: `mapping_version BIGINT`,
`effective_from TIMESTAMPTZ NOT NULL DEFAULT NOW()`, `effective_to TIMESTAMPTZ` (nullable —
`NULL` means "currently active"), `mapping_status` (`ACTIVE`/`SUPERSEDED`/`EXPIRED`/`REVOKED`),
`UNIQUE (provider, provider_instrument_id, mapping_version)`. The migration's own comment
states the intended discipline precisely: "A mapping row is never deleted or overwritten:
superseding/revoking a mapping sets `effective_to` and `mapping_status`, and a brand new row
(with a higher `mapping_version`) is inserted if/when the token is remapped. This preserves a
full, queryable history." `ProviderInstrumentMappingRepository.findMappingHistory(provider,
providerInstrumentId)` exists precisely to return that full version history
(`JdbcProviderInstrumentMappingRepository.java`, line 61) and `ProviderInstrumentMapping
.isResolvableAt(Instant asOf)` (`ProviderInstrumentMapping.java`, line 58) correctly checks
`asOf` against `[effectiveFrom, effectiveTo)` plus status/validation gates — **the data
model and the per-row temporal-validity check are both correct and complete.**

### 2.2 Is the point-in-time *resolution API* actually wired to use that history? — **`VERIFIED_IN_SOURCE`: NO, it is not — confirmed gap**

This is the key new finding of this audit. `CanonicalInstrumentMappingServiceImpl
.resolveCanonicalId(ProviderName provider, String providerInstrumentId, Instant asOf)`
(`src/main/java/com/marketdata/instrument/canonical/CanonicalInstrumentMappingServiceImpl.java`,
lines 148–152):

```java
@Override
public Optional<UUID> resolveCanonicalId(ProviderName provider, String providerInstrumentId, Instant asOf) {
    return mappingRepository.findActiveMapping(provider, providerInstrumentId)
            .filter(mapping -> mapping.isResolvableAt(asOf))
            .map(ProviderInstrumentMapping::canonicalInstrumentId);
}
```

`findActiveMapping` queries **only** the row matching `WHERE effective_to IS NULL`
(the single row the partial unique index `uq_provider_mapping_active` guarantees is unique
per provider+token) — i.e. **whatever mapping is active right now**. It then calls
`isResolvableAt(asOf)` on *that one row only*. **It never calls `findMappingHistory` to find
which mapping version was actually in effect at the given historical `asOf`.** The
`asOf` parameter therefore only has discriminating power in one direction: it can correctly
say "no mapping was active yet" (if `asOf` precedes the current row's `effective_from`) or "the
current mapping's validity window had an end before `asOf`" (if `asOf` is after a
since-superseded `effective_to` — but by then the row being checked wouldn't be the active row
anyway, since a superseded row has `effective_to` set and is excluded from
`findActiveMapping`'s `WHERE effective_to IS NULL` filter in the first place). **In practice,
for any `asOf` that does not fall within the *current* active row's window, the method simply
returns `Optional.empty()` — it can never return a *different, historically-correct*
canonical id for a past mapping version, because it never looks at history.**

**Concrete risk scenario** (provider ID reuse): Provider issues `instrument_token=X` for
Contract A. Contract A expires; its mapping row is superseded (`effective_to` set,
`mapping_status=SUPERSEDED`). Provider later reuses the same `instrument_token=X` for an
unrelated Contract B (a realistic broker behavior over long operational timeframes — token
spaces are finite and brokers do periodically recycle expired derivative tokens). A new
mapping row is inserted for `(provider, X)` with a new `mapping_version`, `effective_from`
= now, `effective_to = NULL` — this becomes the new "active" row, satisfying
`uq_provider_mapping_active`. **Any call to `resolveCanonicalId(provider, "X", <any
asOf>)` from this point forward resolves to Contract B's canonical id — even if `asOf` is a
timestamp that predates Contract B's `effective_from` and actually falls inside Contract A's
historical validity window.** The `isResolvableAt(asOf)` check on the *new* (Contract B) row
would itself correctly return `false` if `asOf` is before `effective_from` — so in the exact
reuse scenario, the method **would in fact return `Optional.empty()` rather than misattribute**
(fails safe) **as long as `isResolvableAt` is checked precisely against the row's own
`effective_from`/`effective_to`**. The defect is therefore more precisely stated as:
**the method can never positively resolve a correct historical identity once a token has been
reused and superseded — it degrades to "no mapping found" for any genuinely historical
`asOf`, rather than correctly walking back to Contract A's mapping row via
`findMappingHistory`.** This is a **completeness/correctness-of-omission** gap (silently
dropping/under-resolving legitimate historical data), not a **misattribution** gap (it does
not appear to attach the *wrong* canonical id) — a materially better failure mode than
originally hypothesized in the investigation, but still a genuine functional gap against the
stated requirement.

**The one confirmed caller that passes a non-trivial `asOf`** is
`HistoricalArchiveEventPublisher.publishCandle(HistoricalCandleRecord candle, UUID
sourceJobId, UUID sourceChunkId)`
(`src/main/java/com/marketdata/historical/archive/HistoricalArchiveEventPublisher.java`,
lines 66–70):

```java
Optional<UUID> canonicalId = mappingService.resolveCanonicalId(
        provider, String.valueOf(candle.instrumentToken()), Instant.now());
```

This call passes **`Instant.now()`**, not the candle's own historical timestamp
(`candle.bucketStartTime()`/`bucketEndTime()`, both available on the same `candle` object and
used three lines later at line 99/100 for the actual archive-event payload). **This means the
one call site that exists specifically to resolve identity for a *historical* record does not
even attempt point-in-time resolution — it always asks "what does this provider token map to
right now," regardless of how old the candle being archived actually is.** Combined with
§2.2's finding above: for any instrument whose token has been remapped since the candle's own
bucket time, this call will either (a) return `Optional.empty()` if the *current* mapping's
`effective_from` postdates the candle's time but the check happens to still pass `isResolvableAt`
incorrectly in some edge configuration, or more commonly (b) if the current active mapping
happens to still be the *same* contract as back when the candle was recorded (the common
case — most tokens are never reused), resolution is effectively correct by coincidence, not
by design.

### 2.3 Verdict

**`VERIFIED_IN_SOURCE`**: the underlying versioned schema (`provider_instrument_mappings`)
and per-row temporal-validity predicate (`isResolvableAt`) are both correctly designed and
capable of supporting true point-in-time resolution. **`VERIFIED_IN_SOURCE`**: the public
resolution API (`resolveCanonicalId`) and its one real historical caller
(`HistoricalArchiveEventPublisher.publishCandle`) do **not** exercise that capability —
`findMappingHistory` exists and is correctly implemented but is **unused by any production
resolution path** found in this codebase (confirmed via full-repo grep: its only call sites
are in `JdbcProviderInstrumentMappingRepository` itself and its interface declaration — no
service-layer caller was found). **If a provider reuses a security ID for a different
contract after the original's expiry, this system would NOT correctly re-derive the
historically-accurate canonical identity for a candle/event whose own timestamp predates
the reuse** — it either resolves to the *current* mapping (right if no reuse has occurred,
wrong if it has) or drops to empty, but never walks the version history to find the row that
was actually valid `asOf` the candle's own time. **This is a genuine, source-confirmed gap,
not an assumption.**

---

## 3. Reference data audit

| Reference data | Status | Evidence |
|---|---|---|
| Lot size | `VERIFIED_IN_SOURCE`, per-contract, per-version | `derivative_contracts.lot_size INTEGER NOT NULL DEFAULT 1` (V3); `exchange_instruments.lot_size INT NOT NULL DEFAULT 1` (V1); `canonical_instruments.lot_size INTEGER NOT NULL` with `ck_canonical_lot_size CHECK (lot_size > 0)` (V11); `dhan_historical_instrument_mappings.identity_lot_size INT NOT NULL` with `ck_dhan_identity_lot_size CHECK (identity_lot_size >= 0)` (V10). No dedicated lot-size-change-event/effective-dated-history table — a lot-size change is only recoverable by diffing two `instrument_master_versions` snapshots (see Deliverable E §2.4). |
| Strike interval | **`MISSING`** | No column/table stores "expected strike interval for underlying X at spot level Y"; `strike_price` is only ever a per-contract value as listed by the broker master, never a generation/validation rule (Deliverable E §2.3) |
| Expiry calendar | `VERIFIED_IN_SOURCE` (computed), with an accuracy gap | `DerivativeExpiryResolver.resolveMonthlyExpiry` computes last-Thursday-of-month with holiday-rollback via `TradingDayCalculator`; hard-codes Thursday unconditionally, not reflecting NSE's post-June-2025 move to Tuesday expiries (Deliverable E §2.2) |
| Tick size | `VERIFIED_IN_SOURCE`, inconsistent precision across tables | `exchange_instruments.tick_size NUMERIC(8,4) DEFAULT 0.05` (V1) vs. `derivative_contracts.tick_size NUMERIC(18,6) NOT NULL` (V3) vs. `canonical_instruments.tick_size NUMERIC(18,6) NOT NULL` with `ck_canonical_tick_size CHECK (tick_size > 0)` (V11) vs. `dhan_historical_instrument_mappings.identity_tick_size NUMERIC(12,6) NOT NULL` (V10) — four different numeric scales for logically the same field; no single canonical precision |
| Risk-free rate (91-day T-bill / MIBOR) | **`MISSING`**, confirmed `NOT_SUPPORTED_BY_CURRENT_PROVIDER` | Per prior Phase 2 finding (`S2_S3_DATA_AVAILABILITY_ASSESSMENT.md`, referenced in `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md`), re-confirmed here by full-repo grep: zero references to RBI/FBIL/T-bill/MIBOR in any source file; none of the three broker `InstrumentProvider` implementations expose any such feed |
| Dividend / corporate-action data | **`MISSING`** | Zero genuine matches for corporate-action/dividend/bonus/split logic anywhere in `src/main/java` (Deliverable E §4) |
| India VIX *history* | `VERIFIED_IN_SOURCE` as a live tick stream (not a dedicated reference table) | India VIX is ingested as an ordinary `INDEX`-type instrument via `BenchmarkIndexStrategy` (default-subscribed) and persisted the same way any other index's ticks/candles are (`market_ticks`/`market_candles_1m`, keyed by `TOKEN_INDIA_VIX=264969`) — there is no VIX-specific historical reference table distinct from the generic tick/candle hypertables; "history" exists only to the extent the generic 90-day tick-retention policy and candle archival pipeline retain it (Deliverable E §5) |
| Settlement type | **`MISSING`** | No `settlement_type` column anywhere (Deliverable E §4) |
| Canonical contract identity | `VERIFIED_IN_SOURCE` | `canonical_instruments` (V11), content-addressed deterministic UUID (§1.2 above) |
| Provider→canonical mapping, versioned | `VERIFIED_IN_SOURCE` | `provider_instrument_mappings` (V11) — correct schema, incompletely wired for point-in-time resolution (§2 above) |
| Sync/audit trail for mapping changes | `VERIFIED_IN_SOURCE` | `mapping_sync_log` (V11) — append-only, `sync_version BIGSERIAL`, drives the Java↔Rust delta-sync protocol per its own migration comment |

---

## 4. Migration-level identity evidence — exact column-level schema

### 4.1 `V3__instrument_master.sql` — `derivative_contracts`

```sql
CREATE TABLE derivative_contracts (
    version_id UUID NOT NULL REFERENCES instrument_master_versions (version_id),
    instrument_token BIGINT NOT NULL CHECK (instrument_token > 0),
    underlying TEXT NOT NULL,
    expiry_date DATE NOT NULL,
    strike_price NUMERIC(18, 6),
    option_type VARCHAR(8),
    lot_size INTEGER NOT NULL DEFAULT 1,
    tick_size NUMERIC(18, 6) NOT NULL,
    contract_type VARCHAR(16) NOT NULL,
    trading_symbol TEXT NOT NULL,
    exchange VARCHAR(16) NOT NULL,
    CONSTRAINT derivative_contracts_pkey PRIMARY KEY (version_id, instrument_token)
);
```

**Identity verdict**: a derivative contract's identity here is the **composite key
`(version_id, instrument_token)`** — i.e. identity is scoped to a specific daily
instrument-master snapshot, not globally stable across snapshots/days. The *same* real-world
contract appears as a *new row* in every day's version (re-affirming Deliverable E §2.4's
finding that lot-size/tick-size changes are only detectable by diffing rows across
`version_id`s with the same `instrument_token`, never as an explicit change event). No
`strike_price`/`option_type` nullability constraint beyond NULL-allowed (unlike V11's stricter
`ck_canonical_contract_shape`, this table trusts the upstream broker file's shape and performs
no cross-column shape invariant itself at the SQL level — shape validation for this table is
`InstrumentValidator`'s job in application code, not enforced by a CHECK constraint here).
Companion indexes (same file): `exchange_instruments_version_symbol_idx (version_id,
trading_symbol)`, `exchange_instruments_token_idx (instrument_token)`,
`instrument_master_versions_version_number_uidx` (unique on `version_number`),
`instrument_master_versions_status_idx (status, version_number DESC)`,
`derivative_contracts_version_underlying_expiry_idx (version_id, underlying, expiry_date,
strike_price, option_type)`.

### 4.2 `V10__dhan_historical_instrument_mappings.sql`

```sql
CREATE TABLE dhan_historical_instrument_mappings (
    instrument_token BIGINT NOT NULL,
    version_id UUID NOT NULL,
    security_id VARCHAR(32) NOT NULL,
    exchange_segment VARCHAR(32) NOT NULL,
    dhan_instrument VARCHAR(32) NOT NULL,
    identity_exchange VARCHAR(16) NOT NULL,
    identity_segment VARCHAR(16) NOT NULL,
    identity_underlying VARCHAR(64),
    identity_symbol VARCHAR(64) NOT NULL,
    identity_instrument_type VARCHAR(16) NOT NULL,
    identity_expiry DATE,
    identity_strike NUMERIC(18, 6),
    identity_option_right VARCHAR(2),
    identity_lot_size INT NOT NULL,
    identity_tick_size NUMERIC(12, 6) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (instrument_token),
    CONSTRAINT fk_dhan_mapping_instrument_snapshot
        FOREIGN KEY (instrument_token, version_id)
        REFERENCES exchange_instruments (instrument_token, version_id)
        ON DELETE CASCADE,
    CONSTRAINT uq_dhan_provider_contract
        UNIQUE (security_id, exchange_segment, dhan_instrument),
    CONSTRAINT ck_dhan_identity_type
        CHECK (identity_instrument_type IN ('EQ', 'PREF', 'FUT', 'CE', 'PE', 'INDEX', 'COMMODITY')),
    CONSTRAINT ck_dhan_identity_option_right
        CHECK (identity_option_right IS NULL OR identity_option_right IN ('CE', 'PE')),
    CONSTRAINT ck_dhan_identity_lot_size CHECK (identity_lot_size >= 0),
    CONSTRAINT ck_dhan_identity_tick_size CHECK (identity_tick_size > 0),
    CONSTRAINT ck_dhan_identity_contract
        CHECK (
            (identity_instrument_type IN ('CE', 'PE') AND identity_expiry IS NOT NULL
             AND identity_strike IS NOT NULL AND identity_option_right = identity_instrument_type)
            OR (identity_instrument_type = 'FUT' AND identity_expiry IS NOT NULL
                AND identity_strike IS NULL AND identity_option_right IS NULL)
            OR (identity_instrument_type NOT IN ('CE', 'PE', 'FUT')
                AND identity_expiry IS NULL AND identity_strike IS NULL AND identity_option_right IS NULL)
        )
);
```

**Identity verdict**: Dhan's bridge is **not** versioned the way V11's
`provider_instrument_mappings` is — primary key is `instrument_token` alone (the *Kite* token,
used as the join key back to `exchange_instruments`), with Dhan's own `security_id` +
`exchange_segment` + `dhan_instrument` only unique as a composite, and **no `effective_from`/
`effective_to`/version column at all**. This table is a **point-in-time snapshot mapping tied
to one specific `instrument_token`+`version_id` pair** (enforced by the FK), not a
temporally-versioned identity table — it is a narrower, Dhan-specific precursor superseded in
generality (though not necessarily in production usage) by V11's `provider_instrument_mappings`.
`ck_dhan_identity_contract` is the direct ancestor of V11's more general
`ck_canonical_contract_shape` — same enforcement pattern (options need expiry+strike+right;
futures need expiry only; everything else needs none), reused almost verbatim.

### 4.3 `V11__canonical_instrument_mapping.sql`

Full schema already reproduced in §1.2/§1.3 above (`canonical_instruments`,
`provider_instrument_mappings`, `mapping_sync_log`). Key column-level facts not restated
elsewhere: `canonical_instruments.canonical_instrument_id UUID NOT NULL PRIMARY KEY` (no
`DEFAULT gen_random_uuid()` — the ID is always application-computed and supplied, per
§1.2's deterministic-hash design, never database-generated); `provider_instrument_mappings.id
BIGSERIAL PRIMARY KEY` (the mapping *row* itself has an ordinary surrogate key — only the
canonical-instrument side uses content-addressed UUIDs); `canonical_instrument_id UUID
REFERENCES canonical_instruments (canonical_instrument_id)` — nullable at the SQL level
(no `NOT NULL`), with correctness instead enforced by `ck_provider_mapping_canonical_required_when_valid
CHECK (validation_status != 'VALID' OR canonical_instrument_id IS NOT NULL)` — i.e. a
mapping can legitimately exist with no canonical id **only** while still
`PENDING_VALIDATION`/`INVALID` (a deliberate "quarantine" state for structurally-invalid
provider registrations, per the migration's own comment), never once `VALID`.

### 4.4 `V12__tick_canonical_identity_and_retention.sql`

```sql
ALTER TABLE market_ticks
    ADD COLUMN IF NOT EXISTS canonical_instrument_id UUID;

CREATE INDEX IF NOT EXISTS market_ticks_canonical_time_idx
    ON market_ticks (canonical_instrument_id, time DESC)
    WHERE canonical_instrument_id IS NOT NULL;
```

Plus a `market_ticks` 90-day TimescaleDB retention policy
(`add_retention_policy('market_ticks', INTERVAL '90 days')`, guarded idempotently against
`timescaledb_information.jobs`). **Identity verdict**: as covered in §1.4, this is the only
observation-level table with any canonical-id column, and it is deliberately nullable/non-FK
for write-path-latency reasons stated in the migration's own comment — `market_candles_1m`
(the durable long-term OHLCV record, per this same migration's comment: "OHLC candles in
`market_candles_1m` are the durable long-term record") received **no equivalent column**,
meaning the durable long-term record is the one **without** a canonical-identity bridge,
while the short-lived (90-day-retained) raw-tick table is the one **with** it — an inversion
worth flagging: whichever table a downstream consumer expects to use for long-range canonical
-identity joins (candles) is precisely the one lacking the column, while the short-retention
table has it.

---

## Summary verdict for this deliverable

The V11 canonical-identity model (`canonical_instruments` +
`provider_instrument_mappings` + `mapping_sync_log`) is a well-designed,
deterministically-addressed, versioned, DB-constraint-enforced identity abstraction, and its
live-tick/Kafka-partition-key wiring is correctly confirmed per prior architecture decisions
— nothing here contradicts that. The two concrete, source-verified gaps this audit adds are:
(1) **the durable long-term record (`market_candles_1m`) has no canonical-identity column at
all**, while the short-retention raw-tick table does; and (2) **the point-in-time resolution
API (`resolveCanonicalId`) and its one real historical caller
(`HistoricalArchiveEventPublisher.publishCandle`, which passes `Instant.now()` instead of the
candle's own bucket time) never consult the mapping-history table, so historically-accurate
identity resolution after a provider-token reuse event is not actually achievable today,
despite the underlying schema fully supporting it.**
