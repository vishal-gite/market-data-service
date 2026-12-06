# Performance Characteristics

**Read this document literally.** It distinguishes what has actually been
measured from what is architecturally expected but unmeasured. Do not
upgrade an "expected" claim to a "measured" one without a reproducible
benchmark.

## What has been measured (this project)
Per `docs/archive/service-1-phase5/SESSION_EVIDENCE_SUMMARY.md` and
`EXECUTION_TRACKER.md`:
- A real end-to-end `DatasetDerivationJob` run completed (`FINISHED`) against
  a live Flink cluster — proven on the **empty-result path** (no matching
  archived rows for the test instrument/date range). This proves job
  submission, lifecycle tracking, and Iceberg commit reconciliation work
  end-to-end. It does **not** prove multi-timeframe OHLCV aggregation
  correctness against populated data at any throughput or latency figure.
- A real Garage presigned-URL generation/retrieval round-trip, verified via
  boto3.
- A full regression suite pass (667/667 at that time) with real Docker
  infrastructure running.

No dedicated load-test harness, JMH microbenchmark suite, or production
throughput/latency measurement was found in the repository as of this
documentation pass. Do not state specific latency/throughput numbers for
live ingestion, candle aggregation, or dataset derivation as "measured" —
none were found as reproducible benchmark artifacts.

## What is architecturally expected (unmeasured)
These follow from documented design choices, not from a benchmark:
- In-memory tick processing / candle aggregation is expected to have lower
  latency than any design routing ticks through an extra network hop,
  because it avoids serialization and network round-trips for the hot path.
- TimescaleDB hypertable partitioning + compression (see
  [`../05-data-platform/DATABASE_ARCHITECTURE.md`](../05-data-platform/DATABASE_ARCHITECTURE.md))
  is expected to keep query performance stable as historical data volume
  grows, compared to a single unpartitioned table.
- The transactional outbox pattern (ADR-004) trades some write latency and
  extra storage for reliability — a deliberate correctness-over-raw-speed
  choice that should not be "optimized away" without replacing the
  reliability guarantee it provides.
- Single-broker Kafka topics (KI-04) are a development-environment
  performance/availability trade-off, not a production target.

## How to establish a real baseline (if asked to optimize)
1. Identify the specific bottleneck with profiling/metrics — do not guess.
2. Measure CPU, memory, allocation rate, and GC behavior for the JVM
   components under realistic load.
3. Measure network and serialization overhead separately from
   compute-bound processing.
4. Record the baseline **before** changing anything, and the same
   measurement methodology **after**, so the comparison is reproducible by
   someone else.
5. Never claim an optimization worked without a reproducible before/after
   benchmark — see [`../13-ai-enablement/CRITICAL_INVARIANTS.md`](../13-ai-enablement/CRITICAL_INVARIANTS.md)
   invariant 17 (do not conflate an empty-path proof with a populated-data
   correctness/performance proof).

## Scale/capacity notes
See `docs/archive/service-1-phase5/EXECUTION_TRACKER.md`'s "scale/honesty
note" for prior explicit caveats about claims that outran actual evidence —
this is cited here specifically so future performance claims do not repeat
that pattern.
