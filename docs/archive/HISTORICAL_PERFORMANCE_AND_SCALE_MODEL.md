# S1 Historical Ingestion — Performance & Scale Model (Gap 6)

> **All figures in this document are THEORETICAL ESTIMATES based on stated assumptions
> and documented rate limits — none are measured benchmark results. No load test was run
> to produce these numbers.** Every number below is derived from an explicit formula and
> an explicit assumption; where a figure is backed by actual repository configuration
> (rate limiters, chunk size, etc.) that is called out and cited. Where no such config
> exists (trading-day counts, bytes/candle, DB insert throughput, strike-universe width,
> stock-count, etc.), a stated assumption is used instead of a fabricated "measured" value.

## 1. Inputs taken from the real system (not invented)

| Fact | Value | Source |
|---|---|---|
| Kite historical REST rate limit (`historicalMaxRequestsPerSecond`) | **configured default 3 req/s**, validated range **1–10** | `application.yml` → `provider.kite.historical-max-requests-per-second: 3`; `ApplicationProperties.Kite` field annotated `@Min(1) @Max(10)` |
| Dhan historical rate limit (`DhanRequestRateLimiter` / `maxRequestsPerSecond`) | validated range **0–5**, default **0 (disabled)** | `application.yml` → `provider.dhan.max-requests-per-second: ${DHAN_HISTORICAL_MAX_REQUESTS_PER_SECOND:0}`; `ApplicationProperties.Dhan` `@Min(0) @Max(5)` |
| Dhan historical provider operational status | **IMPLEMENTED in code but deactivated by operator policy** — "DhanHQ must not be activated per mandate" | `docs/S1_PROVIDER_CAPABILITY_MATRIX.md` |
| Backfill chunk window (`HistoricalDateChunker`) | **60 calendar days per chunk**, one chunk = one API request per instrument+interval | `application.yml` → `historical.backfill.max-chunk-days: 60`; `HistoricalDateChunker.partitionIntoChunks` |
| Backfill concurrency (`BackfillTaskCoordinator`) | fixed thread pool of **2** (`maxConcurrentRequests`) — at most 2 chunk-fetches in flight | `application.yml` → `historical.backfill.max-concurrent-requests: 2`; `BackfillTaskCoordinator` constructor |
| Backfill job-queue depth | semaphore sized `maxConcurrentRequests + batchSize` = **2 + 50 = 52** outstanding job slots | `application.yml` → `historical.backfill.batch-size: 50`; `BackfillTaskCoordinator` constructor |
| ATM option-wing width | **10 strikes each side of ATM** (configured) | `application.yml` → `subscription.options.atm-wing-count: 10` |
| NSE strike intervals | NIFTY 50 pts near ATM; BANKNIFTY 100 pts near ATM | `options_spec_extracted.txt` §1.2, citing [NSE-1] |
| Expiry cadence | NIFTY: weekly (exclusively, per SEBI rationalization) + monthly/quarterly/half-yearly buckets. BANKNIFTY/FINNIFTY/MIDCPNIFTY/single stocks: **monthly only**, no weekly | `options_spec_extracted.txt` §1.2, citing [SEBI-1], [NSE-2] |
| Lot sizes (context only, not used in candle math) | NIFTY 65, BANKNIFTY 30, FINNIFTY 60, MIDCPNIFTY 120 | `options_spec_extracted.txt` §1.2, citing [NSE-3] |

Because Dhan is deactivated by operator policy, **all three scenarios model Kite Connect
as the sole active historical data source**. Dhan's 0–5 req/s ceiling is noted only as a
documented reference point, not used in the primary estimates.

## 2. Assumptions used where no repository config exists (stated explicitly, not measured)

| Assumption | Value used | Rationale |
|---|---|---|
| NSE cash/derivatives trading session length | 375 minutes/day (09:15–15:30 IST) | Standard, widely-documented NSE session hours; not sourced from the options spec excerpt |
| Trading days per year | 250 (≈21/month) | Common NSE-calendar approximation; stated as an assumption |
| Candle bytes — raw JSON API response | ~100 bytes/candle (stated range 80–120) | Typical size of a timestamp + OHLCV tuple in a REST JSON array element |
| Candle bytes — Parquet/columnar | ~25 bytes/candle (stated range 20–30) | Dictionary/RLE-encoded timestamp + zstd-compressed numeric columns, typical for OHLCV in Parquet |
| Postgres/TimescaleDB insert throughput ceiling | 10,000–20,000 rows/sec per writer connection | Commonly cited theoretical ceiling for batched multi-row INSERT/COPY on a simple numeric hypertable row shape — **not a measured benchmark of this system** |
| Parquet/Iceberg target file size | 128–256 MB/file | Iceberg community best practice for query-planning efficiency |
| Option strike universe per expiry | 21 strikes (10 OTM + 10 ITM + ATM) × 2 (CE/PE) = 42 contracts | Derived from the configured `atm-wing-count: 10`, doubled for both option types |
| Option contract trading life | Weekly ≈ 5 trading days; monthly ≈ 21 trading days | Matches the expiry cadence above; both are ≤ the 60-day chunk window, so each option instrument needs exactly 1 API chunk |
| Futures contract trading life (for backfill sizing) | ≈ 60 trading days (one chunk) | Simplifying assumption consistent with typical near-month futures listing length |
| HIGH-scale single-stock F&O universe | 50 top stocks | Stated assumption — not sourced from any document; "large single-stock universe" requires a concrete number to compute |
| HIGH-scale reprocessing/correction overhead | +5% of chunk requests re-fetched | Stated assumption to represent "reprocessing/corrections" called out in the HIGH scenario |

---

## 3. LOW SCALE — initial dev/backfill

**Scope:** NIFTY + BANKNIFTY spot and current-month futures only (no options), 3 months of history, 1 candle interval (minute — the configured `historical.default-interval`).

### Instrument count
4 instruments = {NIFTY spot, NIFTY current-month futures, BANKNIFTY spot, BANKNIFTY current-month futures}

### API request count
```
chunks/instrument = ceil(range_days / max_chunk_days) = ceil(90 / 60) = 2
requests = instruments × intervals × chunks = 4 × 1 × 2 = 8 requests
```
Bounded by `HistoricalRateLimiter` (Kite, configured 3 req/s):
```
wall_clock = requests / rate = 8 / 3 ≈ 2.7 s   (worst case at min config 1 req/s: 8 s; best case at max config 10 req/s: 0.8 s)
```
At this scale the rate limiter is never the binding factor — per-request network/provider latency dominates (see §7).

### Data volume & record count
```
trading_days = 3 months × 21 trading days/month = 63
candles/instrument = trading_days × candles/day(1m) = 63 × 375 = 23,625
total_candles = 23,625 × 4 instruments = 94,500 candles  → 94,500 rows
raw_bytes   = 94,500 × 100 B/candle ≈ 9.45 MB
parquet_bytes = 94,500 × 25 B/candle ≈ 2.36 MB
```

### Batch size (actual chunking config)
`HistoricalDateChunker` max-chunk-days = 60 → each chunk request persists at most
`60 days × 5/7 × 375 candles/min ≈ 16,071 candles` per instrument-chunk; LOW scale's
63-day range needs only 2 chunks/instrument, so realized batch ≈ 23,625/2 ≈ 11,813
candles persisted per chunk.

### JVM memory
2 concurrent workers (`maxConcurrentRequests=2`) each hold at most one in-flight chunk's
candle list: worst case 16,071 candles × ~150 B/POJO (timestamp+OHLCV+instrument token+
object overhead, assumption) ≈ 2.4 MB/chunk × 2 concurrent ≈ 4.8 MB. This is negligible
next to a baseline Spring Boot heap footprint (~256–512 MB). **Recommendation: 512 MB–1 GB
heap**, sized almost entirely by application baseline, not data volume.

### Database write load (theoretical, not measured)
8 chunk-writes totaling 94,500 rows over ~3–10 s of actual processing ⇒ low hundreds to
low thousands of rows/sec, far below the assumed 10,000–20,000 rows/sec Postgres ceiling.

### Parquet file sizing
2.36 MB total ≪ 128 MB target → **1 Parquet file**, no compaction needed.

### Iceberg commit frequency
**1 commit at job completion** is sufficient; dataset is far too small to warrant interval-based micro-commits.

### Kafka event volume
If one dataset-ready/job event fires per completed backfill job (one job per instrument),
≈ **4 events total** for the whole run — explicitly low volume because these are
coarse-grained job-completion signals, not per-candle events.

### Flink parallelism
Recommend **parallelism = 1**; data volume (94,500 rows) does not justify parallel readers.

### Expected processing duration
Rate-limiter wall clock (~2.7 s) is dwarfed by per-request round-trip latency; assuming
~300 ms–1 s/request end-to-end (network + provider processing + persistence, stated
assumption), total ≈ **well under 1 minute**.

---

## 4. MEDIUM SCALE — NIFTY & BANKNIFTY, multiple expiries, 3 years, 1m/5m/15m

**Scope:** NIFTY (weekly + monthly expiry options), BANKNIFTY (monthly expiry options),
both underlyings' spot index and current-month futures, 3 years of history, intervals
1m + 5m + 15m.

### Instrument count
```
NIFTY weekly expiries over 3y  = 52/yr × 3 = 156 expiries
NIFTY option instruments       = 156 × 42 strikes(CE+PE) = 6,552
BANKNIFTY monthly expiries 3y  = 12/yr × 3 = 36 expiries
BANKNIFTY option instruments   = 36 × 42 = 1,512
Futures (monthly, both idx)    = 36 × 2 = 72 contracts
Spot (both indices)            = 2
```

### API request count
Each option contract's life (5 or 21 trading days) is ≤ the 60-day chunk window → 1 chunk/instrument/interval. Spot needs multiple chunks over the full 3-year range.
```
NIFTY option requests    = 6,552 × 3 intervals × 1 chunk = 19,656
BANKNIFTY option requests= 1,512 × 3 × 1               = 4,536
Futures requests         = 72 × 3 × 1                  = 216
Spot chunks/instrument   = ceil(3y×365 / 60) = ceil(1095/60) = 19
Spot requests            = 2 × 3 × 19                  = 114
─────────────────────────────────────────────────────────────
TOTAL REQUESTS           = 19,656 + 4,536 + 216 + 114 = 24,522
```
Bounded by Kite's `HistoricalRateLimiter` (default 3 req/s; max configurable 10 req/s):
```
wall_clock(default 3 req/s) = 24,522 / 3  ≈ 8,174 s  ≈ 2.27 hours
wall_clock(max   10 req/s)  = 24,522 / 10 ≈ 2,452 s  ≈ 40.9 minutes
```

### Data volume & record count
```
candles/day(1m+5m+15m combined) = 375 + 75 + 25 = 475
NIFTY options   = 6,552 × 5 days  × 475 = 15,561,000
BANKNIFTY options = 1,512 × 21 days × 475 = 15,082,200
Futures         = 72 × 60 days  × 475 = 2,052,000
Spot            = 2 × 750 trading days(3y×250) × 475 = 712,500
──────────────────────────────────────────────────────
TOTAL CANDLES   = 33,407,700  → 33.4M rows

raw_bytes     = 33,407,700 × 100 B ≈ 3.34 GB
parquet_bytes = 33,407,700 × 25 B  ≈ 835 MB
```

### Batch size (actual chunking config)
Same `max-chunk-days=60` config as LOW. Worst-case single chunk (spot, 60-day 1m window)
≈ 60×5/7×375 ≈ 16,071 candles/batch — identical ceiling to LOW scale, because chunk size
is a fixed config value independent of total scale.

### JVM memory
Same 2 in-flight chunk workers (`maxConcurrentRequests=2`), same ~2.4 MB/chunk worst case
⇒ ~4.8 MB concurrently in flight — unchanged from LOW. What *does* grow is the number of
queued job descriptors moving through the 52-slot submission semaphore over the much
longer run (24,522 requests vs. 8): these are thin metadata (instrument token, date
range, state), not full candle payloads, so their aggregate footprint is small (low tens
of MB even with thousands queued). **Recommendation: 1–2 GB heap**, headroom added mainly
for GC/connection-pool buffers over a multi-hour run, not raw data volume.

### Database write load (theoretical, not measured)
```
rows/sec = total_rows / wall_clock(default) = 33,407,700 / 8,174 s ≈ 4,088 rows/sec
```
Against the assumed 10,000–20,000 rows/sec Postgres/TimescaleDB ceiling, this is
~20–40% utilization — **DB writes are not the bottleneck at MEDIUM scale**; the Kite
rate limiter (producing the 8,174 s wall clock above) is.

### Parquet file sizing
```
835 MB / 128 MB(target) ≈ 7 files   (or ≈5 files at the 192 MB mid-target, ≈4 at 256 MB)
```
Recommend ~**4–7 files**, each holding roughly 7.7M candles at 192 MB/25 B-per-candle,
with ~1–2 row groups per file (row-group target ≈128 MB per Parquet convention).

### Iceberg commit frequency
At ~4,088 rows/sec, 1M rows accumulate every ~245 s. Recommend committing every
**~5 minutes** rather than per-chunk (which would be 24,522 micro-commits — far too many
for healthy Iceberg snapshot/metadata growth): `8,174 s / 300 s ≈ 27 commits` for the full run.

### Kafka event volume
One job-completion event per instrument+interval combo (8,138 instruments × 3 intervals
= 24,414 jobs, or fewer if grouped per-instrument across intervals) — still **low
volume** (tens of thousands of control-plane events over ~2.3 hours, i.e. a few per
second average), because these are coarse completion signals, not per-candle events.

### Flink parallelism
Recommend parallelism **≈ 4–8**, aligned to the 4–7 Parquet output files (read-side
parallelism) and typical available CPU cores for any transform stage. Stated as a
recommendation, not a measured optimum.

### Expected processing duration
```
Dominant bottleneck = rate-limited API requests
24,522 requests / 3 req/s(default) ≈ 8,174 s ≈ **2.27 hours**
(≈ 40.9 minutes if the Kite limit is raised to its documented ceiling of 10 req/s)
```

---

## 5. HIGH SCALE — large option universe, multiple years, concurrent consumers, reprocessing

**Scope:** NIFTY + BANKNIFTY + FINNIFTY + MIDCPNIFTY (index F&O) + top 50 single-stock
F&O (stated assumption), 5 years of history, intervals 1m/5m/15m, plus a 5%
reprocessing/correction overhead on API requests (stated assumption).

### Instrument count
```
NIFTY weekly expiries (5y)      = 52×5 = 260 → options = 260×42 = 10,920
BANKNIFTY monthly expiries (5y) = 12×5 = 60  → options = 60×42  = 2,520
FINNIFTY monthly expiries (5y)  = 60          → options = 2,520
MIDCPNIFTY monthly expiries(5y) = 60          → options = 2,520
Single stocks (50) monthly (5y) = 50×60 = 3,000 contract-expiries → options = 3,000×42 = 126,000
──────────────────────────────────────────────────────────────────
Option instruments total = 10,920+2,520+2,520+2,520+126,000 = 144,480

Futures: 4 indices × 60 + 50 stocks × 60 = 240 + 3,000 = 3,240
Spot/cash: 4 indices + 50 stocks = 54
──────────────────────────────────────────────────────────────────
TOTAL INSTRUMENTS = 144,480 + 3,240 + 54 = 147,774
```

### API request count
```
NIFTY weekly options   = 10,920 × 3 intervals × 1 chunk(5d life)   = 32,760
Monthly options (BANKNIFTY+FINNIFTY+MIDCPNIFTY+stocks)
                       = (2,520+2,520+2,520+126,000) × 3 × 1 chunk(21d life) = 133,560 × 3 = 400,680
Futures                = 3,240 × 3 × 1 chunk(≈60d life)            = 9,720
Spot (5y = 1,825 cal. days → ceil(1825/60)=31 chunks)
                       = 54 × 3 × 31                               = 5,022
─────────────────────────────────────────────────────────────────────────
BASE REQUESTS          = 32,760 + 400,680 + 9,720 + 5,022 = 448,182
+5% reprocessing/correction re-fetch (stated assumption)
TOTAL REQUESTS         = 448,182 × 1.05 ≈ 470,591
```
Bounded by Kite's token-bucket limiter (global, not partitionable by instrument —
`maxConcurrentRequests=2` cannot increase effective throughput past the bucket's
per-second ceiling once that ceiling is binding, which it is here):
```
wall_clock(default 3 req/s) = 470,591 / 3  ≈ 156,864 s ≈ 43.6 hours  (≈1.8 days)
wall_clock(max   10 req/s)  = 470,591 / 10 ≈ 47,059 s  ≈ 13.1 hours
```

### Data volume & record count
```
candles/day(1m+5m+15m) = 475 (as above)
NIFTY weekly options    = 10,920 × 5d  × 475 =    25,935,000
Monthly options (all)   = 133,560 × 21d × 475 = 1,332,261,000
Futures                 = 3,240 × 60d  × 475 =    92,340,000
Spot (5y×250 trading days=1,250)
                        = 54 × 1,250 × 475  =    32,062,500
──────────────────────────────────────────────────────────────
TOTAL CANDLES           ≈ 1,482,598,500  → ~1.48 billion rows

raw_bytes     = 1,482,598,500 × 100 B ≈ 148.3 GB
parquet_bytes = 1,482,598,500 × 25 B  ≈ 37.1 GB
```

### Batch size (actual chunking config)
Still governed by the same fixed `max-chunk-days=60` config — chunk size does not scale
with instrument count. Worst-case single-chunk batch remains the spot 60-day 1m window
(~16,071 candles), identical to LOW/MEDIUM; the difference at HIGH scale is the *number*
of chunks executed (470,591), not their individual size.

### JVM memory
Per-chunk in-flight memory is unchanged (~4.8 MB for 2 concurrent workers), since
`maxConcurrentRequests=2` is a fixed config value regardless of total instrument count.
What matters at HIGH scale is the metadata overhead of coordinating ~470,591 jobs through
the 52-slot submission semaphore and tracking job/chunk audit state — this is bounded by
the semaphore (never more than 52 jobs "in flight" in memory at once) plus whatever
in-memory progress-tracking structures (`BackfillJobProgress`, retry counters) exist per
active job. **Recommendation: 2–4 GB heap**, with headroom primarily for JDBC connection
pools, GC, and a multi-day-running JVM's natural fragmentation — not for holding the
full 1.48B-row dataset in memory at any point (it never is, by chunked design).

### Database write load (theoretical, not measured)
```
rows/sec = 1,482,598,500 / 156,864 s ≈ 9,452 rows/sec
```
Against the assumed 10,000–20,000 rows/sec single-writer Postgres/TimescaleDB ceiling,
this **approaches the low end (~95% of the 10k floor)** — at HIGH scale, DB write
throughput starts to matter and horizontal write scaling (multiple writer
connections/partitioned hypertable chunks) is a reasonable mitigation to consider.
However, even a pure DB-bound run at the assumed mid-estimate (15,000 rows/sec) would
take `1,482,598,500/15,000 ≈ 98,840 s ≈ 27.5 hours` — still **less** than the 43.6-hour
API-rate-limited duration above, confirming the Kite rate limiter remains the dominant
bottleneck even at this scale.

### Parquet file sizing
```
37.1 GB / 128 MB(target) ≈ 290 files   (≈193 files at 192 MB mid-target, ≈145 at 256 MB)
```
Recommend **~145–290 files** depending on the target chosen within Iceberg's 128–256 MB
band, each with ~1–2 row groups (row-group target ≈128 MB).

### Iceberg commit frequency
At ~9,452 rows/sec, 1M rows accumulate every ~106 s. Given the much longer overall run
(43.6 hours), recommend a coarser **15-minute commit interval** (vs. MEDIUM's 5 minutes)
to bound total snapshot/metadata growth over a multi-day job:
```
156,864 s / 900 s ≈ 174 commits for the full run
```

### Kafka event volume
```
job-completion events ≈ 147,774 instruments × 3 intervals × 1.05(reprocessing) ≈ 465,500
average rate = 465,500 / 156,864 s ≈ 3 events/sec
```
Still **low volume** — these are per-instrument/interval job-completion signals (control
plane), not per-candle events; 3 events/sec is 4–5 orders of magnitude below typical
Kafka single-partition throughput ceilings, so Kafka is never the bottleneck even at this scale.

### Flink parallelism
Recommend parallelism **≈ 16–32**, aligned to typical multi-core worker node counts for
concurrent-consumer reprocessing; Flink can assign multiple Parquet files per task, so
parallelism need not equal the ~193 file count. Stated as a recommendation, not a
measured optimum.

### Expected processing duration
```
Dominant bottleneck = rate-limited API requests (Kite is the sole active historical provider)
470,591 requests / 3 req/s(default) ≈ 156,864 s ≈ **43.6 hours (~1.8 days)**
(≈ 13.1 hours if the Kite limit is raised to its documented ceiling of 10 req/s)
```
Concurrent consumers and reprocessing/corrections do not change this figure beyond the
5% request overhead already folded into the 470,591 total above — they are a cost
multiplier on the same rate-limited pipeline, not a separate bottleneck.

---

## 6. Cross-scenario summary

| Metric | LOW | MEDIUM | HIGH |
|---|---|---|---|
| Instruments | 4 | 8,138 | 147,774 |
| API requests | 8 | 24,522 | 470,591 |
| Candles (rows) | 94,500 | 33,407,700 | ~1,482,598,500 |
| Parquet size | ~2.36 MB | ~835 MB | ~37.1 GB |
| DB rows/sec (theoretical) | low hundreds | ~4,088 | ~9,452 |
| Parquet files (128–256 MB target) | 1 | 4–7 | 145–290 |
| Iceberg commits | 1 | ~27 | ~174 |
| Processing duration (default 3 req/s) | <1 min | ~2.27 hours | ~43.6 hours |
| Processing duration (max 10 req/s) | <1 s (limiter) | ~40.9 min | ~13.1 hours |

## 7. Single biggest bottleneck across all three scenarios

**The Kite historical REST rate limiter (`historicalMaxRequestsPerSecond`, configured
default 3 req/s, validated ceiling 10 req/s) is the dominant bottleneck at MEDIUM and
HIGH scale**, and would be at LOW scale too if its absolute request count weren't trivial
(8 requests). It directly produces the headline processing-duration numbers above
(~2.27 hours at MEDIUM, ~43.6 hours at HIGH, under the default config), and — because
Dhan historical is deactivated by operator policy, leaving Kite as the sole active
provider, and because `maxConcurrentRequests=2` cannot increase throughput past a global
per-second token bucket — this ceiling cannot be worked around by adding more worker
threads or concurrent consumers. Database write throughput only approaches its assumed
ceiling at HIGH scale (~9,452 rows/sec vs. an assumed 10,000–20,000/sec ceiling) and even
then would complete faster than the API-bound pipeline, confirming the rate limiter, not
the database, Parquet/Iceberg layer, or Kafka, is the system's limiting factor at every scale modeled.
