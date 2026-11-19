# S1 Rust Data Plane — Kite Decoder (Status: Decoder library verified; sidecar integration NOT built)

## Scope delivered this iteration

A standalone, dependency-free Rust crate (`rust/kite-decoder`) that ports the
**existing, already-tested** Java `KiteBinaryPacketDecoder` byte-for-byte: same
frame layout, same LTP/INDEX_QUOTE/QUOTE/FULL packet-length dispatch, same
unsigned/signed field masking, same market-depth layout, same timestamp-fallback
quirk, and the same "both 184 and 188-byte FULL variants normalize to FullOi"
behavior. No new wire-format behavior was invented.

This is a **decoder library**, not yet a running sidecar process. It has not
been wired to Kafka, to the JVM, or to any process-lifecycle/health-check
machinery described in the mandate. That remains outstanding work (see
"Not done" below).

## What was actually verified (not just written)

| Step | Command | Result |
|---|---|---|
| Rust toolchain install | `winget install Rustlang.Rustup` | rustc/cargo 1.100.0 installed |
| Linker | MSVC `link.exe` absent; installed `BrechtSanders.WinLibs.POSIX.UCRT` (MinGW-w64 gcc) via winget, switched to `rustup default stable-x86_64-pc-windows-gnu` | GNU-target toolchain compiles and links without admin rights or Visual Studio |
| Build | `cargo build --workspace` / `cargo build --release --workspace` | Compiles clean (0 errors, 0 warnings after cleanup) |
| Unit/parity tests | `cargo test --workspace` | **12/12 tests passed**, 0 failed |
| Benchmark | `cargo bench` (std::time only, no criterion — avoids any crates.io/network dependency) | Real numbers below |

### Parity test coverage (ported from Java's `KiteBinaryPacketDecoderTest.java` + added defensive cases)
- LTP packet decode
- QUOTE packet decode
- FULL packet + 10-level market depth decode
- INDEX_QUOTE with exchange timestamp
- Multi-packet single frame
- 1-byte heartbeat payload ignored
- Truncated packet frame ignored (not fabricated)
- Empty payload / zero declared packet count
- Unknown packet length skipped, not fabricated into a tick
- Zero-exchange-timestamp fallback to last-traded-timestamp
- Unsigned instrument-token round-trip for high-bit-set tokens

**Important caveat on "parity":** this is *not* an automated cross-language diff
harness that runs the JVM and the Rust binary on the same byte array and
compares output objects at runtime. It is the same deterministic fixture
construction and literal expected values from the Java test suite, re-asserted
independently in Rust. Both suites individually pass against the same
specification. A true automated parity harness (e.g., a shared JSON fixture file
consumed by both a Java test and a Rust test) is listed as remaining work.

## Benchmark — real, measured, single run, single machine

Both benchmarks decode the **identical synthetic FULL+depth packet** (largest/most
expensive Kite packet type, 184 bytes + 120-byte depth block), in frames of 100
packets, for 20,000 frames = 2,000,000 decoded packets, single-threaded.

| | Rust (`cargo bench`, release) | Java (JIT-warmed, 5,000-frame warmup then timed) |
|---|---|---|
| Total packets | 2,000,000 | 2,000,000 |
| Wall time | 0.079 s | 0.221 s |
| Throughput | **25,195,866 packets/sec** | **9,033,114 packets/sec** |
| Mean latency/packet | **39.7 ns** | **110.7 ns** |

Rust was ~2.8x faster than JIT-warmed Java on this specific single-threaded,
allocation-light decode microbenchmark, on this machine, in this one run.

**Honesty statement:** This is a `std::time::Instant` / `System.nanoTime()`
wall-clock measurement, not a statistically rigorous JMH/criterion benchmark
(no multiple forks, no percentile distribution, no warm-up-curve analysis for
Rust since it's AOT-compiled). It should be treated as a directional engineering
signal that the Rust port is at minimum competitive and likely faster for raw
decode CPU cost — not as a final, publishable performance claim. Re-running
under JMH (Java) and `criterion` (Rust) is recommended before using these
numbers in any external report.

Benchmark harness locations:
- Rust: `rust/kite-decoder/benches/decode_bench.rs` (run via `cargo bench`)
- Java: `rust/bench-java/DecodeBench.java` (scratch harness, not part of the Maven
  build; compiled/run manually against `target/classes` + the Maven dependency
  classpath — see commands below)

```powershell
# Rust
$env:PATH = "$env:USERPROFILE\.cargo\bin;<mingw64-bin-path>;$env:PATH"
cd rust; cargo test --workspace; cargo bench

# Java (requires `mvnw package -DskipTests` first)
mvnw dependency:build-classpath "-Dmdep.outputFile=target/cp.txt"
javac -cp target/classes -d rust/bench-java rust/bench-java/DecodeBench.java
java -cp "target/classes;rust/bench-java;$(Get-Content target/cp.txt -Raw)" DecodeBench
```

## Toolchain notes for reproducing on another machine

- `rustup toolchain install stable-x86_64-pc-windows-gnu` then
  `rustup default stable-x86_64-pc-windows-gnu` — avoids requiring Visual Studio
  Build Tools / `link.exe`, which were not present and would otherwise require
  an admin-level VS Build Tools install.
- MinGW-w64 GCC (for the linker `ld`) installed per-user via
  `winget install --id BrechtSanders.WinLibs.POSIX.UCRT -e`, no admin rights
  required.
- The crate has **zero external crates.io dependencies** by design — this keeps
  `cargo build` fully reproducible offline and keeps the decoder's correctness
  resting solely on its own byte-level logic.

## NOT done (explicitly, per the mandate's anti-fabrication rule)

- No Rust sidecar process, no Java↔Rust IPC/control-plane contract, no health
  checks, no process supervision, no restart/backpressure handling, no Kafka
  publishing from Rust. The decoder is a pure, in-process, offline-tested
  library only.
- No automated cross-language diff harness (see caveat above).
- No multi-provider decoder (by design — a future provider needs its own
  verified protocol spec and fixtures; this decoder must not be reused).
- No JMH/criterion-grade statistical benchmark.
- Kafka pipeline hardening, Apache Flink, Apache Iceberg/Parquet, object storage,
  and end-to-end/failure-injection testing from the same mandate are tracked
  separately and have **not** been started in this iteration.
