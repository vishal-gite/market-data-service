# ADR-009: Rust Sidecar Decoder Deferred / Not Integrated

## Context
A standalone Rust library for Kite binary tick decoding was built and
verified in isolation, intended as a potential low-latency decode path via a
sidecar process alongside the JVM application.

## Decision
The Rust decoder library exists and is verified standalone, but **sidecar
process integration was never built**. No IPC protocol, process lifecycle
management, or deployment packaging for a running Rust sidecar exists. The
production live-ingestion pipeline runs entirely in the JVM today.

## Rationale (inferred)
- No measured latency/throughput deficit in the JVM decode path was
  documented that would justify the added operational complexity (a second
  runtime, IPC protocol, process supervision) of a sidecar.
- Building the library first allowed validating Rust-side decode feasibility
  without committing to the full integration cost up front.

## Consequences
- This is tracked as technical debt
  ([`../11-knowledge-base/TECHNICAL_DEBT.md`](../11-knowledge-base/TECHNICAL_DEBT.md)
  TD-01), not a defect — the JVM path is the real, supported production path.
- Any documentation or diagram showing a Rust sidecar in the live pipeline
  must be labeled **target/proposed**, never current production architecture.
- Before reviving this work, establish a measured latency/throughput
  baseline showing the JVM path is actually insufficient — do not resume
  sidecar integration on assumption alone.

## Status
Deferred. See `docs/archive/S1_RUST_DATA_PLANE.md` for the original
feasibility findings.
