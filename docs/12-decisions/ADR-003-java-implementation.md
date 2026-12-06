# ADR-003: Java/Spring Boot as the Primary Implementation Language

## Context
Low-latency, high-throughput financial market-data processing could in
principle be implemented in C++, Rust, or Java/JVM. The platform originally
explored a Rust sidecar for the decode-critical path.

## Decision
Implement the service primarily in Java 21 / Spring Boot, with a standalone
Rust decoder library built but **not integrated** as a running sidecar
process. All production live-path decoding runs in the JVM today.

## Rationale (inferred from `docs/archive/S1_RUST_DATA_PLANE.md`)
- Spring Boot's ecosystem (Kafka clients, JDBC, scheduling, Micrometer,
  Flyway) accelerated building the broader system (persistence, Kafka
  reliability, REST APIs) faster than a polyglot split would have.
- The Rust decoder was built to validate that a lower-latency decode path was
  *feasible*, without committing to a full sidecar integration (IPC protocol,
  lifecycle management, deployment complexity) before it was clearly needed.

## Consequences
- No measured latency comparison between the JVM decoder and the Rust
  library exists in this repository — the decision to defer sidecar
  integration was not backed by a throughput/latency benchmark showing the
  JVM path insufficient.
- See ADR-009 for the sidecar-deferral decision specifically.

## Status
Accepted (de facto — this is the implemented state), not formally revisited.
