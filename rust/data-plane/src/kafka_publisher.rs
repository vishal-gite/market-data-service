//! Real Kafka publishing from Rust using the pure-Rust `kafka` crate (no librdkafka/C
//! dependency — chosen because the local toolchain has no MSVC Build Tools installed,
//! only the MinGW linker). This talks to an actual running Kafka broker; there is no
//! mock/fake mode in this module.
//!
//! Phase 3 (Kafka production reliability) changes:
//! - `RequiredAcks::All` (was `One`) so a publish is only acknowledged once every
//!   in-sync replica has the record, matching the durability bar already set by the
//!   Java producer (`acks=all`, see `KafkaProducerConfig.java`). The `kafka` crate has
//!   no idempotent-producer support (no producer ID / sequence numbers), so exactly-once
//!   / duplicate-free delivery is NOT claimed here — only at-least-once with no
//!   silent loss on the happy path.
//! - `Compression::SNAPPY` to reduce network overhead, matching the Java producer's
//!   `compression-type: snappy`.
//! - Bounded retry with linear backoff on transient send failures, since the `kafka`
//!   crate does not retry internally.
//! - On exhausted retries, the event is spooled to local disk (see `spool`) instead of
//!   being silently dropped, closing the gap where `publish_errors` was previously
//!   just a counter with no durable record of the lost event.

use crate::canonical::CanonicalEvent;
use crate::spool::DiskSpool;
use kafka::client::{Compression, RequiredAcks};
use kafka::producer::{Producer, Record};
use std::io;
use std::thread;
use std::time::Duration;

const MAX_SEND_ATTEMPTS: u32 = 3;
const RETRY_BACKOFF: Duration = Duration::from_millis(100);

pub struct KafkaEventPublisher {
    producer: Producer,
    topic: String,
    spool: DiskSpool,
}

#[derive(Debug)]
pub enum PublishError {
    Serialization(serde_json::Error),
    /// All retry attempts failed and the event was successfully spooled to disk
    /// instead of being lost; the wrapped error is the last Kafka error observed.
    SpooledAfterRetriesExhausted(kafka::Error),
    /// All retry attempts failed AND the disk spool write itself failed. This is the
    /// only case in which an accepted event can still be lost; it is reported
    /// distinctly so callers can treat it as a more severe incident.
    SpoolWriteFailed { kafka: kafka::Error, spool: std::io::Error },
}

impl KafkaEventPublisher {
    /// Connects to the given broker list (e.g. `["localhost:9092".to_string()]`).
    pub fn connect(brokers: Vec<String>, topic: impl Into<String>) -> Result<Self, kafka::Error> {
        Self::connect_with_spool_dir(brokers, topic, DiskSpool::default_directory())
    }

    /// Same as `connect`, but with an explicit spool directory (used by tests to avoid
    /// writing to the shared default location).
    pub fn connect_with_spool_dir(
        brokers: Vec<String>,
        topic: impl Into<String>,
        spool_dir: impl Into<std::path::PathBuf>,
    ) -> Result<Self, kafka::Error> {
        let producer = Producer::from_hosts(brokers)
            .with_ack_timeout(Duration::from_secs(5))
            .with_required_acks(RequiredAcks::All)
            .with_compression(Compression::SNAPPY)
            .create()?;
        Ok(Self {
            producer,
            topic: topic.into(),
            spool: DiskSpool::new(spool_dir.into()),
        })
    }

    /// Publishes one canonical event as JSON, keyed by the resolved canonical
    /// instrument ID (never the provider-specific token — see the S1 mapping-accuracy
    /// mandate and `validation::validate`, which already rejects any event reaching
    /// this method with `canonical_instrument_id = None`). This preserves consistent
    /// per-instrument partition routing with the Java publishers, which now key on the
    /// same canonical ID via `PartitionKeyResolver`.
    ///
    /// On transient Kafka failures this retries up to `MAX_SEND_ATTEMPTS` times with a
    /// linear backoff, then spools the event to local disk rather than dropping it
    /// silently. The event is never discarded without either a successful publish or a
    /// durable spool write.
    pub fn publish(&mut self, event: &CanonicalEvent) -> Result<(), PublishError> {
        let payload = serde_json::to_vec(event).map_err(PublishError::Serialization)?;
        let key = event
            .canonical_instrument_id
            .as_deref()
            .unwrap_or_else(|| {
                // Defense in depth only: validation already rejects unmapped events
                // before they reach the publisher, so this branch should be
                // unreachable in production, but a hot-path panic is worse than a
                // conservative token-keyed fallback.
                "UNMAPPED"
            })
            .to_string();

        let mut last_err = None;
        for attempt in 1..=MAX_SEND_ATTEMPTS {
            let record = Record::from_key_value(self.topic.as_str(), key.as_bytes(), payload.as_slice());
            match self.producer.send(&record) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    last_err = Some(e);
                    if attempt < MAX_SEND_ATTEMPTS {
                        thread::sleep(RETRY_BACKOFF * attempt);
                    }
                }
            }
        }

        let kafka_err = last_err.expect("loop always sets last_err after a failed attempt");
        match self.spool.append(&self.topic, &key, &payload) {
            Ok(()) => Err(PublishError::SpooledAfterRetriesExhausted(kafka_err)),
            Err(io_err) => Err(PublishError::SpoolWriteFailed { kafka: kafka_err, spool: io_err }),
        }
    }

    /// D2: republishes every record left on disk by a previous `publish()` failure.
    /// Each record is sent to its originally-recorded topic/key (not necessarily
    /// `self.topic`, though in current usage they are always the same) with the same
    /// bounded retry used by the live path. A record is reported to `DiskSpool::replay`
    /// as acknowledged only once the broker send genuinely succeeds -- see
    /// `spool::DiskSpool::replay` for the exact no-premature-delete guarantee this
    /// relies on. Stops at the first record that still cannot be published (Kafka
    /// presumed still unreachable), leaving it and everything after it on disk for the
    /// next call. Intended to be invoked periodically (e.g. on a timer) or once at
    /// startup/reconnect, never concurrently with another `replay_spool()` call on the
    /// same spool directory.
    pub fn replay_spool(&mut self) -> io::Result<crate::spool::ReplayStats> {
        let producer = &mut self.producer;
        self.spool.replay(|record| {
            for attempt in 1..=MAX_SEND_ATTEMPTS {
                let send_record = Record::from_key_value(
                    record.topic.as_str(),
                    record.key.as_bytes(),
                    record.payload.as_slice(),
                );
                if producer.send(&send_record).is_ok() {
                    return true;
                }
                if attempt < MAX_SEND_ATTEMPTS {
                    thread::sleep(RETRY_BACKOFF * attempt);
                }
            }
            false
        })
    }
}
