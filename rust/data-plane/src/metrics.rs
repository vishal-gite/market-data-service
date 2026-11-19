//! Atomic pipeline counters, exposed for metrics/benchmark reporting. All counters are
//! monotonically increasing `u64` atomics (single-process, single-run accounting —
//! real production metrics export, e.g. Prometheus, is not implemented here).

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct PipelineMetrics {
    pub packets_decoded: AtomicU64,
    pub events_normalized: AtomicU64,
    pub events_rejected_unmapped: AtomicU64,
    pub events_rejected_invalid: AtomicU64,
    pub events_duplicate: AtomicU64,
    pub events_published: AtomicU64,
    pub publish_errors: AtomicU64,
}

impl PipelineMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> PipelineMetricsSnapshot {
        PipelineMetricsSnapshot {
            packets_decoded: self.packets_decoded.load(Ordering::Relaxed),
            events_normalized: self.events_normalized.load(Ordering::Relaxed),
            events_rejected_unmapped: self.events_rejected_unmapped.load(Ordering::Relaxed),
            events_rejected_invalid: self.events_rejected_invalid.load(Ordering::Relaxed),
            events_duplicate: self.events_duplicate.load(Ordering::Relaxed),
            events_published: self.events_published.load(Ordering::Relaxed),
            publish_errors: self.publish_errors.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PipelineMetricsSnapshot {
    pub packets_decoded: u64,
    pub events_normalized: u64,
    pub events_rejected_unmapped: u64,
    pub events_rejected_invalid: u64,
    pub events_duplicate: u64,
    pub events_published: u64,
    pub publish_errors: u64,
}
