pub mod canonical;
pub mod dedup;
pub mod kafka_publisher;
pub mod mapping;
pub mod metrics;
pub mod pipeline;
pub mod spool;
pub mod validation;

pub use canonical::CanonicalEvent;
pub use pipeline::{Outcome, Pipeline};
