//! Duplicate detection, keyed per instrument. Bounded memory: tracks only the most
//! recent fingerprint per instrument token, plus a capacity-bounded eviction list so
//! the map cannot grow unboundedly if an enormous number of distinct instruments are
//! seen (per mandate: no unbounded in-memory structures).
//!
//! # Fingerprint redesign (mandate Section 6)
//!
//! The previous fingerprint was `(last_price_paise, exchange_timestamp_epoch_secs,
//! volume_traded)` only. This was dangerous: two genuinely different market states
//! (e.g. same LTP/volume but a changed bid/ask or depth quantity) hashed identically
//! and the second, legitimate update was silently discarded as a "duplicate".
//!
//! The fingerprint now covers every field that represents observable quote state:
//! price, traded quantity/average price, volume, buy/sell aggregate quantities, open
//! interest (current + day high/low), and the full five-level market depth on both
//! sides. Only an event whose *entire* observable state is byte-for-byte identical
//! to the immediately preceding event for that instrument is classified as a
//! duplicate. A change in any single field - however small - is never discarded.
//!
//! # Documented limitation
//!
//! Kite's FULL/QUOTE/LTP packets do not carry a provider-assigned sequence number or
//! stable per-event identifier. This deduplicator therefore cannot distinguish an
//! "exact retransmission of the same logical event" from "the market state
//! genuinely reverted to an identical snapshot one tick later" - both look the same
//! without a sequence number. This is a provider limitation, not an implementation
//! gap: when Kite (or any other provider) supplies a true sequence/event id, prefer
//! that as the primary duplicate signal and treat the full-state fingerprint below as
//! a secondary heuristic only.

use std::collections::{HashMap, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct DepthLevelFingerprint {
    quantity: i32,
    price_paise: i64,
    orders: i32,
}

impl From<&crate::canonical::CanonicalDepthLevel> for DepthLevelFingerprint {
    fn from(level: &crate::canonical::CanonicalDepthLevel) -> Self {
        DepthLevelFingerprint {
            quantity: level.quantity,
            price_paise: level.price_paise,
            orders: level.orders,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Fingerprint {
    last_price_paise: i64,
    last_traded_quantity: i32,
    average_traded_price_paise: i64,
    volume_traded: i64,
    total_buy_quantity: i32,
    total_sell_quantity: i32,
    open_interest: i64,
    open_interest_day_high: i64,
    open_interest_day_low: i64,
    exchange_timestamp_epoch_secs: Option<i64>,
    // `None` when the event carries no depth at all (different from "depth present
    // but empty levels", which would be `Some(vec![])`/zeroed levels).
    buy_levels: Option<Vec<DepthLevelFingerprint>>,
    sell_levels: Option<Vec<DepthLevelFingerprint>>,
}

impl Fingerprint {
    fn from_event(event: &crate::canonical::CanonicalEvent) -> Self {
        let (buy_levels, sell_levels) = match &event.depth {
            Some(depth) => (
                Some(depth.buy_levels.iter().map(DepthLevelFingerprint::from).collect()),
                Some(depth.sell_levels.iter().map(DepthLevelFingerprint::from).collect()),
            ),
            None => (None, None),
        };

        Fingerprint {
            last_price_paise: event.last_price_paise,
            last_traded_quantity: event.last_traded_quantity,
            average_traded_price_paise: event.average_traded_price_paise,
            volume_traded: event.volume_traded,
            total_buy_quantity: event.total_buy_quantity,
            total_sell_quantity: event.total_sell_quantity,
            open_interest: event.open_interest,
            open_interest_day_high: event.open_interest_day_high,
            open_interest_day_low: event.open_interest_day_low,
            exchange_timestamp_epoch_secs: event.exchange_timestamp_epoch_secs,
            buy_levels,
            sell_levels,
        }
    }
}

pub struct Deduplicator {
    capacity: usize,
    last_seen: HashMap<i64, Fingerprint>,
    eviction_order: VecDeque<i64>,
}

impl Deduplicator {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            last_seen: HashMap::with_capacity(capacity),
            eviction_order: VecDeque::with_capacity(capacity),
        }
    }

    /// Returns `true` only if this event's *entire* observable quote state (price,
    /// traded quantity/volume, buy/sell quantities, open interest, and full depth) is
    /// identical to the immediately preceding event for this instrument - i.e. an
    /// exact repeated/duplicate delivery, not merely a coincidentally-matching LTP.
    /// Any difference in any field, including depth-only changes, returns `false`.
    pub fn is_duplicate(&mut self, provider_token: i64, event: &crate::canonical::CanonicalEvent) -> bool {
        let fingerprint = Fingerprint::from_event(event);

        if let Some(existing) = self.last_seen.get(&provider_token) {
            if *existing == fingerprint {
                return true;
            }
        }

        if !self.last_seen.contains_key(&provider_token) {
            if self.last_seen.len() >= self.capacity {
                if let Some(oldest) = self.eviction_order.pop_front() {
                    self.last_seen.remove(&oldest);
                }
            }
            self.eviction_order.push_back(provider_token);
        }
        self.last_seen.insert(provider_token, fingerprint);
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::{CanonicalDepthLevel, CanonicalEvent, CanonicalMarketDepth};

    fn base_event() -> CanonicalEvent {
        CanonicalEvent {
            canonical_instrument_id: Some("NSE:TEST".to_string()),
            provider_id: "kite",
            provider_instrument_token: 1,
            event_type: "FULL",
            last_price_paise: 1_000_000,
            last_traded_quantity: 1,
            average_traded_price_paise: 1_000_000,
            volume_traded: 500,
            total_buy_quantity: 100,
            total_sell_quantity: 100,
            open_price_paise: 990_000,
            high_price_paise: 1_010_000,
            low_price_paise: 980_000,
            close_price_paise: 995_000,
            open_interest: 0,
            open_interest_day_high: 0,
            open_interest_day_low: 0,
            exchange_timestamp_epoch_secs: Some(1_767_000_000),
            depth: Some(CanonicalMarketDepth {
                buy_levels: vec![CanonicalDepthLevel { quantity: 10, price_paise: 999_000, orders: 1 }],
                sell_levels: vec![CanonicalDepthLevel { quantity: 10, price_paise: 1_001_000, orders: 1 }],
            }),
            ingress_nanos: 0,
            receive_timestamp_epoch_micros: 0,
            timestamp_provenance: "PROVIDER_EXCHANGE_TIMESTAMP",
            schema_version: 3,
        }
    }

    #[test]
    fn first_observation_is_not_a_duplicate() {
        let mut dedup = Deduplicator::new(16);
        assert!(!dedup.is_duplicate(1, &base_event()));
    }

    #[test]
    fn exact_identical_repeat_is_a_duplicate() {
        let mut dedup = Deduplicator::new(16);
        let event = base_event();
        assert!(!dedup.is_duplicate(1, &event));
        assert!(dedup.is_duplicate(1, &event));
    }

    #[test]
    fn changed_price_is_not_a_duplicate() {
        let mut dedup = Deduplicator::new(16);
        let first = base_event();
        let mut second = base_event();
        second.last_price_paise = 1_000_001;
        assert!(!dedup.is_duplicate(1, &first));
        assert!(!dedup.is_duplicate(1, &second));
    }

    #[test]
    fn same_ltp_same_volume_but_changed_bid_is_not_a_duplicate() {
        // This is exactly the mandate's motivating example: identical LTP and
        // volume, but a genuinely different bid must never be dropped.
        let mut dedup = Deduplicator::new(16);
        let first = base_event();
        let mut second = base_event();
        second.depth.as_mut().unwrap().buy_levels[0].price_paise = 999_500;
        assert!(!dedup.is_duplicate(1, &first));
        assert!(!dedup.is_duplicate(1, &second));
    }

    #[test]
    fn same_ltp_but_changed_ask_is_not_a_duplicate() {
        let mut dedup = Deduplicator::new(16);
        let first = base_event();
        let mut second = base_event();
        second.depth.as_mut().unwrap().sell_levels[0].price_paise = 1_001_500;
        assert!(!dedup.is_duplicate(1, &first));
        assert!(!dedup.is_duplicate(1, &second));
    }

    #[test]
    fn same_ltp_but_changed_depth_quantity_is_not_a_duplicate() {
        let mut dedup = Deduplicator::new(16);
        let first = base_event();
        let mut second = base_event();
        second.depth.as_mut().unwrap().buy_levels[0].quantity = 999;
        assert!(!dedup.is_duplicate(1, &first));
        assert!(!dedup.is_duplicate(1, &second));
    }

    #[test]
    fn same_timestamp_different_volume_is_not_a_duplicate() {
        let mut dedup = Deduplicator::new(16);
        let first = base_event();
        let mut second = base_event();
        second.volume_traded = 600; // same exchange_timestamp_epoch_secs as `first`
        assert!(!dedup.is_duplicate(1, &first));
        assert!(!dedup.is_duplicate(1, &second));
    }

    #[test]
    fn changed_open_interest_is_not_a_duplicate() {
        let mut dedup = Deduplicator::new(16);
        let first = base_event();
        let mut second = base_event();
        second.open_interest = 123;
        assert!(!dedup.is_duplicate(1, &first));
        assert!(!dedup.is_duplicate(1, &second));
    }

    #[test]
    fn missing_depth_vs_present_depth_is_not_a_duplicate() {
        let mut dedup = Deduplicator::new(16);
        let mut first = base_event();
        first.depth = None;
        let second = base_event(); // has depth
        assert!(!dedup.is_duplicate(1, &first));
        assert!(!dedup.is_duplicate(1, &second));
    }

    #[test]
    fn different_instruments_are_tracked_independently() {
        let mut dedup = Deduplicator::new(16);
        let event = base_event();
        assert!(!dedup.is_duplicate(1, &event));
        assert!(!dedup.is_duplicate(2, &event));
    }

    #[test]
    fn duplicate_after_simulated_restart_is_treated_as_new_since_state_is_cleared() {
        // Documents the limitation explicitly: a fresh Deduplicator (as created after
        // process restart, since dedup state is in-memory only) has no memory of
        // pre-restart events, so an exact repeat immediately after restart is NOT
        // caught here - recovery/replay-level idempotency must be handled downstream
        // (e.g. Kafka idempotent producer / consumer dedup), not by this component.
        let event = base_event();
        let mut dedup_before_restart = Deduplicator::new(16);
        assert!(!dedup_before_restart.is_duplicate(1, &event));
        assert!(dedup_before_restart.is_duplicate(1, &event));

        let mut dedup_after_restart = Deduplicator::new(16);
        assert!(!dedup_after_restart.is_duplicate(1, &event));
    }

    #[test]
    fn capacity_eviction_bounds_memory() {
        let mut dedup = Deduplicator::new(2);
        let event = base_event();
        dedup.is_duplicate(1, &event);
        dedup.is_duplicate(2, &event);
        dedup.is_duplicate(3, &event); // evicts token 1
        assert_eq!(dedup.last_seen.len(), 2);
        assert!(!dedup.last_seen.contains_key(&1));
    }
}
