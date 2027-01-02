//! Safe watermark computation for storage reclaim.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::config::{retain_seq_margin, RetentionPolicy};
use super::hook::RetentionHook;
use super::partition::{subscriptions_for_partition, SubscriptionPartition};
use crate::checkpoint::CheckpointCoalescer;
use crate::delivery::DlqSink;
use crate::error::Result;
use crate::storage::StoragePort;

/// Minimum seq pins combined into a checkpoint-style safe watermark.
pub fn min_seq_pins(pins: impl IntoIterator<Item = Option<i64>>) -> Option<i64> {
    pins.into_iter().flatten().filter(|&s| s > 0).min()
}

/// Apply retain margin to a checkpoint high-water seq.
#[must_use]
pub fn truncate_bound_from_checkpoint(safe_seq: i64) -> i64 {
    (safe_seq - retain_seq_margin()).max(0)
}

/// Merge the checkpoint bound with the max-age keep-from seq; the larger bound wins.
///
/// Returns the exclusive `seq` bound to pass to [`StoragePort::truncate_before`] (`0` when there
/// is nothing to truncate). The checkpoint side applies the retain margin through
/// [`truncate_bound_from_checkpoint`] and [`truncate_before_arg`]. The max-age side is used as is:
/// `ttl_keep_from` is the first seq young enough to keep, so every event below it goes.
///
/// Because the larger bound wins, the max age can cut ahead of a durable subscriber that is
/// further behind than the max age.
#[must_use]
pub fn merge_truncate_bound(checkpoint_safe: Option<i64>, ttl_keep_from: Option<i64>) -> i64 {
    let checkpoint_bound = checkpoint_safe
        .map(truncate_bound_from_checkpoint)
        .filter(|&floor| floor > 0)
        .map_or(0, truncate_before_arg);
    checkpoint_bound.max(ttl_keep_from.unwrap_or(0).max(0))
}

/// Seq argument for [`StoragePort::truncate_before`] given a merged truncate floor.
#[must_use]
pub fn truncate_before_arg(truncate_floor: i64) -> i64 {
    truncate_floor.saturating_add(retain_seq_margin())
}

/// Inputs for watermark computation on one partition.
pub struct WatermarkContext<'a> {
    /// Storage port for durable checkpoint loads and truncate.
    pub port: &'a Arc<dyn StoragePort>,
    /// Pending coalesced checkpoint high-water marks.
    pub coalescer: &'a CheckpointCoalescer,
    /// DLQ sink for optional min-seq pins.
    pub dlq: &'a DlqSink,
    /// Retention policy (TTL, pin flags).
    pub policy: &'a RetentionPolicy,
    /// Optional host retention hook.
    pub hook: Option<&'a dyn RetentionHook>,
    /// Known durable subscriptions for this reclaim pass.
    pub subscriptions: &'a [SubscriptionPartition],
}

/// Watermarks for one partition, as computed by [`compute_watermarks`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watermarks {
    /// Lowest pin across checkpoints, pending checkpoints, delivery, DLQ and hook pins; `None`
    /// when the partition has no durable or pending checkpoint.
    pub checkpoint_safe: Option<i64>,
    /// First seq newer than the max age (`head + 1` when every event is older).
    pub ttl_keep_from: Option<i64>,
    /// Lowest pin the max age must never pass (DLQ and hook floors).
    pub hard_floor: Option<i64>,
}

/// Compute checkpoint pins, hard pins and the max-age keep-from seq for one partition.
pub async fn compute_watermarks(
    ctx: &WatermarkContext<'_>,
    topic: &str,
    topic_key: Option<&str>,
) -> Result<Watermarks> {
    let mut pins: Vec<Option<i64>> = Vec::new();

    for sub in subscriptions_for_partition(ctx.subscriptions, topic, topic_key) {
        let cp = ctx
            .port
            .load_checkpoint(&sub.subscription_name, topic, topic_key)
            .await?;
        pins.push(cp.filter(|&s| s > 0));
    }

    pins.push(
        ctx.coalescer
            .pending_min_seq(topic, topic_key)
            .await
            .filter(|&s| s > 0),
    );

    let mut hard_pins: Vec<Option<i64>> = Vec::new();
    if ctx.policy.pin_dlq {
        hard_pins.push(ctx.dlq.min_seq_for(topic, topic_key).filter(|&s| s > 0));
    }
    if let Some(h) = ctx.hook {
        hard_pins.push(h.retain_floor_seq(topic, topic_key).filter(|&s| s > 0));
    }

    let hard_floor = min_seq_pins(hard_pins.iter().copied());
    // Only a durable or pending checkpoint makes a partition reclaimable by seq. A delivery pin is
    // a live reader's position, and DLQ and hook pins are floors: they lower the bound but never
    // set one on their own (a group member replaying from the start has no checkpoint).
    let has_checkpoint = pins.iter().any(Option::is_some);
    pins.push(ctx.port.delivery_seq_pin(topic, topic_key).await);
    let checkpoint_safe = if has_checkpoint {
        min_seq_pins(pins.into_iter().chain(hard_pins))
    } else {
        None
    };

    let ttl_keep_from = match ctx.policy.max_age_secs {
        Some(max_age) => ttl_keep_from_seq(ctx.port.as_ref(), topic, topic_key, max_age).await?,
        None => None,
    };

    Ok(Watermarks {
        checkpoint_safe,
        ttl_keep_from,
        hard_floor,
    })
}

/// First seq to keep under the max age: the oldest event created at or after the cutoff, or
/// `head + 1` when every stored event is older. `None` when the partition has no head seq.
async fn ttl_keep_from_seq(
    port: &dyn StoragePort,
    topic: &str,
    topic_key: Option<&str>,
    max_age_secs: u64,
) -> Result<Option<i64>> {
    let max_age = chrono::Duration::from_std(Duration::from_secs(max_age_secs))
        .unwrap_or(chrono::Duration::MAX);
    let cutoff = Utc::now()
        .checked_sub_signed(max_age)
        .unwrap_or(DateTime::<Utc>::MIN_UTC);
    if let Some(seq) = port.first_seq_at_or_after(topic, topic_key, cutoff).await? {
        return Ok(Some(seq));
    }
    Ok(port
        .head_seq(topic, topic_key)
        .await?
        .map(|head| head.saturating_add(1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn min_seq_pins_ignores_none_and_zero() {
        assert_eq!(min_seq_pins([Some(10), None, Some(3)]), Some(3));
        assert_eq!(min_seq_pins([Some(0), Some(4)]), Some(4));
    }

    #[test]
    fn merge_truncate_bound_keeps_ttl_exact_and_larger_wins() {
        std::env::set_var("PHOTON_TRANSPORT_RETAIN_SEQ", "5");
        // Max age only: the keep-from seq is the bound, with no margin added.
        assert_eq!(merge_truncate_bound(None, Some(2)), 2);
        // Checkpoint only: floor (15 - 5) plus the margin back.
        assert_eq!(merge_truncate_bound(Some(15), None), 15);
        // Checkpoint below the margin: nothing to truncate.
        assert_eq!(merge_truncate_bound(Some(3), None), 0);
        // Larger bound wins either way.
        assert_eq!(merge_truncate_bound(Some(15), Some(40)), 40);
        assert_eq!(merge_truncate_bound(Some(15), Some(4)), 15);
        assert_eq!(merge_truncate_bound(None, None), 0);
    }

    #[test]
    fn truncate_bound_from_checkpoint_applies_margin() {
        std::env::set_var("PHOTON_TRANSPORT_RETAIN_SEQ", "5");
        assert_eq!(truncate_bound_from_checkpoint(10), 5);
    }
}
