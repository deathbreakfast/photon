//! Retention policy and environment configuration.

use super::partition::SubscriptionPartition;

/// Host-configurable retention policy (env defaults + optional overrides).
///
/// # Example
///
/// ```
/// use photon_backend::RetentionPolicy;
///
/// let policy = RetentionPolicy {
///     max_age_secs: Some(3600),
///     ..RetentionPolicy::default()
/// };
/// assert_eq!(policy.max_age_secs, Some(3600));
/// ```
#[derive(Debug, Clone)]
pub struct RetentionPolicy {
    /// Drop events older than this many seconds when set (`PHOTON_TRANSPORT_MAX_AGE_SECS`,
    /// default 24 hours). `None` keeps sequence-only retention.
    ///
    /// The max age can delete events a durable subscriber has not read yet when that subscriber
    /// is further behind than the max age. DLQ pins and [`RetentionHook`](crate::RetentionHook)
    /// floors still hold.
    pub max_age_secs: Option<u64>,
    /// Pin reclaim floor at min DLQ seq per partition (`PHOTON_RETENTION_PIN_DLQ`, default true).
    pub pin_dlq: bool,
    /// Background sweep interval in ms; `0` disables automatic sweeps (`PHOTON_RETENTION_SWEEP_MS`).
    pub sweep_interval_ms: u64,
    /// Durable subscriptions not discoverable via [`HandlerRegistry`](crate::HandlerRegistry).
    pub extra_subscriptions: Vec<SubscriptionPartition>,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            max_age_secs: retention_max_age_secs(),
            pin_dlq: retention_pin_dlq(),
            sweep_interval_ms: retention_sweep_ms(),
            extra_subscriptions: Vec::new(),
        }
    }
}

/// Default max age when `PHOTON_TRANSPORT_MAX_AGE_SECS` is unset: 24 hours.
pub const DEFAULT_MAX_AGE_SECS: u64 = 86_400;

/// Max age from `PHOTON_TRANSPORT_MAX_AGE_SECS`: unset or unparsable = 24 hours, `0` = off
/// (sequence-only retention).
///
/// See the retention section in [`photon::config`](https://docs.rs/uf-photon/latest/photon/config/index.html).
#[must_use]
pub fn retention_max_age_secs() -> Option<u64> {
    let secs = std::env::var("PHOTON_TRANSPORT_MAX_AGE_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MAX_AGE_SECS);
    (secs > 0).then_some(secs)
}

/// Whether DLQ min-seq pins reclaim (`PHOTON_RETENTION_PIN_DLQ`, default true).
///
/// See the retention section in [`photon::config`](https://docs.rs/uf-photon/latest/photon/config/index.html).
#[must_use]
pub fn retention_pin_dlq() -> bool {
    std::env::var("PHOTON_RETENTION_PIN_DLQ")
        .ok()
        .is_none_or(|s| !matches!(s.as_str(), "0" | "false" | "off"))
}

/// Default seq margin below checkpoint high-water for reclaim (`PHOTON_TRANSPORT_RETAIN_SEQ`, default 5).
///
/// See the transport section in [`photon::config`](https://docs.rs/uf-photon/latest/photon/config/index.html).
#[must_use]
pub fn retain_seq_margin() -> i64 {
    std::env::var("PHOTON_TRANSPORT_RETAIN_SEQ")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5)
        .max(0)
}

/// Default 30s; `0` = manual [`RetentionReclaimer::sweep_all`](crate::RetentionReclaimer::sweep_all) only.
///
/// See the retention section in [`photon::config`](https://docs.rs/uf-photon/latest/photon/config/index.html).
#[must_use]
pub fn retention_sweep_ms() -> u64 {
    std::env::var("PHOTON_RETENTION_SWEEP_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(30_000)
}

#[cfg(test)]
mod tests {
    use serial_test::serial;

    use super::*;

    const VAR: &str = "PHOTON_TRANSPORT_MAX_AGE_SECS";

    #[test]
    #[serial]
    fn max_age_defaults_to_a_day_and_zero_turns_it_off() {
        std::env::remove_var(VAR);
        assert_eq!(retention_max_age_secs(), Some(DEFAULT_MAX_AGE_SECS));

        std::env::set_var(VAR, "0");
        assert_eq!(retention_max_age_secs(), None);

        std::env::set_var(VAR, "3600");
        assert_eq!(retention_max_age_secs(), Some(3600));

        std::env::set_var(VAR, "not-a-number");
        assert_eq!(retention_max_age_secs(), Some(DEFAULT_MAX_AGE_SECS));

        std::env::remove_var(VAR);
    }
}
