//! Object-safe storage port for publish, subscribe, checkpoints, and optional retention.
//!
//! **Application authors** usually select a built-in adapter (`mem`, `sqlite`, `nats`, `kafka`, `fluvio`)
//! via [`PhotonBuilder::storage_port`](https://docs.rs/uf-photon/latest/photon/struct.PhotonBuilder.html#method.storage_port)
//! — you rarely implement this trait directly.
//! **Adapter authors** implement [`StoragePort`] in a storage crate and wire it at boot.
//!
//! Reference in-process implementation: [`InProcStoragePort`]. Runnable host example:
//! `cargo run -p uf-photon --example embedded_mem --features runtime,mem`.
//!
//! Getting started: [Embedded](https://docs.rs/uf-photon/latest/photon/#embedded-one-binary),
//! [Brokered](https://docs.rs/uf-photon/latest/photon/#brokered-publisher--worker-binaries).
//!
//! See also: [`crate::checkpoint`], [`crate::retention`], [`crate::backend`].

use std::pin::Pin;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::Stream;
use serde_json::Value;

use super::query::ListEventsQuery;
use crate::backend::{SubscriptionControl, SubscriptionPause};
use crate::error::{PhotonError, Result};
use crate::models::Event;
use crate::retention::TopicPartition;

/// Capabilities advertised by a storage port (surfaced via [`crate::backend::GenericPhotonBackend`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)] // independent feature flags, not a state machine
pub struct StorageCapabilities {
    /// Whether [`StoragePort::get_event`] is supported.
    pub supports_get_event: bool,
    /// Whether [`StoragePort::list_events`] (and the [`StoragePort::list_by_topic`] /
    /// [`StoragePort::list_recent`] wrappers) are supported, time-range filters included.
    pub supports_list_events: bool,
    /// Whether [`StoragePort::count_events`] returns exact counts.
    pub supports_count_events: bool,
    /// Maximum replay window for bounded retention adapters.
    pub max_replay_window: Option<Duration>,
    /// Stable telemetry / bench label (`mem`, `nats`, …).
    pub telemetry_label: &'static str,
    /// Whether [`StoragePort::get_subscription_control`] / [`StoragePort::set_subscription_pause`]
    /// and [`StoragePort::reset_checkpoint`] are supported (pause, resume and replay).
    pub supports_subscription_control: bool,
}

impl StorageCapabilities {
    /// In-process embedded tier defaults.
    #[must_use]
    pub const fn mem() -> Self {
        Self {
            supports_get_event: true,
            supports_list_events: true,
            supports_count_events: true,
            max_replay_window: None,
            telemetry_label: "mem",
            supports_subscription_control: true,
        }
    }

    /// Embedded `SQLite` tier defaults.
    #[must_use]
    pub const fn sqlite() -> Self {
        Self {
            supports_get_event: true,
            supports_list_events: true,
            supports_count_events: true,
            max_replay_window: None,
            telemetry_label: "sqlite",
            supports_subscription_control: true,
        }
    }

    /// Broker tier defaults (~15 min replay window).
    #[must_use]
    pub const fn broker(label: &'static str) -> Self {
        Self {
            supports_get_event: false,
            supports_list_events: false,
            supports_count_events: false,
            max_replay_window: Some(Duration::from_mins(15)),
            telemetry_label: label,
            supports_subscription_control: false,
        }
    }
}

/// Storage adapter contract — append, subscribe, checkpoints, and optional retention.
///
/// Each method documents its behavior under **Contract**. Built-in implementations:
///
/// | Adapter | Type | Crate |
/// |---------|------|-------|
/// | In-process | [`InProcStoragePort`](super::InProcStoragePort) | `photon-backend` (`mem`) |
/// | `SQLite` | `SqliteStoragePort` | `photon-backend-sqlite` |
/// | NATS `JetStream` | `NatsStoragePort` | `photon-backend-nats` |
/// | Kafka | `KafkaStoragePort` | `photon-backend-kafka` |
/// | Fluvio | `FluvioStoragePort` | `photon-backend-fluvio` |
///
/// # Example (use a built-in port)
///
/// ```rust,no_run
/// use std::sync::Arc;
///
/// use photon_backend::{InProcStoragePort, StoragePort, TransportCrypto};
///
/// # fn main() -> photon_backend::Result<()> {
/// let port: Arc<dyn StoragePort> = Arc::new(InProcStoragePort::new(
///     TransportCrypto::from_env()?,
/// ));
/// let _caps = port.capabilities();
/// # Ok(())
/// # }
/// ```
///
/// Install at boot via the public crate [`PhotonBuilder`](https://docs.rs/uf-photon/latest/photon/struct.PhotonBuilder.html).
/// Host walkthrough: [Integrating the host](https://docs.rs/uf-photon/latest/photon/#integrating-the-host).
#[async_trait]
pub trait StoragePort: Send + Sync {
    /// Adapter capabilities for contract tests and telemetry.
    fn capabilities(&self) -> StorageCapabilities;

    /// Append one event to a topic partition.
    ///
    /// # Contract
    ///
    /// - Assigns a monotonically increasing `seq` per `(topic_name, topic_key)` partition.
    /// - Persists a sealed envelope; actor and payload plaintext must not be written to storage or
    ///   broker records.
    /// - Returns a decrypted [`Event`] including stable `event_id`, suitable for API callers and
    ///   live fanout.
    async fn append(
        &self,
        topic_name: &str,
        topic_key: Option<&str>,
        actor_json: Value,
        payload_json: Value,
    ) -> Result<Event>;

    /// Stream events for a topic partition, optionally replaying after `after_seq`.
    ///
    /// # Contract
    ///
    /// - When `after_seq` is set, only events with `seq > after_seq` are yielded.
    /// - When `topic_key_filter` is set, only matching partition keys are delivered.
    /// - The stream runs until dropped or an error; live adapters may block for new events.
    fn subscribe(
        &self,
        topic_name: String,
        topic_key_filter: Option<String>,
        after_seq: Option<i64>,
    ) -> Pin<Box<dyn Stream<Item = Result<Event>> + Send>>;

    /// Point lookup by event id (optional — see [`StorageCapabilities::supports_get_event`]).
    ///
    /// # Contract
    ///
    /// - Returns `None` when the id is unknown or the event was truncated by retention.
    async fn get_event(&self, event_id: &str) -> Result<Option<Event>>;

    /// Bounded, filtered page of events (ops browse).
    ///
    /// # Contract
    ///
    /// - When `supports_list_events` is false, returns an empty vec (brokers). The default
    ///   implementation does that.
    /// - Applies every filter, the order and the paging rule documented on [`ListEventsQuery`].
    /// - Returned events are decrypted like [`Self::get_event`].
    async fn list_events(&self, query: &ListEventsQuery) -> Result<Vec<Event>> {
        let _ = query;
        Ok(Vec::new())
    }

    /// Bounded page of events for one topic (ops browse).
    ///
    /// # Contract
    ///
    /// - When `supports_list_events` is false, returns an empty vec (brokers).
    /// - When `after_seq` is set, only events with `seq > after_seq` are included.
    /// - When `topic_key` is set, only that partition is included.
    /// - Results are ordered by `seq` ascending and capped at `limit` (zero → empty).
    /// - Returned events are decrypted like [`Self::get_event`].
    /// - Default implementation calls [`Self::list_events`].
    async fn list_by_topic(
        &self,
        topic_name: &str,
        topic_key: Option<&str>,
        after_seq: Option<i64>,
        limit: usize,
    ) -> Result<Vec<Event>> {
        self.list_events(&ListEventsQuery {
            topic: Some(topic_name.to_owned()),
            key: topic_key.map(str::to_owned),
            after_seq,
            limit,
            ..ListEventsQuery::default()
        })
        .await
    }

    /// Bounded cross-topic page of newest events (ops browse).
    ///
    /// # Contract
    ///
    /// - When `supports_list_events` is false, returns an empty vec (brokers).
    /// - Ordered by `created_at` descending, capped at `limit` (zero → empty).
    /// - Returned events are decrypted like [`Self::get_event`].
    /// - Default implementation calls [`Self::list_events`].
    async fn list_recent(&self, limit: usize) -> Result<Vec<Event>> {
        self.list_events(&ListEventsQuery {
            newest_first: true,
            limit,
            ..ListEventsQuery::default()
        })
        .await
    }

    /// Count events, optionally for one topic, one partition key and since a time.
    ///
    /// # Contract
    ///
    /// - `topic_name: None` counts across all topics; `topic_key` matches exactly when set.
    /// - `since` keeps events with `created_at >= since`.
    /// - Returns `Ok(None)` when the adapter cannot count (`supports_count_events` is false).
    ///   The default implementation does that.
    async fn count_events(
        &self,
        topic_name: Option<&str>,
        topic_key: Option<&str>,
        since: Option<DateTime<Utc>>,
    ) -> Result<Option<u64>> {
        let _ = (topic_name, topic_key, since);
        Ok(None)
    }

    /// Load durable subscription high-water seq.
    ///
    /// # Contract
    ///
    /// - Returns `None` when no checkpoint exists (caller chooses replay start policy).
    async fn load_checkpoint(
        &self,
        subscription_name: &str,
        topic_name: &str,
        topic_key: Option<&str>,
    ) -> Result<Option<i64>>;

    /// Persist durable subscription high-water seq.
    ///
    /// # Contract
    ///
    /// - Stored `last_seq` is monotonic per subscription partition: a regressive commit must not
    ///   lower an existing checkpoint.
    async fn commit_checkpoint(
        &self,
        subscription_name: &str,
        topic_name: &str,
        topic_key: Option<&str>,
        last_seq: i64,
    ) -> Result<()>;

    /// Trim events before `truncate_bound` for a partition (no-op when unsupported).
    ///
    /// # Contract
    ///
    /// - Default implementation returns `Ok(0)` without removing events.
    /// - Supporting adapters remove events with `seq < truncate_bound` and return how many they
    ///   removed. Durable adapters delete in bounded batches so other writers are not held off.
    /// - Checkpoints and the partition's seq counter are left unchanged.
    async fn truncate_before(
        &self,
        topic_name: &str,
        topic_key: Option<&str>,
        truncate_bound: i64,
    ) -> Result<u64> {
        let _ = (topic_name, topic_key, truncate_bound);
        Ok(0)
    }

    /// Lowest `seq` in a partition whose event was created at or after `cutoff` (max-age retention).
    ///
    /// # Contract
    ///
    /// - Returns `None` when no stored event in the partition is that new.
    /// - Default returns `None`.
    /// - Retention reads `None` as "every event is past the max age" and truncates up to
    ///   [`Self::head_seq`]. A port that wraps another port and passes [`Self::truncate_before`]
    ///   and [`Self::head_seq`] through must pass this method through too, or it loses the
    ///   partition's newer events.
    async fn first_seq_at_or_after(
        &self,
        topic_name: &str,
        topic_key: Option<&str>,
        cutoff: DateTime<Utc>,
    ) -> Result<Option<i64>> {
        let _ = (topic_name, topic_key, cutoff);
        Ok(None)
    }

    /// Every `(topic, key)` partition that currently holds events, for retention sweeps.
    ///
    /// # Contract
    ///
    /// - Each partition appears once; order is unspecified.
    /// - Default returns an empty vec (the sweep then visits only subscription partitions).
    async fn list_partitions(&self) -> Result<Vec<TopicPartition>> {
        Ok(Vec::new())
    }

    /// Last delivered seq pin for retention watermarks (optional).
    ///
    /// # Contract
    ///
    /// - Default returns `None` (no delivery-layer retention pin).
    async fn delivery_seq_pin(&self, topic_name: &str, topic_key: Option<&str>) -> Option<i64> {
        let _ = (topic_name, topic_key);
        None
    }

    /// Highest `seq` ever assigned in a topic partition (ops/health introspection).
    ///
    /// # Contract
    ///
    /// - Returns `None` when the partition has no events yet, or the adapter cannot report it.
    /// - Default returns `None` (unsupported).
    async fn head_seq(&self, topic_name: &str, topic_key: Option<&str>) -> Result<Option<i64>> {
        let _ = (topic_name, topic_key);
        Ok(None)
    }

    /// Overwrite a subscription partition's checkpoint, moving it backward if needed (replay).
    ///
    /// # Contract
    ///
    /// - Unlike [`Self::commit_checkpoint`], the stored value becomes exactly `last_seq`.
    /// - Default returns [`PhotonError::Unsupported`].
    async fn reset_checkpoint(
        &self,
        subscription_name: &str,
        topic_name: &str,
        topic_key: Option<&str>,
        last_seq: i64,
    ) -> Result<()> {
        let _ = (subscription_name, topic_name, topic_key, last_seq);
        Err(PhotonError::Unsupported("reset_checkpoint".into()))
    }

    /// Load the control state for a subscription (durable name or consumer group id).
    ///
    /// # Contract
    ///
    /// - Returns [`SubscriptionControl::default`] when nothing is stored.
    /// - Default returns [`PhotonError::Unsupported`].
    async fn get_subscription_control(&self, subscription: &str) -> Result<SubscriptionControl> {
        let _ = subscription;
        Err(PhotonError::Unsupported("subscription control".into()))
    }

    /// Store (`Some`) or clear (`None`) the pause for a subscription.
    ///
    /// # Contract
    ///
    /// - Leaves the rewind generation unchanged.
    /// - Default returns [`PhotonError::Unsupported`].
    async fn set_subscription_pause(
        &self,
        subscription: &str,
        pause: Option<SubscriptionPause>,
    ) -> Result<()> {
        let _ = (subscription, pause);
        Err(PhotonError::Unsupported("subscription control".into()))
    }

    /// Increment a subscription's rewind generation and return the new value.
    ///
    /// # Contract
    ///
    /// - Atomic: two concurrent bumps return different values.
    /// - Default returns [`PhotonError::Unsupported`].
    async fn bump_rewind_generation(&self, subscription: &str) -> Result<u64> {
        let _ = subscription;
        Err(PhotonError::Unsupported("subscription control".into()))
    }
}
