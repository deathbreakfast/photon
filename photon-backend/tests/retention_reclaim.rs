//! Integration tests for in-process retention / reclaim.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use photon_backend::delivery::DlqRecordParams;
use photon_backend::instrumentation::FailureReason;
use photon_backend::{
    ExecutorServices, InProcStoragePort, RetentionPolicy, StoragePort, SubscriptionPartition,
    TransportCrypto,
};
use serial_test::serial;

const TOPIC: &str = "test.retention";

#[tokio::test]
#[serial]
async fn checkpoint_then_sweep_truncates_replay_buffer() {
    std::env::set_var("PHOTON_RETENTION_SWEEP_MS", "0");
    std::env::set_var("PHOTON_TRANSPORT_RETAIN_SEQ", "5");

    let port: Arc<dyn StoragePort> = Arc::new(InProcStoragePort::new(TransportCrypto::from_bytes(
        *b"photon-dev-transport-key-32bytes",
    )));

    for i in 0..20 {
        port.append(
            TOPIC,
            None,
            serde_json::json!({"n": i}),
            serde_json::json!({"n": i}),
        )
        .await
        .expect("append");
    }

    port.commit_checkpoint("sub-a", TOPIC, None, 15)
        .await
        .expect("checkpoint");

    let services = ExecutorServices::new(
        Arc::clone(&port),
        RetentionPolicy {
            sweep_interval_ms: 0,
            extra_subscriptions: vec![SubscriptionPartition {
                subscription_name: "sub-a".into(),
                topic_name: TOPIC.into(),
                topic_key: None,
            }],
            ..RetentionPolicy::default()
        },
        None,
    );

    let report = services
        .retention_reclaimer
        .sweep_partition(TOPIC, None)
        .await
        .expect("sweep");

    assert!(report.truncate_bound > 0);
}

fn mem_port() -> Arc<dyn StoragePort> {
    Arc::new(InProcStoragePort::new(TransportCrypto::from_bytes(
        *b"photon-dev-transport-key-32bytes",
    )))
}

async fn append_n(port: &Arc<dyn StoragePort>, topic: &str, key: Option<&str>, n: usize) {
    for i in 0..n {
        port.append(
            topic,
            key,
            serde_json::json!({}),
            serde_json::json!({"n": i}),
        )
        .await
        .expect("append");
    }
}

async fn seqs(port: &Arc<dyn StoragePort>, topic: &str, key: Option<&str>) -> Vec<i64> {
    port.list_by_topic(topic, key, None, 1_000)
        .await
        .expect("list")
        .iter()
        .map(|e| e.seq)
        .collect()
}

fn services(
    port: &Arc<dyn StoragePort>,
    max_age_secs: Option<u64>,
    extra_subscriptions: Vec<SubscriptionPartition>,
) -> ExecutorServices {
    ExecutorServices::new(
        Arc::clone(port),
        RetentionPolicy {
            max_age_secs,
            pin_dlq: true,
            sweep_interval_ms: 0,
            extra_subscriptions,
        },
        None,
    )
}

/// Max age of one second; the sleep puts everything appended before it past that age.
async fn age_out() {
    tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
}

#[tokio::test]
#[serial]
async fn sweep_all_deletes_events_past_max_age_and_keeps_newer() {
    let port = mem_port();
    append_n(&port, TOPIC, None, 5).await;
    age_out().await;
    append_n(&port, TOPIC, None, 3).await;

    let reports = services(&port, Some(1), Vec::new())
        .retention_reclaimer
        .sweep_all()
        .await
        .expect("sweep");

    assert_eq!(reports.iter().map(|r| r.removed).sum::<u64>(), 5);
    assert_eq!(seqs(&port, TOPIC, None).await, vec![6, 7, 8]);
}

#[tokio::test]
#[serial]
async fn sweep_all_covers_keyed_topic_without_durable_subscriber() {
    let topic = "user.notifications";
    let port = mem_port();
    for user in ["u1", "u2", "u3"] {
        append_n(&port, topic, Some(user), 4).await;
    }
    age_out().await;
    append_n(&port, topic, Some("u1"), 1).await;

    services(&port, Some(1), Vec::new())
        .retention_reclaimer
        .sweep_all()
        .await
        .expect("sweep");

    assert_eq!(seqs(&port, topic, Some("u1")).await, vec![5]);
    for user in ["u2", "u3"] {
        assert_eq!(seqs(&port, topic, Some(user)).await, Vec::<i64>::new());
    }
}

#[tokio::test]
#[serial]
async fn max_age_off_keeps_unread_events_of_a_durable_subscriber() {
    std::env::set_var("PHOTON_TRANSPORT_RETAIN_SEQ", "5");
    let port = mem_port();
    append_n(&port, TOPIC, None, 20).await;
    port.commit_checkpoint("sub-a", TOPIC, None, 15)
        .await
        .expect("checkpoint");

    services(
        &port,
        None,
        vec![SubscriptionPartition {
            subscription_name: "sub-a".into(),
            topic_name: TOPIC.into(),
            topic_key: None,
        }],
    )
    .retention_reclaimer
    .sweep_all()
    .await
    .expect("sweep");

    let left = seqs(&port, TOPIC, None).await;
    assert!(left.iter().all(|&s| s >= 15 - 5), "left: {left:?}");
    assert!((15..=20).all(|s| left.contains(&s)), "left: {left:?}");
}

#[tokio::test]
#[serial]
async fn dlq_record_pins_its_seq_past_max_age() {
    let port = mem_port();
    append_n(&port, TOPIC, None, 6).await;
    age_out().await;

    let services = services(&port, Some(1), Vec::new());
    services
        .dlq
        .record(&DlqRecordParams {
            event_id: "evt-3",
            topic_name: TOPIC,
            topic_key: None,
            seq: 3,
            subscription_name: Some("sub-a"),
            reason: FailureReason::HandlerError,
            error: "boom".into(),
        })
        .expect("dlq record");

    services
        .retention_reclaimer
        .sweep_all()
        .await
        .expect("sweep");

    assert_eq!(seqs(&port, TOPIC, None).await, vec![3, 4, 5, 6]);
}

#[tokio::test]
#[serial]
async fn delivery_pin_without_checkpoint_does_not_truncate() {
    use futures::StreamExt;

    let topic = "test.retention.delivery_only";
    let port = mem_port();

    // A live reader (like a consumer group member) sets a delivery pin but commits no
    // checkpoint. In-proc pins on live delivery, so subscribe before appending.
    let mut stream = port.subscribe(topic.into(), Some("shard-0".into()), None);
    append_n(&port, topic, Some("shard-0"), 10).await;
    for _ in 0..10 {
        tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .expect("delivery timeout")
            .expect("stream ended")
            .expect("event");
    }
    drop(stream);
    assert_eq!(
        port.delivery_seq_pin(topic, Some("shard-0")).await,
        Some(10)
    );

    let reports = services(&port, None, Vec::new())
        .retention_reclaimer
        .sweep_all()
        .await
        .expect("sweep");

    assert_eq!(reports.iter().map(|r| r.removed).sum::<u64>(), 0);
    assert_eq!(seqs(&port, topic, Some("shard-0")).await.len(), 10);
}
