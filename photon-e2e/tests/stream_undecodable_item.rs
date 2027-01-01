//! A stream item that can't be decoded (no event id, no seq) is skipped, not pinned.
//!
//! The checkpoint moves past it with the next good event, nothing is dead-lettered (there is no
//! event to redeliver), and the failure shows in the handler's stats.

#![allow(missing_docs)]
#![allow(clippy::unused_async)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use photon::{configure, subscribe, topic, JsonIdentityFactory};
use photon_core::Actor;
use photon_testkit::{FaultyBackend, StreamFault};

const TOPIC: &str = "test.stream.undecodable";
const SUBSCRIPTION: &str = "undecodable-handler";

static SEEN: Mutex<Vec<u32>> = Mutex::new(Vec::new());

#[topic(name = "test.stream.undecodable")]
pub struct UndecodableEvent {
    pub value: u32,
}

#[subscribe(topic = "test.stream.undecodable", durable = "undecodable-handler")]
async fn on_undecodable_event(
    _actor: Box<dyn Actor>,
    event: UndecodableEvent,
) -> photon::Result<()> {
    SEEN.lock().unwrap().push(event.value);
    Ok(())
}

#[tokio::test]
async fn undecodable_item_is_skipped_and_the_checkpoint_moves_on() {
    let (photon, backend) =
        FaultyBackend::photon(TOPIC, StreamFault::UndecodableAfter { after: 1 })
            .expect("build photon");
    configure(photon.clone());

    for value in 1..=3 {
        UndecodableEvent { value }.publish().await.expect("publish");
    }

    photon
        .start_executor(Arc::new(JsonIdentityFactory))
        .expect("start executor");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while SEEN.lock().unwrap().len() < 3 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(*SEEN.lock().unwrap(), vec![1, 2, 3]);
    assert_eq!(
        backend.subscribe_calls(),
        1,
        "an undecodable item must not resubscribe"
    );

    assert_checkpoint_reaches_head(&photon).await;

    assert!(
        photon.runtime().executor_services.dlq.is_empty(),
        "an item with no event id has nothing to dead-letter"
    );
    let snapshot = photon.admin_snapshot().await.expect("admin snapshot");
    let handler = snapshot
        .handlers
        .iter()
        .find(|h| h.registry_key == "test.stream.undecodable:undecodable-handler")
        .expect("handler in snapshot");
    assert_eq!(handler.health.failures_24h, 1);
    let last_error = handler.health.last_error.as_deref().expect("last error");
    assert!(last_error.contains("corrupt payload"), "{last_error}");
}

/// The handler records its checkpoint just after it returns, so poll until it reaches the head.
async fn assert_checkpoint_reaches_head(photon: &photon::Photon) {
    let head = photon.head_seq(TOPIC, None).await.expect("head");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        photon
            .runtime()
            .executor_services
            .checkpoint_coalescer
            .flush()
            .await
            .expect("flush checkpoints");
        let checkpoint = photon
            .get_checkpoint_seq(SUBSCRIPTION, TOPIC, None)
            .await
            .expect("checkpoint");
        if checkpoint == head {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "checkpoint {checkpoint:?} never reached head {head:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
