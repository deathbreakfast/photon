//! A subscription stream that drops is resubscribed from the stored checkpoint, and delivery
//! carries on with nothing lost.

#![allow(missing_docs)]
#![allow(clippy::unused_async)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use photon::{configure, subscribe, topic, JsonIdentityFactory};
use photon_core::Actor;
use photon_testkit::{FaultyBackend, StreamFault};

const TOPIC: &str = "test.stream.resubscribe";
const SUBSCRIPTION: &str = "resubscribe-handler";

static SEEN: Mutex<Vec<u32>> = Mutex::new(Vec::new());

#[topic(name = "test.stream.resubscribe")]
pub struct ResubscribeEvent {
    pub value: u32,
}

#[subscribe(topic = "test.stream.resubscribe", durable = "resubscribe-handler")]
async fn on_resubscribe_event(
    _actor: Box<dyn Actor>,
    event: ResubscribeEvent,
) -> photon::Result<()> {
    SEEN.lock().unwrap().push(event.value);
    Ok(())
}

/// Wait until every value in `want` has been seen; return what was seen, sorted and deduplicated.
async fn wait_for(want: &[u32]) -> Vec<u32> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let mut seen = SEEN.lock().unwrap().clone();
        seen.sort_unstable();
        seen.dedup();
        if want.iter().all(|v| seen.contains(v)) || tokio::time::Instant::now() >= deadline {
            return seen;
        }
        drop(seen);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn dropped_stream_resumes_from_the_checkpoint() {
    let (photon, backend) =
        FaultyBackend::photon(TOPIC, StreamFault::EndAfter { after: 1 }).expect("build photon");
    configure(photon.clone());

    for value in 1..=3 {
        ResubscribeEvent { value }.publish().await.expect("publish");
    }

    photon
        .start_executor(Arc::new(JsonIdentityFactory))
        .expect("start executor");

    // The first stream ends after event 1; events 2 and 3 only arrive through the resubscribe.
    assert_eq!(wait_for(&[1, 2, 3]).await, vec![1, 2, 3]);
    assert!(
        backend.subscribe_calls() >= 2,
        "the executor resubscribed after the stream ended"
    );

    // The resubscribed stream stays live for new events.
    ResubscribeEvent { value: 4 }
        .publish()
        .await
        .expect("publish");
    assert_eq!(wait_for(&[4]).await, vec![1, 2, 3, 4]);

    // Delivery is at-least-once: an event the first pass handled but hadn't checkpointed yet may
    // come again, but none comes more than twice and none is lost.
    let seen = SEEN.lock().unwrap().clone();
    for value in 1..=4 {
        let n = seen.iter().filter(|v| **v == value).count();
        assert!(
            (1..=2).contains(&n),
            "event {value} seen {n} times: {seen:?}"
        );
    }

    assert_checkpoint_reaches_head(&photon).await;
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
