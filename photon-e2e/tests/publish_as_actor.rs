//! Integration test: `publish_on_as` writes the caller's actor into the envelope, and
//! `publish_on` keeps the unattributed system actor.
#![allow(missing_docs)]

use std::time::Duration;

use futures::StreamExt;
use photon::{topic, Photon, SubscribeOpts};
use serde::Serialize;

#[topic(name = "test.publish_as.notes", keyed_by = "note_id")]
pub struct NoteEdited {
    pub note_id: String,
}

/// Stand-in for a host actor type (Photon only needs `Serialize`).
#[derive(Serialize)]
enum HostActor {
    User { id: String },
}

async fn next_actor_json(
    stream: &mut (impl futures::Stream<Item = photon::Result<photon::Envelope<NoteEdited>>> + Unpin),
) -> (serde_json::Value, Option<String>) {
    let envelope = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("event within timeout")
        .expect("stream open")
        .expect("decoded envelope");
    (envelope.event.actor_json, envelope.event.topic_key)
}

#[tokio::test]
async fn publish_on_as_carries_the_given_actor() {
    let photon = Photon::builder().auto_registry().build().expect("photon");
    let mut stream = NoteEdited::subscribe_on(&photon, SubscribeOpts::default_ephemeral())
        .await
        .expect("subscribe");

    let actor = HostActor::User { id: "u-1".into() };
    NoteEdited {
        note_id: "n-1".into(),
    }
    .publish_on_as(&photon, &actor)
    .await
    .expect("publish as user");

    let (actor_json, key) = next_actor_json(&mut stream).await;
    assert_eq!(actor_json, serde_json::json!({"User": {"id": "u-1"}}));
    assert_eq!(key.as_deref(), Some("n-1"));
}

#[tokio::test]
async fn publish_on_as_accepts_raw_actor_json() {
    let photon = Photon::builder().auto_registry().build().expect("photon");
    let mut stream = NoteEdited::subscribe_on(&photon, SubscribeOpts::default_ephemeral())
        .await
        .expect("subscribe");

    let actor_json = serde_json::json!({"User": {"id": "u-2"}});
    NoteEdited {
        note_id: "n-2".into(),
    }
    .publish_on_as(&photon, &actor_json)
    .await
    .expect("publish as json");

    let (got, _) = next_actor_json(&mut stream).await;
    assert_eq!(got, actor_json);
}

#[tokio::test]
async fn publish_on_keeps_the_system_actor() {
    let photon = Photon::builder().auto_registry().build().expect("photon");
    let mut stream = NoteEdited::subscribe_on(&photon, SubscribeOpts::default_ephemeral())
        .await
        .expect("subscribe");

    NoteEdited {
        note_id: "n-3".into(),
    }
    .publish_on(&photon)
    .await
    .expect("publish");

    let (actor_json, _) = next_actor_json(&mut stream).await;
    assert_eq!(
        actor_json,
        serde_json::json!({"System": {"operation": "photon_publish"}})
    );
}
