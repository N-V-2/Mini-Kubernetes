//! `GET /watch`: a stream of every change to pods, nodes and deployments, as
//! server-sent events (see the "/watch" section of docs/API.md).
//!
//! How it works:
//! 1. Every store method that changes something collects `WatchEvent`s
//!    while it works and publishes them on a broadcast channel right after
//!    its transaction commits (`Store::publish`). It publishes while still
//!    holding the store's lock, so events come out in the same order as the
//!    changes were committed.
//! 2. Each `GET /watch` request subscribes to that channel and sends every
//!    event (or only one kind, with `?kind=Pod`) as one SSE message whose
//!    `data:` line is the event as JSON:
//!
//! ```text
//! data: {"type":"Added","kind":"Pod","object":{"id":"web-1a2b3c",...}}
//! ```
//!
//! A watcher that reads too slowly misses events (the channel only keeps the
//! most recent ones); the server logs a warning and keeps going.

use std::convert::Infallible;

use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::get;
use axum::Router;
use common::{Deployment, Node, Pod};
use futures_util::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast::error::RecvError;

use crate::error::ApiError;
use crate::AppState;

/// What happened to the object.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventType {
    Added,
    Modified,
    /// The object no longer exists. The event carries its last state.
    Deleted,
}

/// Which kind of object an event is about (also the `?kind=` filter).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectKind {
    Pod,
    Node,
    Deployment,
}

/// The object an event is about. In JSON this becomes two fields:
/// `"kind": "Pod", "object": { ...the pod... }`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "kind", content = "object")]
pub enum WatchObject {
    Pod(Pod),
    Node(Node),
    Deployment(Deployment),
}

impl WatchObject {
    pub fn kind(&self) -> ObjectKind {
        match self {
            WatchObject::Pod(_) => ObjectKind::Pod,
            WatchObject::Node(_) => ObjectKind::Node,
            WatchObject::Deployment(_) => ObjectKind::Deployment,
        }
    }
}

impl From<Pod> for WatchObject {
    fn from(pod: Pod) -> Self {
        WatchObject::Pod(pod)
    }
}

impl From<Node> for WatchObject {
    fn from(node: Node) -> Self {
        WatchObject::Node(node)
    }
}

impl From<Deployment> for WatchObject {
    fn from(deployment: Deployment) -> Self {
        WatchObject::Deployment(deployment)
    }
}

/// One change, e.g.
/// `{"type": "Modified", "kind": "Pod", "object": { ... }}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct WatchEvent {
    #[serde(rename = "type")]
    pub event_type: EventType,
    /// Adds the `kind` and `object` fields (see `WatchObject`).
    #[serde(flatten)]
    pub object: WatchObject,
}

impl WatchEvent {
    pub fn added(object: impl Into<WatchObject>) -> Self {
        WatchEvent {
            event_type: EventType::Added,
            object: object.into(),
        }
    }

    pub fn modified(object: impl Into<WatchObject>) -> Self {
        WatchEvent {
            event_type: EventType::Modified,
            object: object.into(),
        }
    }

    pub fn deleted(object: impl Into<WatchObject>) -> Self {
        WatchEvent {
            event_type: EventType::Deleted,
            object: object.into(),
        }
    }
}

pub fn routes() -> Router<AppState> {
    Router::new().route("/watch", get(watch))
}

/// The query string of `GET /watch`, e.g. `?kind=Pod`.
#[derive(Debug, Deserialize)]
struct WatchQuery {
    /// Only events about this kind of object. `None` = every event.
    kind: Option<ObjectKind>,
}

/// `GET /watch[?kind=Pod|Node|Deployment]`
async fn watch(
    State(store): State<AppState>,
    query: Result<Query<WatchQuery>, QueryRejection>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let Query(WatchQuery { kind }) = query?;

    // Subscribe now, before answering, so every change committed after the
    // client gets its response is in the stream.
    let receiver = store.subscribe();

    // Turn the channel into a stream of SSE messages: wait for the next
    // event, skip it if it doesn't match the filter, otherwise send it.
    let events = stream::unfold(receiver, move |mut receiver| async move {
        loop {
            match receiver.recv().await {
                Ok(event) => {
                    if kind.is_some_and(|wanted| wanted != event.object.kind()) {
                        continue;
                    }
                    match serde_json::to_string(&event) {
                        Ok(json) => return Some((Ok(Event::default().data(json)), receiver)),
                        Err(err) => eprintln!("watch: cannot encode event: {err}"),
                    }
                }
                Err(RecvError::Lagged(skipped)) => {
                    eprintln!("warning: a watch client is too slow; skipped {skipped} events");
                }
                // The store (and so the server) is shutting down.
                Err(RecvError::Closed) => return None,
            }
        }
    });

    // Send a comment line now and then so idle connections are not closed
    // by the client or anything in between.
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::{NodeStatus, Resources};

    #[test]
    fn event_json_matches_the_documented_shape() {
        let node = Node {
            name: "worker-1".into(),
            address: "10.0.0.11:10250".into(),
            capacity: Resources::new(2000, 2048),
            allocatable: Resources::new(2000, 2048),
            status: NodeStatus::Ready,
            last_heartbeat: 5,
        };
        let event = WatchEvent::modified(node.clone());

        let json: serde_json::Value = serde_json::to_value(&event).unwrap();
        assert_eq!(json["type"], "Modified");
        assert_eq!(json["kind"], "Node");
        assert_eq!(json["object"]["name"], "worker-1");
        assert_eq!(json.as_object().map(|fields| fields.len()), Some(3));

        let back: WatchEvent = serde_json::from_value(json).unwrap();
        assert_eq!(back, event);
        assert_eq!(back.object.kind(), ObjectKind::Node);
    }
}
