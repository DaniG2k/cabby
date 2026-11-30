//! Deviation D-144: live delivery follows history order. Helpers for the
//! tests that broadcast to one stream from many publishers at once and check
//! that subscribers get the messages in offset order: a recording
//! broadcaster, bounded concurrent publishers, an Action Cable client that
//! collects what it receives, and the order checks.
//!
//! In the Go reference, storing a broadcast and handing it to the fan-out are
//! separate steps, so the live order of concurrent broadcasts varies from run
//! to run: there is no stable result to record, and every scenario calls
//! [`rust_only`] first.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use cabby_core::broker::Broadcaster;
use cabby_core::common::{RemoteCommandMessage, StreamMessage};
use serde_json::{Value, json};

use crate::cable_client::{CableClient, Options};
use crate::raw_http;
use crate::sut::Sut;
use crate::{Backend, backend};

/// Publishers that broadcast at the same time (the bound of every scenario).
pub const PUBLISHERS: usize = 16;

/// How long a client may take to receive every message of a scenario.
pub const RECEIVE_DEADLINE: Duration = Duration::from_secs(30);

/// Reports the case as not observable on the Go backend.
pub fn rust_only() {
    if backend() == Backend::Go {
        unimplemented!(
            "not_observable: in AnyCable, storing a broadcast and handing it to the fan-out are separate steps, so the live order of concurrent broadcasts varies from run to run (D-144)"
        );
    }
}

/// Records the stream and offset of every message a broker hands over, in
/// the order it hands them over. A slow recorder gives way to other threads
/// before it records, as a busy fan-out would, which widens the time between
/// a broker's store and its hand-off.
#[derive(Default)]
pub struct OrderRecorder {
    handed: Mutex<Vec<(String, u64)>>,
    slow: bool,
}

impl OrderRecorder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn slow() -> Self {
        Self { slow: true, ..Self::default() }
    }

    /// The offsets handed over for `stream`, in hand-off order.
    pub fn offsets(&self, stream: &str) -> Vec<u64> {
        let handed = self.handed.lock().unwrap_or_else(|e| e.into_inner());
        handed.iter().filter(|(s, _)| s == stream).map(|(_, o)| *o).collect()
    }
}

impl Broadcaster for OrderRecorder {
    fn broadcast(&self, msg: &StreamMessage) {
        if self.slow {
            for _ in 0..8 {
                std::thread::yield_now();
            }
        }
        self.handed.lock().unwrap_or_else(|e| e.into_inner()).push((msg.stream.clone(), msg.offset));
    }
    fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
    fn subscribe(&self, _stream: &str) {}
    fn unsubscribe(&self, _stream: &str) {}
}

/// Runs `publish(publisher, n)` for `n` in `0..per_publisher` on each of
/// [`PUBLISHERS`] threads, all started together.
pub fn publish_concurrently(per_publisher: usize, publish: impl Fn(usize, usize) + Sync) {
    let start = std::sync::Barrier::new(PUBLISHERS);
    std::thread::scope(|s| {
        for publisher in 0..PUBLISHERS {
            let (start, publish) = (&start, &publish);
            s.spawn(move || {
                start.wait();
                for n in 0..per_publisher {
                    publish(publisher, n);
                }
            });
        }
    });
}

/// The places where an offset arrived after a higher one: `(index, offset,
/// highest offset before it)`.
pub fn late_offsets(offsets: &[u64]) -> Vec<(usize, u64, u64)> {
    let mut highest = 0;
    let mut late = Vec::new();
    for (i, &o) in offsets.iter().enumerate() {
        if o < highest {
            late.push((i, o, highest));
        } else {
            highest = o;
        }
    }
    late
}

/// Asserts that `offsets` (as `what` received them) never go back.
pub fn assert_in_offset_order(what: &str, offsets: &[u64]) {
    let late = late_offsets(offsets);
    assert!(
        late.is_empty(),
        "{what}: {} of {} messages arrived after a higher offset (index, offset, highest before it), first ones: {:?}",
        late.len(),
        offsets.len(),
        &late[..late.len().min(10)]
    );
}

/// Asserts that `offsets` are exactly `1..=count`, in this order.
pub fn assert_all_in_offset_order(what: &str, offsets: &[u64], count: usize) {
    assert_in_offset_order(what, offsets);
    let expected: Vec<u64> = (1..=count as u64).collect();
    assert_eq!(expected, offsets, "{what}: every offset once");
}

/// The JSON data of the broadcast number `n` from `publisher` at `origin`.
pub fn data(origin: &str, publisher: usize, n: usize) -> String {
    json!({"origin": origin, "publisher": publisher, "n": n}).to_string()
}

/// Broadcasts `data` to `stream` over the server's HTTP broadcast endpoint.
pub fn http_broadcast(sut: &Sut, stream: &str, data: &str) {
    let body = json!({"stream": stream, "data": data}).to_string();
    let addr = SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    let response =
        raw_http::request(addr, "POST", "/_broadcast", &[("Content-Type", "application/json")], Some(body.as_bytes()))
            .expect("broadcast request");
    assert_eq!(201, response.status, "broadcast rejected");
}

/// A message as a client received it: its offset (0 when the protocol
/// carries none), its epoch and its data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Received {
    pub offset: u64,
    /// Empty when the protocol carries none.
    pub epoch: String,
    pub data: Value,
}

/// An Action Cable client (extended protocol, so messages carry offsets)
/// connected to `sut`, past its welcome.
pub fn cable_client(sut: &Sut) -> CableClient {
    let opts = Options {
        ignore: vec!["ping".into()],
        protocol: crate::sqlite_broker::EXT_PROTOCOL.into(),
        ..Options::default()
    };
    let mut client = CableClient::connect(&format!("ws://{}/cable", sut.addr()), opts).expect("connect");
    let welcome = client.receive_within(RECEIVE_DEADLINE).expect("welcome");
    assert_eq!(Some("welcome"), welcome["type"].as_str(), "unexpected first message {welcome}");
    client
}

/// A [`cable_client`] subscribed to `identifier` on `sut`.
pub fn cable_subscriber(sut: &Sut, identifier: &str) -> CableClient {
    let mut client = cable_client(sut);
    client.send(&json!({"command": "subscribe", "identifier": identifier}));
    let ack = client.receive_within(RECEIVE_DEADLINE).expect("subscription reply");
    assert_eq!(Some("confirm_subscription"), ack["type"].as_str(), "unexpected reply {ack}");
    client
}

/// The `$pubsub` identifier of `stream`.
pub fn pubsub_identifier(stream: &str) -> String {
    json!({"channel": "$pubsub", "stream_name": stream}).to_string()
}

/// Receives `count` broadcasts on `client`.
pub fn receive_cable(client: &mut CableClient, count: usize) -> Vec<Received> {
    let deadline = Instant::now() + RECEIVE_DEADLINE;
    let mut out = Vec::with_capacity(count);
    while out.len() < count {
        let left = deadline.saturating_duration_since(Instant::now());
        let m = client
            .receive_within(left)
            .unwrap_or_else(|e| panic!("{} of {count} messages within {RECEIVE_DEADLINE:?}: {e}", out.len()));
        if m.get("message").is_some() {
            out.push(received(&m));
        }
    }
    out
}

/// A broadcast as received (a frame with a `message`).
pub fn received(m: &Value) -> Received {
    let message = &m["message"];
    let data = match message {
        Value::String(s) => serde_json::from_str(s).unwrap_or_else(|_| message.clone()),
        other => other.clone(),
    };
    let epoch = m["epoch"].as_str().unwrap_or_default().to_owned();
    Received { offset: m["offset"].as_u64().unwrap_or_default(), epoch, data }
}

/// The offsets of `received`.
pub fn offsets(received: &[Received]) -> Vec<u64> {
    received.iter().map(|r| r.offset).collect()
}

/// The offsets of `received` by the `origin` field of their data.
pub fn offsets_by_origin(received: &[Received]) -> BTreeMap<String, Vec<u64>> {
    let mut by_origin: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for r in received {
        let origin = r.data["origin"].as_str().unwrap_or_default().to_owned();
        by_origin.entry(origin).or_default().push(r.offset);
    }
    by_origin
}
