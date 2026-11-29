//! Deviation D-143: presence shared by every server of a cluster through the
//! Redis broker (`--broker=redis`, a Cabby addition, D-069), seen with Action
//! Cable's extended protocol (`join`, `leave`, `presence`). Servers on one
//! Redis keep one member list per stream: a member is listed by every server,
//! a user with sockets on two servers is announced once and leaves once, and
//! the members of a server that is killed leave after the presence TTL,
//! announced once. AnyCable rejects `--broker=redis`, so the Go arm is not
//! observable.
//!
//! Ordering: a client's commands are handled in order, so the reply to its
//! `presence` command comes after its `join` or `leave` was handled; a
//! broadcast sent after that (a marker) reaches every subscriber after the
//! presence events the join or leave published. Expiry runs on the Redis
//! clock: the tests poll the broker's keys (bounded) instead of sleeping.

use std::time::{Duration, Instant};

use cabby_testkit::cable_client::{CableClient, Options};
use cabby_testkit::redis_broker as rb;
use cabby_testkit::services::{self, RedisScope};
use cabby_testkit::sqlite_broker::{self as ext, DEADLINE, EXT_PROTOCOL};
use cabby_testkit::sut::Sut;
use serde_json::{Value, json};

/// Presence TTL of the servers under test: touches every second.
const PRESENCE_TTL: &str = "--presence_ttl=2";
/// The longest a test waits for an expiry (TTL, expiry pass, a lease left by
/// a killed server).
const EXPIRY_DEADLINE: Duration = Duration::from_secs(20);

fn start(scope: &RedisScope) -> Sut {
    rb::start(scope, &["--public", "--norpc", PRESENCE_TTL, "--redis_broker_timeout=1"])
}

/// An extended-protocol client and its session ID.
fn connect(sut: &Sut) -> (CableClient, String) {
    let opts = Options { ignore: vec!["ping".into()], protocol: EXT_PROTOCOL.into(), ..Options::default() };
    let mut client = CableClient::connect(&format!("ws://{}/cable", sut.addr()), opts).expect("connect");
    let welcome = client.receive_within(DEADLINE).expect("welcome");
    assert_eq!(Some("welcome"), welcome["type"].as_str(), "{welcome}");
    let sid = welcome["sid"].as_str().expect("sid in the welcome").to_owned();
    (client, sid)
}

fn join(client: &mut CableClient, id: &str, user: &str, name: &str) {
    client.send(&json!({"command": "join", "identifier": id, "presence": {"id": user, "info": {"name": name}}}));
}

fn joined(id: &str, user: &str, name: &str) -> Value {
    json!({"type": "presence", "identifier": id, "message": {"type": "join", "id": user, "info": {"name": name}}})
}

fn left(id: &str, user: &str) -> Value {
    json!({"type": "presence", "identifier": id, "message": {"type": "leave", "id": user}})
}

/// The next presence event (join or leave) the client receives.
fn next_event(client: &mut CableClient, deadline: Duration) -> Value {
    let until = Instant::now() + deadline;
    loop {
        let m = client.receive_within(until.saturating_duration_since(Instant::now())).expect("a presence event");
        if m["type"] == "presence" && m["message"]["type"] != "info" {
            return m;
        }
    }
}

/// The presence events the client receives before the broadcast `marker`.
fn events_before(client: &mut CableClient, marker: &str) -> Vec<Value> {
    let until = Instant::now() + DEADLINE;
    let mut events = Vec::new();
    loop {
        let m = client.receive_within(until.saturating_duration_since(Instant::now())).expect("the marker");
        if m["message"] == marker {
            return events;
        }
        if m["type"] == "presence" {
            events.push(m);
        }
    }
}

/// The members the client's server lists (the `presence` command), sorted
/// as `(id, name)`; presence events received meanwhile are returned too.
fn members(client: &mut CableClient, id: &str) -> (Vec<(String, String)>, Vec<Value>) {
    client.send(&json!({"command": "presence", "identifier": id}));
    let until = Instant::now() + DEADLINE;
    let mut events = Vec::new();
    loop {
        let m = client.receive_within(until.saturating_duration_since(Instant::now())).expect("presence reply");
        if m["type"] != "presence" {
            continue;
        }
        if m["message"]["type"] != "info" {
            events.push(m);
            continue;
        }
        let mut list: Vec<(String, String)> = m["message"]["records"]
            .as_array()
            .expect("records")
            .iter()
            .map(|r| (r["id"].as_str().unwrap_or("").to_owned(), r["info"]["name"].as_str().unwrap_or("").to_owned()))
            .collect();
        list.sort();
        assert_eq!(Some(list.len() as u64), m["message"]["total"].as_u64(), "{m}");
        return (list, events);
    }
}

fn member(id: &str, name: &str) -> (String, String) {
    (id.to_owned(), name.to_owned())
}

/// Whether the broker still holds `sid`'s presence in `stream`.
fn holds_session(scope: &RedisScope, stream: &str, sid: &str) -> bool {
    let key = format!("{}:{{s:{stream}}}:psids", scope.prefix);
    scope.command(&["HEXISTS", &key, sid]).ok().and_then(|r| r.as_int()) == Some(1)
}

fn wait_session_gone(scope: &RedisScope, stream: &str, sid: &str) {
    services::wait_until("the session's presence expires", EXPIRY_DEADLINE, || {
        (!holds_session(scope, stream, sid)).then_some(())
    })
    .unwrap_or_else(|e| panic!("{e:#}"));
}

/// regression-for: broker/memory_test.go#TestMemory_Presence
/// regression-for: etc/anyt/presence_tests/subscribe_test.rb#Presence/Join channel with explicit presence data and track duplicate sessions
/// note: Deviation D-143: two cabby processes with --broker=redis on one Redis keep one member list per stream: alice joins on server one, bob on server two; every subscriber on both servers gets each join once, and the `presence` command lists both members on both servers.
/// note: A second socket of alice on server two joins without a join event for anyone (the list keeps 2 members, with the latest info); when it leaves (`leave`), and when a third socket of hers closes and its presence expires after the TTL (2 s), nobody gets a leave; when her last socket leaves, every subscriber on both servers gets one leave and both servers list bob only.
/// note: ordering: a `presence` reply marks the client's earlier join or leave as handled; a broadcast after it is a marker every subscriber receives after the presence events published before. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_action_cable_presence_is_one_list_across_servers() {
    rb::rust_only();
    let scope = services::redis().scope("d143ac");
    let one = start(&scope);
    let two = start(&scope);
    let stream = scope.name("room");

    let (mut alice, _) = connect(&one);
    let id = ext::subscribe(&mut alice, &stream);
    let (mut bob, _) = connect(&two);
    ext::subscribe(&mut bob, &stream);
    scope.wait_numsub(&stream, 2, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));

    join(&mut alice, &id, "alice", "Alice");
    assert_eq!(joined(&id, "alice", "Alice"), next_event(&mut alice, DEADLINE));
    assert_eq!(joined(&id, "alice", "Alice"), next_event(&mut bob, DEADLINE));
    join(&mut bob, &id, "bob", "Bob");
    assert_eq!(joined(&id, "bob", "Bob"), next_event(&mut bob, DEADLINE));
    assert_eq!(joined(&id, "bob", "Bob"), next_event(&mut alice, DEADLINE));
    let both = vec![member("alice", "Alice"), member("bob", "Bob")];
    assert_eq!((both.clone(), vec![]), members(&mut alice, &id), "server one lists bob (server two)");
    assert_eq!((both, vec![]), members(&mut bob, &id), "server two lists alice (server one)");

    // A second socket of alice, on server two: no join event for anyone.
    let (mut alice2, _) = connect(&two);
    ext::subscribe(&mut alice2, &stream);
    join(&mut alice2, &id, "alice", "Alice 2");
    let (list, events) = members(&mut alice2, &id);
    assert_eq!(vec![member("alice", "Alice 2"), member("bob", "Bob")], list, "one alice, the latest info");
    assert_eq!(Vec::<Value>::new(), events);
    ext::broadcast(&one, &stream, "m1");
    for client in [&mut alice, &mut bob, &mut alice2] {
        assert_eq!(Vec::<Value>::new(), events_before(client, "m1"), "no second join");
    }

    // That socket leaves: alice is still there, nobody gets a leave.
    alice2.send(&json!({"command": "leave", "identifier": id}));
    let (list, events) = members(&mut alice2, &id);
    assert_eq!((2, Vec::<Value>::new()), (list.len(), events));
    // A third socket of hers joins and closes: its presence expires, she stays.
    let (mut alice3, sid3) = connect(&one);
    ext::subscribe(&mut alice3, &stream);
    join(&mut alice3, &id, "alice", "Alice 3");
    let (list, events) = members(&mut alice3, &id);
    assert_eq!((2, Vec::<Value>::new()), (list.len(), events));
    assert!(holds_session(&scope, &stream, &sid3));
    alice3.close(true);
    wait_session_gone(&scope, &stream, &sid3);
    ext::broadcast(&two, &stream, "m2");
    for client in [&mut alice, &mut bob, &mut alice2] {
        assert_eq!(Vec::<Value>::new(), events_before(client, "m2"), "no early leave");
    }
    assert_eq!((2, Vec::<Value>::new()), {
        let (list, events) = members(&mut bob, &id);
        (list.len(), events)
    });

    // Her last socket leaves: one leave, on both servers.
    alice.send(&json!({"command": "leave", "identifier": id}));
    // Her own leave may come before the reply.
    let (list, mut alice_events) = members(&mut alice, &id);
    assert_eq!(vec![member("bob", "Bob")], list, "only bob is left");
    ext::broadcast(&two, &stream, "m3");
    alice_events.extend(events_before(&mut alice, "m3"));
    assert_eq!(vec![left(&id, "alice")], alice_events, "one leave");
    for client in [&mut bob, &mut alice2] {
        assert_eq!(vec![left(&id, "alice")], events_before(client, "m3"), "one leave");
    }
    assert_eq!((vec![member("bob", "Bob")], vec![]), members(&mut bob, &id));
}

/// regression-for: broker/memory_test.go#TestMemory_expirePresence
/// regression-for: etc/anyt/presence_tests/subscribe_test.rb#Presence/Join channel on subscribe with implicit identification and leave on disconnect
/// note: Deviation D-143: three cabby processes with --broker=redis on one Redis and a 2 s presence TTL; dora joins on server one, bob on server two, cleo on server three. Server one is killed (SIGKILL, no shutdown): after the TTL dora's presence expires and the subscribers on both surviving servers get one leave each, although both servers run expiry passes on the same Redis; bob and cleo, whose sessions are still touched, stay listed and get no leave.
/// note: ordering: the broker's keys are polled (bounded) until dora's session is gone, then a broadcast marks that no second leave followed. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d143_action_cable_members_of_a_killed_server_leave_once() {
    rb::rust_only();
    let scope = services::redis().scope("d143kill");
    let mut one = start(&scope);
    let two = start(&scope);
    let three = start(&scope);
    let stream = scope.name("room");

    let (mut dora, dora_sid) = connect(&one);
    let id = ext::subscribe(&mut dora, &stream);
    let (mut bob, _) = connect(&two);
    ext::subscribe(&mut bob, &stream);
    let (mut cleo, _) = connect(&three);
    ext::subscribe(&mut cleo, &stream);
    scope.wait_numsub(&stream, 3, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));

    for (client, user, name) in [(&mut dora, "dora", "Dora"), (&mut bob, "bob", "Bob"), (&mut cleo, "cleo", "Cleo")] {
        join(client, &id, user, name);
        members(client, &id);
    }
    assert_eq!(vec![member("bob", "Bob"), member("cleo", "Cleo"), member("dora", "Dora")], members(&mut cleo, &id).0);
    ext::broadcast(&two, &stream, "joined");
    for client in [&mut bob, &mut cleo] {
        let events = events_before(client, "joined");
        assert!(events.iter().all(|e| e["message"]["type"] == "join"), "{events:?}");
    }

    ext::kill_hard(&mut one);
    drop(dora);

    // The leave comes once the TTL has passed, on both survivors.
    assert_eq!(left(&id, "dora"), next_event(&mut bob, EXPIRY_DEADLINE));
    assert_eq!(left(&id, "dora"), next_event(&mut cleo, EXPIRY_DEADLINE));
    wait_session_gone(&scope, &stream, &dora_sid);
    ext::broadcast(&three, &stream, "after");
    for client in [&mut bob, &mut cleo] {
        assert_eq!(Vec::<Value>::new(), events_before(client, "after"), "one leave, no leave for bob or cleo");
    }
    assert_eq!(vec![member("bob", "Bob"), member("cleo", "Cleo")], members(&mut bob, &id).0);
}
