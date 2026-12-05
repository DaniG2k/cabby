//! Remote disconnects kept by a broker (D-084, Cabby only): the later time
//! of those written stays, and every broker on one store reads it. The same
//! cases run against every broker that keeps them; `a` and `b` are two
//! brokers on one store.

use std::sync::Barrier;

use cabby_core::broker::{Broker, revocation_key};

/// A wall-clock time (unix microseconds) the cases write around.
pub const AT: i64 = 1_800_000_000_000_000;

/// Identifiers as an application sends them: JSON, with characters some
/// stores do not take in keys (braces, quotes, colons, slashes).
pub fn identifiers(tag: &str, user: &str) -> String {
    format!(r#"{{"user":"gid://app/User/{tag}-{user}"}}"#)
}

/// The NATS subject a KV put of the remote disconnect of `identifiers`
/// publishes on: the bucket `_cabby_revocations_`, keyed by the SHA-256 (hex)
/// of the identifiers.
pub fn nats_subject(identifiers: &str) -> String {
    format!("$KV._cabby_revocations_.{}", revocation_key(identifiers))
}

/// What `a` writes `b` reads; a write of an earlier time (a server that got
/// the command later, with a slower clock) leaves the later one; a later
/// time replaces it. Other identifiers have none; identifiers of 16 KiB are
/// kept as well.
pub fn keeps_the_later_time(a: &dyn Broker, b: &dyn Broker, tag: &str) {
    let (x, y) = (identifiers(tag, "x"), identifiers(tag, "y"));
    assert_eq!(None, b.revoked_at(&x).expect("read"), "nothing kept yet");
    a.record_revocation(&x, AT + 5).expect("write");
    assert_eq!(Some(AT + 5), b.revoked_at(&x).expect("read"), "read by another server");
    b.record_revocation(&x, AT).expect("write");
    assert_eq!(Some(AT + 5), a.revoked_at(&x).expect("read"), "the later time stays");
    b.record_revocation(&x, AT + 9).expect("write");
    assert_eq!(Some(AT + 9), a.revoked_at(&x).expect("read"), "a later time replaces it");
    a.record_revocation(&x, AT + 9).expect("the same write again");
    assert_eq!(Some(AT + 9), b.revoked_at(&x).expect("read"));
    assert_eq!(None, a.revoked_at(&y).expect("read"), "other identifiers");

    // Identifiers of any length (a large signed token, say) are kept too.
    let long = identifiers(tag, &"t".repeat(16 * 1024));
    a.record_revocation(&long, AT).expect("write");
    assert_eq!(Some(AT), b.revoked_at(&long).expect("read"), "long identifiers");
}

/// `threads` writes of one identifiers at the same moment, each a different
/// time, spread over `a` and `b`: the latest stays.
pub fn keeps_the_later_time_at_the_same_moment(a: &dyn Broker, b: &dyn Broker, tag: &str, threads: usize) {
    let x = identifiers(tag, "race");
    let barrier = Barrier::new(threads);
    std::thread::scope(|s| {
        for i in 0..threads {
            let (broker, barrier, x) = (if i % 2 == 0 { a } else { b }, &barrier, &x);
            s.spawn(move || {
                barrier.wait();
                broker.record_revocation(x, AT + i as i64).expect("write");
            });
        }
    });
    assert_eq!(Some(AT + threads as i64 - 1), a.revoked_at(&x).expect("read"), "the latest of {threads} writes");
}
