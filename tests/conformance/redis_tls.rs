//! Deviation D-138: connections to Redis over TLS (`rediss://`, `valkeys://`)
//! check the server's certificate unless `--redis_tls_verify=false`. AnyCable
//! does not check it unless `--redis_tls_verify` is set.
//!
//! Each scenario runs a Redis server that accepts TLS (alone, behind a
//! Sentinel, or as a three-node Redis Cluster), in a container of its own,
//! with certificates made for the test (`cabby_testkit::tls_redis`), and
//! observes Redis pub/sub, the Redis broadcaster (`redis`) and the Redis
//! Streams broadcaster (`redisx`) through the server's log and the server's
//! state in Redis. On Cabby, the Redis broker is observed too: it publishes
//! what it stores (D-144), and its background thread keeps a member's
//! presence, on the broker's own connection. The certificate verification of each server is the one its
//! defaults or the scenario's settings give; on Go the default does not
//! verify, so the Go arm expects connections that Cabby refuses.
//!
//! `SSL_CERT_FILE` names the CA bundle Cabby reads in place of the system
//! trust store: the test CA to stand for a CA the system trusts, another CA
//! otherwise, so that the host's own trust store does not matter.

use std::time::{Duration, Instant};

use cabby_testkit::cable_client::CableClient;
use cabby_testkit::delivery_order as order;
use cabby_testkit::fault_proxy::FaultProxy;
use cabby_testkit::raw_http;
use cabby_testkit::services::Resp;
use cabby_testkit::sut::{ConfigFile, Sut};
use cabby_testkit::tls_redis::{
    Announce, CLUSTER_NODES, MASTER_SET, TlsClusterOptions, TlsRedis, TlsRedisCluster, TlsRedisOptions,
};
use serde_json::json;

const DEADLINE: Duration = Duration::from_secs(20);

/// The startup warning for TLS without verification (both servers).
const UNVERIFIED: &str = "Redis server TLS certificate is not verified";

fn cabby() -> bool {
    matches!(cabby_testkit::backend(), cabby_testkit::Backend::Rust)
}

/// How one of the server's Redis connections went.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    Connected,
    /// The `error` of the server's `failed to connect to Redis` record.
    Failed(String),
}

use Outcome::{Connected, Failed};

fn options(names: &[&str]) -> TlsRedisOptions {
    TlsRedisOptions { server_names: names.iter().map(|n| (*n).to_owned()).collect(), ..TlsRedisOptions::default() }
}

/// Starts a server with Redis pub/sub on `redis_args` and `extra`.
fn start(redis_args: &[String], extra: &[&str], env: &[(&str, &str)]) -> Sut {
    let mut args: Vec<&str> = vec!["--pubsub=redis", "--disconnect_mode=never"];
    args.extend(redis_args.iter().map(String::as_str));
    args.extend_from_slice(extra);
    Sut::try_start(&args, env).unwrap_or_else(|e| panic!("{e:#}"))
}

/// The value of `error="..."` in a log line.
fn error_attr(line: &str) -> Option<String> {
    let rest = &line[line.find("error=\"")? + 7..];
    let mut out = String::new();
    let mut chars = rest.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => out.push(chars.next()?),
            '"' => return Some(out),
            c => out.push(c),
        }
    }
    None
}

/// The outcome of the first connection whose lines carry the token `marker`
/// (`context=pubsub`, `provider=redis`, `provider=redisx`), if there is one yet:
/// connected (a line with `success`) or `failed to connect to Redis`.
fn outcome_in(out: &str, marker: &str, success: Option<&str>) -> Option<Outcome> {
    out.lines().filter(|l| l.split_whitespace().any(|t| t == marker)).find_map(|l| {
        if success.is_some_and(|s| l.contains(s)) {
            Some(Connected)
        } else if l.contains("failed to connect to Redis") {
            Some(Failed(error_attr(l).unwrap_or_default()))
        } else {
            None
        }
    })
}

/// Waits (bounded) for `probe` to give an outcome.
fn wait(sut: &Sut, what: &str, probe: impl Fn(&str) -> Option<Outcome>) -> Outcome {
    let deadline = Instant::now() + DEADLINE;
    loop {
        let out = sut.process.output();
        if let Some(outcome) = probe(&out) {
            return outcome;
        }
        sut.process.propagate_pending();
        assert!(Instant::now() < deadline, "no outcome for {what} within {DEADLINE:?}. Output:\n{out}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// How Redis pub/sub connected.
fn pubsub(sut: &Sut) -> Outcome {
    wait(sut, "Redis pub/sub", |out| outcome_in(out, "context=pubsub", Some("INF connected ")))
}

/// How the Redis broadcaster (`redis`, PUBLISH) connected.
fn broadcaster(sut: &Sut) -> Outcome {
    wait(sut, "the Redis broadcaster", |out| outcome_in(out, "provider=redis", Some("subscribed to Redis channel")))
}

/// A TLS Redis server or cluster, observed through its plain ports.
trait Observed {
    fn command(&self, args: &[&str]) -> Option<Resp>;

    /// Whether the Redis Streams broadcaster's consumer group has a consumer.
    fn streams_consumer(&self) -> bool {
        self.command(&["XINFO", "CONSUMERS", "__anycable__", "bx"]).is_some_and(|c| !c.items().is_empty())
    }
}

impl Observed for TlsRedis {
    fn command(&self, args: &[&str]) -> Option<Resp> {
        TlsRedis::command(self, args).ok()
    }
}

impl Observed for TlsRedisCluster {
    fn command(&self, args: &[&str]) -> Option<Resp> {
        TlsRedisCluster::command(self, args).ok()
    }
}

/// How the Redis Streams broadcaster (`redisx`) connected: its consumer in
/// Redis, or its error in the log.
fn streams_broadcaster(sut: &Sut, redis: &impl Observed) -> Outcome {
    wait(sut, "the Redis Streams broadcaster", |out| {
        if redis.streams_consumer() {
            return Some(Connected);
        }
        outcome_in(out, "provider=redisx", None)
    })
}

/// The outcomes of pub/sub, the Redis broadcaster and the Redis Streams
/// broadcaster of a server started with `extra`.
fn three_connections(redis: &impl Observed, url: &str, extra: &[&str], env: &[(&str, &str)]) -> (Sut, [Outcome; 3]) {
    let mut args = vec![format!("--redis_url={url}"), "--broadcast_adapter=redis,redisx".to_owned()];
    args.extend(extra.iter().map(|s| (*s).to_owned()));
    let sut = start(&args, &[], env);
    let outcomes = [pubsub(&sut), broadcaster(&sut), streams_broadcaster(&sut, redis)];
    (sut, outcomes)
}

fn warns(sut: &Sut) -> bool {
    sut.process.output().contains(UNVERIFIED)
}

/// regression-for: redis/config_test.go#TestTLS
/// note: Deviation D-138: a Redis server whose certificate is issued for the URL's host (DNS:localhost) by a CA the system trust store holds (SSL_CERT_FILE names the test CA) is reached by Redis pub/sub, the Redis broadcaster and the Redis Streams broadcaster with no TLS setting.
/// note: Cabby verifies the certificate and logs no TLS warning; Go does not verify it (its default) and warns that it is not verified.
#[test]
fn deviation_d138_a_trusted_certificate_connects_by_default() {
    let redis = TlsRedis::start("d138-trusted", &options(&["DNS:localhost"]));
    let ca = redis.pki.ca();
    let (sut, outcomes) = three_connections(&redis, &redis.url("localhost"), &[], &[("SSL_CERT_FILE", &ca)]);
    assert_eq!([Connected, Connected, Connected], outcomes, "{}", sut.process.output());
    assert_eq!(!cabby(), warns(&sut), "{}", sut.process.output());
}

/// regression-for: redis/config_test.go#TestTLS
/// note: Deviation D-138: a certificate signed by a CA neither the trust store (SSL_CERT_FILE names another CA) nor --redis_tls_ca_cert_path holds: on Cabby, pub/sub and both Redis broadcasters fail to connect (failed to connect to Redis, error="invalid peer certificate: UnknownIssuer"); Go connects without verifying.
/// note: With --redis_tls_verify=false both servers connect, and both warn that the certificate is not verified.
#[test]
fn deviation_d138_an_untrusted_certificate_is_refused_by_default() {
    let redis = TlsRedis::start("d138-untrusted", &options(&["DNS:localhost"]));
    let other = redis.pki.other_ca();
    let env = [("SSL_CERT_FILE", other.as_str())];
    let url = redis.url("localhost");

    let (sut, outcomes) = three_connections(&redis, &url, &[], &env);
    let refused = Failed("invalid peer certificate: UnknownIssuer".to_owned());
    let expected =
        if cabby() { [refused.clone(), refused.clone(), refused] } else { [Connected, Connected, Connected] };
    assert_eq!(expected, outcomes, "{}", sut.process.output());
    assert_eq!(!cabby(), warns(&sut), "{}", sut.process.output());
    drop(sut);

    let (sut, outcomes) = three_connections(&redis, &url, &["--redis_tls_verify=false"], &env);
    assert_eq!([Connected, Connected, Connected], outcomes, "{}", sut.process.output());
    assert!(warns(&sut), "{}", sut.process.output());
}

/// regression-for: redis/config_test.go#TestTLSCACert
/// note: Deviation D-138: a certificate signed by a private CA connects with --redis_tls_ca_cert_path naming that CA (the trust store holds another CA): pub/sub and both Redis broadcasters connect on both servers; Cabby verifies (no TLS warning), Go does not verify by default (it warns).
#[test]
fn deviation_d138_a_private_ca_is_used_with_redis_tls_ca_cert_path() {
    let redis = TlsRedis::start("d138-private-ca", &options(&["DNS:localhost"]));
    let (ca, other) = (redis.pki.ca(), redis.pki.other_ca());
    let ca_flag = format!("--redis_tls_ca_cert_path={ca}");
    let (sut, outcomes) =
        three_connections(&redis, &redis.url("localhost"), &[ca_flag.as_str()], &[("SSL_CERT_FILE", &other)]);
    assert_eq!([Connected, Connected, Connected], outcomes, "{}", sut.process.output());
    assert_eq!(!cabby(), warns(&sut), "{}", sut.process.output());
}

/// regression-for: redis/config_test.go#TestTLS
/// note: Deviation D-138: the URL names 127.0.0.1 and the certificate is issued for DNS:localhost only (by the CA given with --redis_tls_ca_cert_path). Cabby refuses it by default (error="invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"localhost\")"); Go connects without verifying.
/// note: With --redis_tls_verify=true Go refuses it too (x509: cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs), and so does Cabby.
#[test]
fn deviation_d138_a_name_mismatch_is_refused_by_default() {
    let redis = TlsRedis::start("d138-mismatch", &options(&["DNS:localhost"]));
    let ca_flag = format!("--redis_tls_ca_cert_path={}", redis.pki.ca());
    let url = format!("--redis_url={}", redis.url("127.0.0.1"));
    let mismatch = "invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"localhost\")";

    let sut = start(&[url.clone(), ca_flag.clone()], &["--broadcast_adapter=http"], &[]);
    let expected = if cabby() { Failed(mismatch.to_owned()) } else { Connected };
    assert_eq!(expected, pubsub(&sut), "{}", sut.process.output());
    drop(sut);

    let sut = start(&[url, ca_flag], &["--broadcast_adapter=http", "--redis_tls_verify=true"], &[]);
    let go_mismatch = "tls: failed to verify certificate: x509: cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs";
    let expected = if cabby() { mismatch } else { go_mismatch };
    assert_eq!(Failed(expected.to_owned()), pubsub(&sut), "{}", sut.process.output());
}

/// regression-for: redis/config_test.go#TestTLSFullMutualTLS
/// regression-for: redis/config_test.go#TestTLSMutualTLS
/// note: Deviation D-138: a server that requires a client certificate signed by the test CA. With --redis_tls_client_cert_path/--redis_tls_client_key_path and the CA, pub/sub and both Redis broadcasters connect on both servers with verification on (--redis_tls_verify=true on Go; Cabby's default) and with --redis_tls_verify=false; without a client certificate, pub/sub fails to connect on both.
#[test]
fn deviation_d138_mutual_tls_with_verification_on_and_off() {
    let redis = TlsRedis::start("d138-mtls", &TlsRedisOptions { client_auth: true, ..options(&["DNS:localhost"]) });
    let (cert, key) = redis.pki.client();
    let flags = [
        format!("--redis_tls_ca_cert_path={}", redis.pki.ca()),
        format!("--redis_tls_client_cert_path={cert}"),
        format!("--redis_tls_client_key_path={key}"),
    ];
    let url = redis.url("localhost");
    for verify in ["--redis_tls_verify=true", "--redis_tls_verify=false"] {
        let extra: Vec<&str> = flags.iter().map(String::as_str).chain([verify]).collect();
        let (sut, outcomes) = three_connections(&redis, &url, &extra, &[]);
        assert_eq!([Connected, Connected, Connected], outcomes, "{verify}: {}", sut.process.output());
    }

    let sut = start(&[format!("--redis_url={url}"), flags[0].clone()], &["--broadcast_adapter=http"], &[]);
    assert!(matches!(pubsub(&sut), Failed(_)), "{}", sut.process.output());
}

/// regression-for: redis/config_test.go#TestTLS
/// note: Deviation D-138 (with D-069): the Redis broker verifies the certificate by default. A certificate no trusted CA signed stops the server at startup (failed to start broker, cause: failed to start the Redis broker, cause: invalid peer certificate: UnknownIssuer); with --redis_tls_ca_cert_path the broker is ready, and with --redis_tls_verify=false it is ready and the server warns that the certificate is not verified.
/// note: With Redis pub/sub on the same Redis, the broker's broadcast script publishes what it stores (D-144) over the broker's verified connection: a broadcast reaches a subscriber with its offset, and the subscriber's presence is listed and kept past the presence TTL by the broker's touches, and its leave is announced, with --redis_tls_ca_cert_path and with --redis_tls_verify=false.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d138_the_redis_broker_verifies_by_default() {
    cabby_testkit::redis_broker::rust_only();
    let redis = TlsRedis::start("d138-broker", &options(&["DNS:localhost"]));
    let other = redis.pki.other_ca();
    let env = [("SSL_CERT_FILE", other.as_str())];
    let url = redis.url("localhost");

    let failed = broker_start_error(&redis_url(&url), &[], &env);
    assert!(
        failed.contains("failed to start broker, cause: failed to start the Redis broker, cause: invalid peer certificate: UnknownIssuer"),
        "{failed}"
    );

    let ca_flag = format!("--redis_tls_ca_cert_path={}", redis.pki.ca());
    for extra in [ca_flag.as_str(), "--redis_tls_verify=false"] {
        let sut = publishing_broker(&redis_url(&url), &[extra], &env);
        assert_eq!(extra == "--redis_tls_verify=false", warns(&sut), "{}", sut.process.output());
    }
}

/// The arguments of a server with the Redis broker and Redis pub/sub on the
/// Redis of `redis`, HTTP broadcasts, public streams and a short presence
/// TTL, plus `extra`.
fn broker_args(redis: &[String], extra: &[&str]) -> Vec<String> {
    let mut args: Vec<String> = redis.to_vec();
    args.extend([
        "--broker=redis".to_owned(),
        "--pubsub=redis".to_owned(),
        "--broadcast_adapter=http".to_owned(),
        "--norpc".to_owned(),
        "--noauth".to_owned(),
        "--public_streams".to_owned(),
        PRESENCE_TTL.to_owned(),
    ]);
    args.extend(extra.iter().map(|s| (*s).to_owned()));
    args
}

/// `--redis_url=<url>`.
fn redis_url(url: &str) -> Vec<String> {
    vec![format!("--redis_url={url}")]
}

/// The error of a server with [`broker_args`] that stops at startup.
fn broker_start_error(redis: &[String], extra: &[&str], env: &[(&str, &str)]) -> String {
    let failed = Sut::try_start(&as_str(&broker_args(redis, extra)), env).map(|_| ());
    format!("{:#}", failed.expect_err("the server stops at startup"))
}

/// A server with [`broker_args`] whose broker is ready and publishes to
/// Redis pub/sub (D-144): a broadcast reaches a subscriber with the offset the
/// broker stored it at, and the subscriber's presence is listed and kept
/// past the presence TTL by the broker's touches (its background thread, on
/// the broker's connection).
fn publishing_broker(redis: &[String], extra: &[&str], env: &[(&str, &str)]) -> Sut {
    let (sut, ready) = broker_server(redis, extra, env);
    assert!(ready.contains(", publishing to Redis pub/sub)"), "{ready}");

    let (stream, data) = ("d138-published", order::data("tls", 0, 1));
    let mut client = order::cable_subscriber(&sut, &order::pubsub_identifier(stream));
    order::http_broadcast(&sut, stream, &data);
    let received = order::receive_cable(&mut client, 1);
    let want = serde_json::from_str::<serde_json::Value>(&data).expect("JSON");
    assert_eq!(&want, &received[0].data, "{received:?}");
    assert!(received[0].offset > 0, "the broker stored it: {received:?}");
    assert_presence_kept(&mut client, &order::pubsub_identifier(stream));
    sut
}

/// A server with [`broker_args`] once its broker is ready and its broadcast
/// port listens, and the broker's ready line.
fn broker_server(redis: &[String], extra: &[&str], env: &[(&str, &str)]) -> (Sut, String) {
    let mut sut = Sut::try_start(&as_str(&broker_args(redis, extra)), env).unwrap_or_else(|e| panic!("{e:#}"));
    let ready = sut
        .process
        .wait_output(DEADLINE, |out| {
            out.lines().find(|l| l.contains("Redis broker is ready (Redis ")).map(str::to_owned)
        })
        .unwrap_or_else(|e| panic!("{e:#}"));
    let broadcasts = std::net::SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    sut.process.wait_listening(broadcasts, DEADLINE).unwrap_or_else(|e| panic!("{e:#}"));
    (sut, ready)
}

/// Presence TTL of the servers with the Redis broker: touches every second.
const PRESENCE_TTL: &str = "--presence_ttl=2";

/// The users the client's server lists in `identifier`'s presence.
fn presence_users(client: &mut CableClient, identifier: &str) -> Vec<String> {
    client.send(&json!({"command": "presence", "identifier": identifier}));
    let deadline = Instant::now() + DEADLINE;
    loop {
        let m = client.receive_within(deadline.saturating_duration_since(Instant::now())).expect("presence reply");
        if m["type"] == "presence" && m["message"]["type"] == "info" {
            let records = m["message"]["records"].as_array().map(Vec::as_slice).unwrap_or_default();
            return records.iter().filter_map(|r| r["id"].as_str().map(str::to_owned)).collect();
        }
    }
}

/// Joins `identifier`'s presence and checks that the server lists the user,
/// and still does after twice the presence TTL; then leaves, and waits for
/// the leave's announcement. A user left behind would leave once its client
/// is gone, announced in the stream to the scenario's next subscriber, or
/// later by the presence expiry should the scenario make Redis fail.
fn assert_presence_kept(client: &mut CableClient, identifier: &str) {
    let join = json!({"command": "join", "identifier": identifier, "presence": {"id": "alice", "info": {}}});
    client.send(&join);
    assert_eq!(vec!["alice"], presence_users(client, identifier));
    std::thread::sleep(Duration::from_secs(4));
    assert_eq!(vec!["alice"], presence_users(client, identifier), "kept by the broker's touches");
    client.send(&json!({"command": "leave", "identifier": identifier}));
    let deadline = Instant::now() + DEADLINE;
    loop {
        let m = client.receive_within(deadline.saturating_duration_since(Instant::now())).expect("alice's leave");
        if m["type"] == "presence" && m["message"]["type"] == "leave" {
            return;
        }
    }
}

fn as_str(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}

/// A server reaching the master of [`MASTER_SET`] through `redis`'s Sentinel,
/// addressed as `rediss://<sentinel_host>:<port>` (plain to the Sentinel, TLS
/// to the master), with pub/sub only.
fn through_sentinel(redis: &TlsRedis, sentinel_host: &str, extra: &[&str]) -> Sut {
    let mut all = vec!["--broadcast_adapter=http"];
    all.extend_from_slice(extra);
    start(&sentinel_args(redis, sentinel_host), &all, &[])
}

/// `--redis_sentinels=rediss://<sentinel_host>:<port>` and the master's name.
fn sentinel_args(redis: &TlsRedis, sentinel_host: &str) -> Vec<String> {
    vec![
        format!("--redis_sentinels={}", redis.sentinels_url(sentinel_host)),
        format!("--redis_url=redis://{MASTER_SET}"),
    ]
}

/// regression-for: redis/config_test.go#TestSentinel
/// note: Deviation D-138: a real Redis Sentinel (plain) gives its master's address as 127.0.0.1; the master's certificate is issued for DNS:localhost, the host of the first --redis_sentinels address (rediss://localhost:<port>), by the CA given with --redis_tls_ca_cert_path.
/// note: Cabby verifies the master's certificate by default and accepts it for the first Sentinel's host (it is not valid for the address the Sentinel gives); Go does not check it by default. Pub/sub connects on both, in both cases. On Cabby the Redis broker reaches the master the same way: it is ready and publishes, and a member's presence is listed and kept by its touches.
#[test]
fn deviation_d138_sentinel_master_certificate_for_the_first_sentinel_host() {
    let redis = TlsRedis::start(
        "d138-sentinel-host",
        &TlsRedisOptions { sentinel: Some(Announce::Ip), ..options(&["DNS:localhost"]) },
    );
    let ca_flag = format!("--redis_tls_ca_cert_path={}", redis.pki.ca());
    for extra in [vec![ca_flag.as_str()], vec![ca_flag.as_str(), "--redis_tls_verify=true"]] {
        let sut = through_sentinel(&redis, "localhost", &extra);
        assert_eq!(Connected, pubsub(&sut), "{extra:?}: {}", sut.process.output());
        drop(sut);
        if cabby() {
            drop(publishing_broker(&sentinel_args(&redis, "localhost"), &extra, &[]));
        }
    }
}

/// regression-for: redis/config_test.go#TestSentinel
/// note: Deviation D-138: a real Redis Sentinel with announce-hostnames gives its master's address as localhost; the master's certificate is issued for DNS:localhost, and --redis_sentinels names the Sentinel by IP (rediss://127.0.0.1:<port>), with the CA given by --redis_tls_ca_cert_path.
/// note: Cabby verifies the master's certificate by default against the address the Sentinel gives, and connects; by default Go connects without checking.
#[test]
fn deviation_d138_sentinel_master_certificate_for_the_address_the_sentinel_gives() {
    let redis = TlsRedis::start(
        "d138-sentinel-announced",
        &TlsRedisOptions { sentinel: Some(Announce::Hostname), ..options(&["DNS:localhost"]) },
    );
    let ca_flag = format!("--redis_tls_ca_cert_path={}", redis.pki.ca());
    let sut = through_sentinel(&redis, "127.0.0.1", &[ca_flag.as_str()]);
    assert_eq!(Connected, pubsub(&sut), "{}", sut.process.output());
    drop(sut);

    let sut = through_sentinel(&redis, "127.0.0.1", &[ca_flag.as_str(), "--redis_tls_verify=true"]);
    let expected = if cabby() {
        Connected
    } else {
        Failed("tls: failed to verify certificate: x509: cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs".to_owned())
    };
    assert_eq!(expected, pubsub(&sut), "{}", sut.process.output());
}

/// regression-for: redis/config_test.go#TestSentinel
/// note: Deviation D-138: the master's certificate is issued for DNS:redis.test only, neither the address the Sentinel gives (127.0.0.1) nor the first Sentinel's host (localhost). Cabby refuses it by default (error="invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"redis.test\")"); Go connects without checking, and refuses it with --redis_tls_verify=true.
#[test]
fn deviation_d138_sentinel_master_certificate_for_another_name_is_refused() {
    let redis = TlsRedis::start(
        "d138-sentinel-other",
        &TlsRedisOptions { sentinel: Some(Announce::Ip), ..options(&["DNS:redis.test"]) },
    );
    let ca_flag = format!("--redis_tls_ca_cert_path={}", redis.pki.ca());
    let cabby_error = "invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"redis.test\")";

    let sut = through_sentinel(&redis, "localhost", &[ca_flag.as_str()]);
    let expected = if cabby() { Failed(cabby_error.to_owned()) } else { Connected };
    assert_eq!(expected, pubsub(&sut), "{}", sut.process.output());
    drop(sut);

    let sut = through_sentinel(&redis, "localhost", &[ca_flag.as_str(), "--redis_tls_verify=true"]);
    let go_error = "tls: failed to verify certificate: x509: certificate is valid for redis.test, not localhost";
    let expected = if cabby() { cabby_error } else { go_error };
    assert_eq!(Failed(expected.to_owned()), pubsub(&sut), "{}", sut.process.output());
}

/// regression-for: redis/config_test.go#TestTLSFullMutualTLS
/// regression-for: redis/config_test.go#TestSentinel
/// note: Deviation D-138: through a real Redis Sentinel, a master that requires a client certificate gets the one of --redis_tls_client_cert_path/--redis_tls_client_key_path with --redis_tls_verify=false as with verification on (Cabby's default; --redis_tls_verify=true on Go): pub/sub connects on both servers in both cases, and on Cabby the Redis broker is ready, publishes and keeps a member's presence.
#[test]
fn deviation_d138_sentinel_master_mutual_tls_with_verification_on_and_off() {
    let redis = TlsRedis::start(
        "d138-sentinel-mtls",
        &TlsRedisOptions { sentinel: Some(Announce::Ip), client_auth: true, ..options(&["DNS:localhost"]) },
    );
    let (cert, key) = redis.pki.client();
    let flags = [
        format!("--redis_tls_ca_cert_path={}", redis.pki.ca()),
        format!("--redis_tls_client_cert_path={cert}"),
        format!("--redis_tls_client_key_path={key}"),
    ];
    for verify in ["--redis_tls_verify=false", "--redis_tls_verify=true"] {
        let extra: Vec<&str> = flags.iter().map(String::as_str).chain([verify]).collect();
        let sut = through_sentinel(&redis, "localhost", &extra);
        assert_eq!(Connected, pubsub(&sut), "{verify}: {}", sut.process.output());
        drop(sut);
        if cabby() {
            drop(publishing_broker(&sentinel_args(&redis, "localhost"), &extra, &[]));
        }
    }
}

// --- Redis Cluster ---

/// Cluster options with every node's certificate issued for `names`.
fn cluster_options(names: &[&str]) -> TlsClusterOptions {
    let names: Vec<String> = names.iter().map(|n| (*n).to_owned()).collect();
    TlsClusterOptions { node_names: std::array::from_fn(|_| names.clone()), ..TlsClusterOptions::default() }
}

/// regression-for: redis/config_test.go#TestCluster
/// regression-for: redis/config_test.go#TestTLS
/// note: Deviation D-138: a three-node Redis Cluster over TLS (the nodes announce 127.0.0.1 and give TLS clients their TLS ports; the cluster bus uses TLS), each node's certificate issued for DNS:localhost and IP:127.0.0.1 by a CA the system trust store holds (SSL_CERT_FILE names the test CA), and --redis_url naming the three nodes by address. Redis pub/sub, the Redis broadcaster and the Redis Streams broadcaster connect on both servers with no TLS setting.
/// note: Cabby verifies each node's certificate, against the address in the URL for the nodes it is given and against the address a node announces for the nodes the cluster names, and logs no TLS warning; Go does not verify (its default) and warns. On Cabby the Redis broker on the cluster is ready and publishes to Redis pub/sub: a broadcast reaches a subscriber with its offset, and the subscriber's presence is listed and kept past the presence TTL by the broker's touches.
#[test]
fn deviation_d138_cluster_node_certificates_for_their_addresses_connect() {
    let cluster = TlsRedisCluster::start("d138-cluster", &cluster_options(&["DNS:localhost", "IP:127.0.0.1"]));
    let ca = cluster.pki.ca();
    let env = [("SSL_CERT_FILE", ca.as_str())];
    let urls = cluster.urls("127.0.0.1");
    let (sut, outcomes) = three_connections(&cluster, &urls, &[], &env);
    assert_eq!([Connected, Connected, Connected], outcomes, "{}", sut.process.output());
    assert_eq!(!cabby(), warns(&sut), "{}", sut.process.output());
    drop(sut);

    if cabby() {
        let sut = publishing_broker(&redis_url(&urls), &[], &env);
        assert!(!warns(&sut), "{}", sut.process.output());
    }
}

/// regression-for: redis/config_test.go#TestCluster
/// regression-for: redis/config_test.go#TestTLS
/// note: Deviation D-138: every node's certificate is issued for DNS:redis.test only, not for 127.0.0.1, the address in --redis_url (by the CA given with --redis_tls_ca_cert_path). Cabby refuses it at startup: pub/sub and the Redis broadcaster fail to connect (error="invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"redis.test\")"); all three keep retrying. The Redis Streams broadcaster's error names the node and the name its certificate must carry (error="Redis Cluster node 127.0.0.1:<port>: invalid peer certificate: ...; its certificate must be valid for 127.0.0.1, the host of its --redis_url address"), and the Redis broker stops the server with the same text (failed to start broker, cause: failed to start the Redis broker, cause: Redis Cluster node ...). Go connects without verifying.
/// note: With --redis_tls_verify=false both servers connect and warn that the certificate is not verified, and Cabby's Redis broker is ready, publishes and keeps a member's presence. With --redis_tls_verify=true Go refuses it too (x509: cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs).
#[test]
fn deviation_d138_cluster_certificate_for_another_name_is_refused() {
    let cluster = TlsRedisCluster::start("d138-cluster-other", &cluster_options(&["DNS:redis.test"]));
    let ca_flag = format!("--redis_tls_ca_cert_path={}", cluster.pki.ca());
    let urls = cluster.urls("127.0.0.1");
    let mismatch = "invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"redis.test\")";

    let (sut, outcomes) = three_connections(&cluster, &urls, &[ca_flag.as_str()], &[]);
    let refused = Failed(mismatch.to_owned());
    let named = format!(
        "Redis Cluster node 127.0.0.1:{}: {mismatch}; its certificate must be valid for 127.0.0.1, the host of its --redis_url address",
        cluster.tls_port(0)
    );
    let cluster_refused = Failed(named.clone());
    let expected =
        if cabby() { [refused.clone(), refused, cluster_refused] } else { [Connected, Connected, Connected] };
    assert_eq!(expected, outcomes, "{}", sut.process.output());
    drop(sut);

    let verify = if cabby() { None } else { Some("--redis_tls_verify=true") };
    if let Some(verify) = verify {
        let (sut, outcomes) = three_connections(&cluster, &urls, &[ca_flag.as_str(), verify], &[]);
        let go_refused = Failed(
            "tls: failed to verify certificate: x509: cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs".to_owned(),
        );
        assert_eq!(go_refused, outcomes[0], "{}", sut.process.output());
    } else {
        let failed = broker_start_error(&redis_url(&urls), &[ca_flag.as_str()], &[]);
        assert!(
            failed
                .contains(&format!("failed to start broker, cause: failed to start the Redis broker, cause: {named}")),
            "{failed}"
        );
    }

    let (sut, outcomes) = three_connections(&cluster, &urls, &[ca_flag.as_str(), "--redis_tls_verify=false"], &[]);
    assert_eq!([Connected, Connected, Connected], outcomes, "{}", sut.process.output());
    assert!(warns(&sut), "{}", sut.process.output());
    drop(sut);
    if cabby() {
        let sut = publishing_broker(&redis_url(&urls), &[ca_flag.as_str(), "--redis_tls_verify=false"], &[]);
        assert!(warns(&sut), "{}", sut.process.output());
    }
}

/// regression-for: redis/config_test.go#TestCluster
/// regression-for: redis/config_test.go#TestTLS
/// note: Deviation D-138: every node's certificate is issued for DNS:localhost only, the host in --redis_url (rediss://localhost:<port> for each node), while the nodes announce 127.0.0.1. Cabby checks a node the cluster names against the address it announces: pub/sub and the Redis broadcaster, which use the nodes of the URL, connect; the Redis Streams broadcaster fails to connect, and keeps retrying, with error="Redis Cluster node 127.0.0.1:<port>: invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"localhost\"); its certificate must be valid for 127.0.0.1, the address the node announces", and the Redis broker stops the server with the same text.
/// note: On Go the case runs with --redis_tls_verify=true.
#[test]
fn deviation_d138_cluster_node_certificate_for_the_url_host_only() {
    let cluster = TlsRedisCluster::start("d138-cluster-url-host", &cluster_options(&["DNS:localhost"]));
    let ca_flag = format!("--redis_tls_ca_cert_path={}", cluster.pki.ca());
    let urls = cluster.urls("localhost");
    let named = format!(
        "Redis Cluster node 127.0.0.1:{}: invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"localhost\"); its certificate must be valid for 127.0.0.1, the address the node announces",
        cluster.tls_port(0)
    );
    let verify = if cabby() { None } else { Some("--redis_tls_verify=true") };
    let extra: Vec<&str> = [Some(ca_flag.as_str()), verify].into_iter().flatten().collect();
    let (sut, outcomes) = three_connections(&cluster, &urls, &extra, &[]);
    let expected =
        if cabby() { [Connected, Connected, Failed(named.clone())] } else { [Connected, Connected, Connected] };
    assert_eq!(expected, outcomes, "{}", sut.process.output());
    drop(sut);

    if cabby() {
        let failed = broker_start_error(&redis_url(&urls), &[ca_flag.as_str()], &[]);
        assert!(
            failed
                .contains(&format!("failed to start broker, cause: failed to start the Redis broker, cause: {named}")),
            "{failed}"
        );
    }
}

/// regression-for: redis/config_test.go#TestCluster
/// regression-for: redis/config_test.go#TestTLSFullMutualTLS
/// note: Deviation D-138: every node of the cluster requires a client certificate signed by the test CA. With --redis_tls_client_cert_path/--redis_tls_client_key_path and the CA, pub/sub and both Redis broadcasters connect on both servers with verification on (--redis_tls_verify=true on Go; Cabby's default) and with --redis_tls_verify=false, and Cabby's Redis broker is ready, publishes and keeps a member's presence; without a client certificate, pub/sub fails to connect on both.
#[test]
fn deviation_d138_cluster_mutual_tls_with_verification_on_and_off() {
    let options = TlsClusterOptions { client_auth: true, ..cluster_options(&["DNS:localhost", "IP:127.0.0.1"]) };
    let cluster = TlsRedisCluster::start("d138-cluster-mtls", &options);
    let (cert, key) = cluster.pki.client();
    let flags = [
        format!("--redis_tls_ca_cert_path={}", cluster.pki.ca()),
        format!("--redis_tls_client_cert_path={cert}"),
        format!("--redis_tls_client_key_path={key}"),
    ];
    let urls = cluster.urls("127.0.0.1");
    for verify in ["--redis_tls_verify=true", "--redis_tls_verify=false"] {
        let extra: Vec<&str> = flags.iter().map(String::as_str).chain([verify]).collect();
        let (sut, outcomes) = three_connections(&cluster, &urls, &extra, &[]);
        assert_eq!([Connected, Connected, Connected], outcomes, "{verify}: {}", sut.process.output());
        drop(sut);
        if cabby() {
            drop(publishing_broker(&redis_url(&urls), &extra, &[]));
        }
    }

    let sut = start(&[format!("--redis_url={urls}"), flags[0].clone()], &["--broadcast_adapter=http"], &[]);
    assert!(matches!(pubsub(&sut), Failed(_)), "{}", sut.process.output());
}

/// The node that holds a stream's keys in the Redis broker: the one serving
/// the slot of its hash tag (`{s:<stream>}`).
fn stream_slot(cluster: &TlsRedisCluster, stream: &str) -> u16 {
    cluster.keyslot(&format!("{{s:{stream}}}"))
}

/// The status of a broadcast of `data` to `stream` over the server's HTTP
/// broadcast endpoint: 201, or 501 when the broker fails to store it.
fn broadcast_status(sut: &Sut, stream: &str, data: &str) -> u16 {
    let body = serde_json::json!({"stream": stream, "data": data}).to_string();
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    let headers = [("Content-Type", "application/json")];
    raw_http::request(addr, "POST", "/_broadcast", &headers, Some(body.as_bytes()))
        .unwrap_or_else(|e| panic!("broadcast request: {e:#}\nOutput:\n{}", sut.process.output()))
        .status
}

/// Broadcasts `data` to `stream`, which the broker fails to store (the
/// endpoint answers 501); returns the server's error line for it. The server
/// writes the line before it answers, but the test reads its output through
/// a pipe: the line is waited for (bounded).
fn broker_error_for(sut: &mut Sut, stream: &str, data: &str) -> String {
    assert_eq!(501, broadcast_status(sut, stream, data), "{}", sut.process.output());
    let marker = format!("failed to add message to Redis stream: stream={stream}");
    sut.process
        .wait_output(DEADLINE, |out| out.lines().find(|l| l.contains(&marker)).map(str::to_owned))
        .unwrap_or_else(|e| panic!("no {marker:?}: {e:#}"))
}

/// regression-for: redis/config_test.go#TestCluster
/// regression-for: redis/config_test.go#TestTLS
/// note: Deviation D-138 (with D-069): a cluster whose first two nodes hold every slot, with certificates for 127.0.0.1, and a third node with none, whose certificate is issued for DNS:redis.test only (all by the CA given with --redis_tls_ca_cert_path). The Redis broker (--redis_broker_timeout=2) starts and stores broadcasts; then the slot of a stream moves to the third node, so the broker's next broadcast to it is redirected there (MOVED).
/// note: Cabby refuses the third node's certificate, and the Redis client keeps retrying until the broker's operation times out: the broadcast is answered 501 and not stored anywhere (failed to add message to Redis stream: stream=..., cause: operation timed out after 2s; the line does not name the certificate). The server also logs, once for the node however many broadcasts fail, ERR Redis Cluster node refused ... context=redis node=127.0.0.1:<port> error="invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"redis.test\"); its certificate must be valid for 127.0.0.1, the address the node announces". Broadcasts to the other nodes' streams are stored and delivered again once the broker's short back-off after a failure is over. With --redis_tls_verify=false the redirected broadcast is stored on the third node and delivered.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d138_cluster_redirect_to_a_node_with_another_name_is_refused() {
    cabby_testkit::redis_broker::rust_only();
    let mut options = cluster_options(&["IP:127.0.0.1"]);
    options.node_names[CLUSTER_NODES - 1] = vec!["DNS:redis.test".to_owned()];
    options.third_node_empty = true;
    let cluster = TlsRedisCluster::start("d138-cluster-moved", &options);
    let ca_flag = format!("--redis_tls_ca_cert_path={}", cluster.pki.ca());
    let urls = cluster.urls("127.0.0.1");
    let third_node_keys = || cluster.node_command(CLUSTER_NODES - 1, &["DBSIZE"]).ok().and_then(|r| r.as_int());

    let mut sut = publishing_broker(&redis_url(&urls), &[ca_flag.as_str(), "--redis_broker_timeout=2"], &[]);
    let moved = "d138-moved-verified";
    cluster.move_slot_to_third_node(stream_slot(&cluster, moved));
    let line = broker_error_for(&mut sut, moved, &order::data("moved", 0, 1));
    assert!(line.contains("cause: operation timed out after 2s"), "{line}");
    assert_eq!(Some(0), third_node_keys(), "nothing is stored on the third node");
    // The node is named, once, by a check of the nodes' certificates.
    let node = format!("node=127.0.0.1:{}", cluster.tls_port(CLUSTER_NODES - 1));
    let refusals = || -> Vec<String> {
        let out = sut.process.output();
        let refused = |l: &&str| l.contains("ERR Redis Cluster node refused ") && l.contains(&node);
        out.lines().filter(refused).map(str::to_owned).collect()
    };
    let deadline = Instant::now() + DEADLINE;
    while refusals().is_empty() {
        assert!(Instant::now() < deadline, "no refusal of {node}:\n{}", sut.process.output());
        std::thread::sleep(Duration::from_millis(50));
    }
    let line = &refusals()[0];
    let reason = r#"error="invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"redis.test\"); its certificate must be valid for 127.0.0.1, the address the node announces""#;
    assert!(line.contains(reason), "{line}");
    // The other nodes' streams are stored and delivered as before, once the
    // broker's short back-off after a failure is over.
    let mut client = order::cable_subscriber(&sut, &order::pubsub_identifier("d138-published"));
    let deadline = Instant::now() + DEADLINE;
    while broadcast_status(&sut, "d138-published", &order::data("tls", 0, 2)) != 201 {
        assert!(Instant::now() < deadline, "broadcasts are still refused:\n{}", sut.process.output());
        std::thread::sleep(Duration::from_millis(100));
    }
    let received = order::receive_cable(&mut client, 1);
    assert_eq!(2, received[0].offset, "{received:?}");
    // Another broadcast to the moved stream fails the same way; the node is
    // reported once.
    assert_eq!(501, broadcast_status(&sut, moved, &order::data("moved", 0, 2)));
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(1, refusals().len(), "{}", sut.process.output());
    drop(sut);

    let sut = publishing_broker(&redis_url(&urls), &[ca_flag.as_str(), "--redis_tls_verify=false"], &[]);
    let moved = (0..)
        .map(|i| format!("d138-moved-unverified-{i}"))
        .find(|s| {
            let slot = stream_slot(&cluster, s);
            slot != stream_slot(&cluster, "d138-moved-verified") && slot != stream_slot(&cluster, "d138-published")
        })
        .expect("a stream on another slot");
    cluster.move_slot_to_third_node(stream_slot(&cluster, &moved));
    let mut client = order::cable_subscriber(&sut, &order::pubsub_identifier(&moved));
    order::http_broadcast(&sut, &moved, &order::data("moved", 0, 1));
    assert_eq!(1, order::receive_cable(&mut client, 1)[0].offset);
    assert!(third_node_keys().is_some_and(|n| n > 0), "the broadcast is stored on the third node");
}

// --- Catch-up after a pub/sub outage (D-146) over verified TLS ---

/// The stream of the catch-up scenarios.
const CATCH_UP_STREAM: &str = "d138-catch-up";

/// Two servers with the Redis broker on `broker_url` and Redis pub/sub, all
/// over verified TLS (`env` names the test CA as the trust store). B's
/// pub/sub reaches Redis through `proxy` (`proxied_url`, set in B's own
/// `[redis_pubsub.Redis]` section); a subscriber on B, every broadcast
/// through A, the first once `subscribed` says B listens to the stream. B's
/// pub/sub connections are closed and refused for a second while A
/// broadcasts 5 messages; once B listens to the stream again, A broadcasts
/// one more. Returns the numbers and offsets of what B's subscriber received.
fn caught_up_over_tls(
    tag: &str,
    broker_url: &str,
    proxy: &FaultProxy,
    proxied_url: &str,
    subscribed: impl Fn() -> bool,
    env: &[(&str, &str)],
) -> Vec<(u64, u64)> {
    let (a, _) = broker_server(&redis_url(broker_url), &[], env);
    // An adapter's own section starts from zero values: it gets the
    // reconnection attempts and the keepalive of `[redis]`'s defaults.
    let toml = format!(
        "[redis_pubsub.Redis]\nurl = \"{proxied_url}\"\nmax_reconnect_attempts = 5\nkeepalive_ping_interval = 30\n"
    );
    let config = ConfigFile::new(tag, &toml);
    let (b, _) = broker_server(&redis_url(broker_url), &[config.flag().as_str()], env);
    let mut subscriber = order::cable_subscriber(&b, &order::pubsub_identifier(CATCH_UP_STREAM));
    let await_subscribed = |what: &str| {
        let deadline = Instant::now() + DEADLINE;
        while !subscribed() {
            assert!(Instant::now() < deadline, "B did not {what}:\n{}", b.process.output());
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    // B confirms the subscription at once while its pub/sub is still
    // connecting, and subscribes to the stream in Redis once connected.
    await_subscribed("subscribe to the stream");
    let broadcast = |n: usize| order::http_broadcast(&a, CATCH_UP_STREAM, &order::data("a", 0, n));
    broadcast(1);
    let mut received = order::receive_cable(&mut subscriber, 1);

    proxy.refuse_new(true);
    // TLS connections: the server's first bytes are a TLS handshake record.
    assert!(proxy.close_where(&[0x16]) > 0, "B's pub/sub connection is open");
    (2..=6).for_each(broadcast);
    std::thread::sleep(Duration::from_secs(1));
    proxy.refuse_new(false);
    await_subscribed("subscribe again");
    broadcast(7);
    received.extend(order::receive_cable(&mut subscriber, 6));
    received.iter().map(|r| (r.data["n"].as_u64().unwrap_or_default(), r.offset)).collect()
}

/// Whether a `PUBSUB NUMSUB <stream>` reply counts a subscriber.
fn subscribed(reply: Option<Resp>) -> bool {
    reply.is_some_and(|r| r.items().get(1).and_then(Resp::as_int).is_some_and(|n| n > 0))
}

/// Every message once, with the offsets 1 to 7.
fn assert_caught_up(received: &[(u64, u64)]) {
    let want: Vec<(u64, u64)> = (1..=7).map(|n| (n, n)).collect();
    assert_eq!(want, received, "every message once, in offset order");
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// note: Deviation D-138 (with D-146): two servers with the Redis broker and Redis pub/sub on a Redis server over TLS, its certificate for 127.0.0.1 issued by a CA the trust store holds (SSL_CERT_FILE), verified by default; B's pub/sub reaches it through a proxy. Once B listens to the stream, A broadcasts a first message; then B's pub/sub connections are closed and refused for a second while A broadcasts 5 messages; once B has subscribed again over a verified connection, A broadcasts one more: B's subscriber gets all 7 once, in offset order, the missed ones read from the broker over its verified connection.
/// note: not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d138_catch_up_after_a_pubsub_outage_over_verified_tls() {
    cabby_testkit::redis_broker::rust_only();
    let redis = TlsRedis::start("d138-catch-up", &options(&["IP:127.0.0.1"]));
    let ca = redis.pki.ca();
    let proxy = FaultProxy::start(std::net::SocketAddr::from(([127, 0, 0, 1], redis.tls_port())));
    let proxied = format!("rediss://{}", proxy.addr());
    let listening = || subscribed(redis.command(&["PUBSUB", "NUMSUB", CATCH_UP_STREAM]).ok());
    let received = caught_up_over_tls(
        "d138-catch-up",
        &redis.url("127.0.0.1"),
        &proxy,
        &proxied,
        listening,
        &[("SSL_CERT_FILE", &ca)],
    );
    assert_caught_up(&received);
}

/// regression-for: pubsub/redis_test.go#TestRedisReconnect
/// regression-for: redis/config_test.go#TestCluster
/// note: Deviation D-138 (with D-146): as `deviation_d138_catch_up_after_a_pubsub_outage_over_verified_tls`, on the three-node Redis Cluster over TLS (certificates for 127.0.0.1, the nodes' address), B's pub/sub through a proxy to the first node: B's subscriber gets all 7 once, in offset order.
/// note: not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d138_catch_up_after_a_pubsub_outage_on_a_verified_tls_cluster() {
    cabby_testkit::redis_broker::rust_only();
    let cluster = TlsRedisCluster::start("d138-catch-up-cluster", &cluster_options(&["IP:127.0.0.1"]));
    let ca = cluster.pki.ca();
    let proxy = FaultProxy::start(std::net::SocketAddr::from(([127, 0, 0, 1], cluster.tls_port(0))));
    let proxied = format!("rediss://{}", proxy.addr());
    let listening = || subscribed(cluster.node_command(0, &["PUBSUB", "NUMSUB", CATCH_UP_STREAM]).ok());
    let received = caught_up_over_tls(
        "d138-catch-up-cluster",
        &cluster.urls("127.0.0.1"),
        &proxy,
        &proxied,
        listening,
        &[("SSL_CERT_FILE", &ca)],
    );
    assert_caught_up(&received);
}
