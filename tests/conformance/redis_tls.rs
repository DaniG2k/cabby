//! Deviation D-138: connections to Redis over TLS (`rediss://`, `valkeys://`)
//! check the server's certificate unless `--redis_tls_verify=false`. AnyCable
//! does not check it unless `--redis_tls_verify` is set.
//!
//! Each scenario runs a Redis server that accepts TLS, in a container of its
//! own, with certificates made for the test (`cabby_testkit::tls_redis`), and
//! observes Redis pub/sub, the Redis broadcaster (`redis`) and the Redis
//! Streams broadcaster (`redisx`) through the server's log and the server's
//! state in Redis. The certificate verification of each server is the one its
//! defaults or the scenario's settings give; on Go the default does not
//! verify, so the Go arm expects connections that Cabby refuses.
//!
//! `SSL_CERT_FILE` names the CA bundle Cabby reads in place of the system
//! trust store: the test CA to stand for a CA the system trusts, another CA
//! otherwise, so that the host's own trust store does not matter.

use std::time::{Duration, Instant};

use cabby_testkit::sut::Sut;
use cabby_testkit::tls_redis::{Announce, MASTER_SET, TlsRedis, TlsRedisOptions};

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

/// How the Redis Streams broadcaster (`redisx`) connected: its consumer in
/// Redis, or its error in the log.
fn streams_broadcaster(sut: &Sut, redis: &TlsRedis) -> Outcome {
    wait(sut, "the Redis Streams broadcaster", |out| {
        let consumers = redis.command(&["XINFO", "CONSUMERS", "__anycable__", "bx"]).ok();
        if consumers.is_some_and(|c| !c.items().is_empty()) {
            return Some(Connected);
        }
        outcome_in(out, "provider=redisx", None)
    })
}

/// The outcomes of pub/sub, the Redis broadcaster and the Redis Streams
/// broadcaster of a server started with `extra`.
fn three_connections(redis: &TlsRedis, url: &str, extra: &[&str], env: &[(&str, &str)]) -> (Sut, [Outcome; 3]) {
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
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d138_the_redis_broker_verifies_by_default() {
    cabby_testkit::redis_broker::rust_only();
    let redis = TlsRedis::start("d138-broker", &options(&["DNS:localhost"]));
    let other = redis.pki.other_ca();
    let env = [("SSL_CERT_FILE", other.as_str())];
    let args = |extra: &[&str]| {
        let mut args = vec![
            format!("--redis_url={}", redis.url("localhost")),
            "--broker=redis".to_owned(),
            "--broadcast_adapter=http".to_owned(),
        ];
        args.extend(extra.iter().map(|s| (*s).to_owned()));
        args
    };

    let failed = Sut::try_start(&as_str(&args(&[])), &env).map(|_| ()).expect_err("the server stops at startup");
    let failed = format!("{failed:#}");
    assert!(
        failed.contains("failed to start broker, cause: failed to start the Redis broker, cause: invalid peer certificate: UnknownIssuer"),
        "{failed}"
    );

    let ca_flag = format!("--redis_tls_ca_cert_path={}", redis.pki.ca());
    for extra in [vec![ca_flag.as_str()], vec!["--redis_tls_verify=false"]] {
        let mut sut = Sut::try_start(&as_str(&args(&extra)), &env).unwrap_or_else(|e| panic!("{e:#}"));
        sut.process
            .wait_output(DEADLINE, |out| out.contains("Redis broker is ready (Redis ").then_some(()))
            .unwrap_or_else(|e| panic!("{e:#}"));
        assert_eq!(extra[0] == "--redis_tls_verify=false", warns(&sut), "{}", sut.process.output());
    }
}

fn as_str(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}

/// A server reaching the master of [`MASTER_SET`] through `redis`'s Sentinel,
/// addressed as `rediss://<sentinel_host>:<port>` (plain to the Sentinel, TLS
/// to the master), with pub/sub only.
fn through_sentinel(redis: &TlsRedis, sentinel_host: &str, extra: &[&str]) -> Sut {
    let args = [
        format!("--redis_sentinels={}", redis.sentinels_url(sentinel_host)),
        format!("--redis_url=redis://{MASTER_SET}"),
    ];
    let mut all = vec!["--broadcast_adapter=http"];
    all.extend_from_slice(extra);
    start(&args, &all, &[])
}

/// regression-for: redis/config_test.go#TestSentinel
/// note: Deviation D-138: a real Redis Sentinel (plain) gives its master's address as 127.0.0.1; the master's certificate is issued for DNS:localhost, the host of the first --redis_sentinels address (rediss://localhost:<port>), by the CA given with --redis_tls_ca_cert_path.
/// note: Cabby verifies the master's certificate by default and accepts it for the first Sentinel's host (it is not valid for the address the Sentinel gives); Go does not check it by default. Pub/sub connects on both, in both cases.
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
/// note: Deviation D-138: through a real Redis Sentinel, a master that requires a client certificate gets the one of --redis_tls_client_cert_path/--redis_tls_client_key_path with --redis_tls_verify=false as with verification on (Cabby's default; --redis_tls_verify=true on Go): pub/sub connects on both servers in both cases.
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
    }
}
