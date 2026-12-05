//! Redis over TLS for the certificate verification scenarios (D-138).
//!
//! [`TlsRedis`] runs a Redis server from the pinned image (`[images] redis` in
//! `compat/upstream.lock`) in a container of its own. It accepts TLS on one
//! port and plain connections on another, which only the test uses to observe
//! the server. With [`TlsRedisOptions::sentinel`] the container also runs a
//! Redis Sentinel that monitors the server over TLS. [`TlsRedisCluster`] runs
//! a Redis Cluster of three masters over TLS the same way, each node with a
//! certificate of its own. A container is removed when its value is dropped.
//!
//! [`Pki`] makes the certificates for one test with the `openssl` command: a
//! test CA, another CA that signed nothing the server presents, the server's
//! certificate for the names the test asks for and a client certificate. They
//! are written to a directory under `target/tmp`, removed with the value; no
//! certificate or key is committed.
//!
//! The ports are reserved ([`crate::ports`]) and published with the same
//! number on the host, so the address a Sentinel gives for its master, or a
//! cluster for its nodes, is the one the host connects to.

use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use rustls::pki_types::PrivateKeyDer;
use rustls::pki_types::pem::PemObject;

use crate::ports::{self, Port};
use crate::services::{Resp, RespConn, wait_until};
use crate::workspace_root;

/// How long a container may take to accept connections (and its Sentinel to
/// see the master).
const READY_DEADLINE: Duration = Duration::from_secs(30);

/// The master set the Sentinel monitors.
pub const MASTER_SET: &str = "mymaster";

fn unique(tag: &str) -> String {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    format!("{tag}-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::SeqCst))
}

/// Runs `openssl` in `dir`; panics with its output when it fails (no silent skips).
fn openssl(dir: &Path, args: &[&str]) {
    let out = Command::new("openssl")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap_or_else(|e| panic!("running openssl (needed to make the test certificates): {e}"));
    assert!(
        out.status.success(),
        "openssl {args:?} failed: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Test certificates, made for one test in a directory of their own.
pub struct Pki {
    dir: PathBuf,
}

impl Pki {
    /// A new directory with the test CA (`ca.crt`) and another CA (`other-ca.crt`).
    pub fn new(tag: &str) -> Self {
        let dir = workspace_root().join("target/tmp").join(unique(&format!("tls-{tag}")));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("creating the certificate directory");
        let pki = Self { dir };
        pki.make_ca("ca", "Cabby test CA");
        pki.make_ca("other-ca", "Cabby other test CA");
        pki
    }

    fn make_ca(&self, name: &str, common_name: &str) {
        let config = format!(
            "[req]\ndistinguished_name = dn\nprompt = no\n[dn]\nCN = {common_name}\n\
             [ext]\nbasicConstraints = critical,CA:true\nkeyUsage = critical,keyCertSign,cRLSign\n"
        );
        std::fs::write(self.dir.join(format!("{name}.cnf")), config).expect("writing the CA configuration");
        let key = self.new_key(name);
        openssl(
            &self.dir,
            &[
                "req",
                "-new",
                "-x509",
                "-sha256",
                "-key",
                &key,
                "-days",
                "2",
                "-out",
                &format!("{name}.crt"),
                "-config",
                &format!("{name}.cnf"),
                "-extensions",
                "ext",
            ],
        );
    }

    /// Writes a new P-256 key to `<name>.key`, and returns that file name.
    /// The curve is written by name, as some `openssl` builds (LibreSSL)
    /// otherwise write its parameters in full; and a key is made again until
    /// rustls can load it, as those builds also write about one key in 256
    /// with a private scalar a byte short, which rustls refuses.
    fn new_key(&self, name: &str) -> String {
        let file = format!("{name}.key");
        for _ in 0..KEY_ATTEMPTS {
            openssl(
                &self.dir,
                &[
                    "genpkey",
                    "-algorithm",
                    "EC",
                    "-pkeyopt",
                    "ec_paramgen_curve:P-256",
                    "-pkeyopt",
                    "ec_param_enc:named_curve",
                    "-out",
                    &file,
                ],
            );
            let key = PrivateKeyDer::from_pem_file(self.path(&file)).expect("reading the new key");
            if rustls::crypto::ring::sign::any_supported_type(&key).is_ok() {
                return file;
            }
        }
        panic!("openssl made no key that rustls loads in {KEY_ATTEMPTS} attempts");
    }

    /// A certificate and key signed by the test CA, valid for `names`
    /// (`DNS:<name>` or `IP:<address>` entries), for servers and clients.
    pub fn issue(&self, name: &str, names: &[&str]) -> (PathBuf, PathBuf) {
        let san = if names.is_empty() { String::new() } else { format!("subjectAltName = {}\n", names.join(",")) };
        let config = format!(
            "[req]\ndistinguished_name = dn\nprompt = no\n[dn]\nCN = {name}\n\
             [ext]\nbasicConstraints = CA:false\nkeyUsage = critical,digitalSignature,keyEncipherment\n\
             extendedKeyUsage = serverAuth,clientAuth\n{san}"
        );
        std::fs::write(self.dir.join(format!("{name}.cnf")), config).expect("writing the certificate configuration");
        let key = self.new_key(name);
        openssl(
            &self.dir,
            &[
                "req",
                "-new",
                "-sha256",
                "-key",
                &key,
                "-out",
                &format!("{name}.csr"),
                "-config",
                &format!("{name}.cnf"),
            ],
        );
        let serial = format!("{}", 1000 + SERIAL.fetch_add(1, Ordering::SeqCst));
        openssl(
            &self.dir,
            &[
                "x509",
                "-req",
                // Some `openssl` builds (LibreSSL) sign with SHA-1 otherwise,
                // which rustls refuses.
                "-sha256",
                "-in",
                &format!("{name}.csr"),
                "-CA",
                "ca.crt",
                "-CAkey",
                "ca.key",
                "-set_serial",
                &serial,
                "-days",
                "2",
                "-out",
                &format!("{name}.crt"),
                "-extfile",
                &format!("{name}.cnf"),
                "-extensions",
                "ext",
            ],
        );
        (self.path(&format!("{name}.crt")), self.path(&format!("{name}.key")))
    }

    /// The test CA's certificate: it signed the server's and the client's certificates.
    pub fn ca(&self) -> String {
        self.path("ca.crt").display().to_string()
    }

    /// Another CA's certificate, which signed nothing the server presents.
    pub fn other_ca(&self) -> String {
        self.path("other-ca.crt").display().to_string()
    }

    /// A client certificate and key signed by the test CA.
    pub fn client(&self) -> (String, String) {
        let (cert, key) = self.issue("client", &[]);
        (cert.display().to_string(), key.display().to_string())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
}

/// How many keys [`Pki::new_key`] makes at most before it gives up (each
/// one is refused with a chance of about 1 in 256).
const KEY_ATTEMPTS: usize = 8;

static SERIAL: AtomicUsize = AtomicUsize::new(0);

impl Drop for Pki {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The address a [`TlsRedis`] Sentinel gives for its master.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Announce {
    /// `127.0.0.1` (Sentinel's default: the address it monitors).
    Ip,
    /// `localhost` (`sentinel announce-hostnames yes`).
    Hostname,
}

#[derive(Debug, Clone, Default)]
pub struct TlsRedisOptions {
    /// The names the server's certificate is valid for (`DNS:localhost`, `IP:127.0.0.1`).
    pub server_names: Vec<String>,
    /// TLS clients must present a certificate signed by the test CA.
    pub client_auth: bool,
    /// Also run a Sentinel (plain connections) that monitors the server over TLS.
    pub sentinel: Option<Announce>,
}

/// A Redis server that accepts TLS, in a container of its own.
pub struct TlsRedis {
    container: Container,
    pub pki: Pki,
    tls: Port,
    plain: Port,
    sentinel: Option<Port>,
}

fn docker(args: &[&str]) -> Result<String> {
    let out =
        Command::new("docker").args(args).output().context("running docker (the TLS Redis runs in a container)")?;
    if !out.status.success() {
        bail!("docker {args:?} failed: {}", String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// The pinned Redis image (`[images] redis` in `compat/upstream.lock`).
fn redis_image() -> String {
    let lock = std::fs::read_to_string(workspace_root().join("compat/upstream.lock")).expect("compat/upstream.lock");
    lock.lines()
        .find_map(|l| l.trim().strip_prefix("redis = \"").and_then(|rest| rest.split('"').next()))
        .expect("[images] redis in compat/upstream.lock")
        .to_owned()
}

/// A container of the pinned Redis image that runs `start.sh` from a
/// certificate directory (copied to `/t`), with each port published on the
/// same port of the host, on both loopback addresses (IPv6 where the host has
/// it): `localhost` names both, and a client tries every address of a name at
/// once and reports the error of the attempt that fails last, so an address
/// that refuses connections would decide which error a scenario sees. It is
/// removed with its volumes when the value is dropped.
struct Container {
    name: String,
}

impl Container {
    /// Writes `script` as `start.sh` in `pki`'s directory, then creates and
    /// starts the container.
    fn start(tag: &str, pki: &Pki, script: &str, ports: &[&Port]) -> Result<Self> {
        std::fs::write(pki.path("start.sh"), script).context("writing the start script")?;
        // Removed on drop from here on, also when a step below fails.
        let container = Container { name: format!("cabby-tls-redis-{}", unique(tag)) };
        let mut args = vec!["create".to_owned(), "--name".to_owned(), container.name.clone()];
        // `[::1]` only where the host has IPv6 loopback.
        let hosts: &[&str] =
            if TcpListener::bind(("::1", 0)).is_ok() { &["127.0.0.1", "[::1]"] } else { &["127.0.0.1"] };
        for port in ports {
            for host in hosts {
                args.push("-p".to_owned());
                args.push(format!("{host}:{0}:{0}", port.get()));
            }
        }
        args.extend(["--entrypoint".to_owned(), "sh".to_owned(), redis_image(), "/t/start.sh".to_owned()]);
        docker(&args.iter().map(String::as_str).collect::<Vec<_>>())?;
        docker(&["cp", &pki.dir.display().to_string(), &format!("{}:/t", container.name)])?;
        docker(&["start", &container.name])?;
        Ok(container)
    }

    fn logs(&self) -> String {
        let out = Command::new("docker").args(["logs", &self.name]).output();
        match out {
            Ok(o) => format!(
                "container {} output:\n{}{}",
                self.name,
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            ),
            Err(e) => format!("docker logs {}: {e}", self.name),
        }
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.name]).output();
    }
}

/// Runs `attempt` up to three times: a failed start (a published port may
/// have been taken meanwhile) is retried with new ports and certificates.
fn start_with_retries<T>(what: &str, mut attempt: impl FnMut() -> Result<T>) -> T {
    let mut errors = Vec::new();
    for _ in 0..3 {
        match attempt() {
            Ok(started) => return started,
            Err(e) => errors.push(format!("{e:#}")),
        }
    }
    panic!("starting {what} failed: {}", errors.join("; "))
}

fn local(port: &Port) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port.get()))
}

/// Waits (bounded) until the Redis server on `port` answers `PING`.
fn wait_for_pong(what: &str, port: &Port) -> Result<()> {
    wait_until(what, READY_DEADLINE, || {
        let mut conn = RespConn::connect(local(port), None, 0).ok()?;
        (conn.command(&["PING"]).ok()? == Resp::Simple("PONG".into())).then_some(())
    })
}

impl TlsRedis {
    /// Makes the certificates and starts the container; returns once the server
    /// accepts connections and, with a Sentinel, once the Sentinel has reached
    /// the master over TLS.
    pub fn start(tag: &str, options: &TlsRedisOptions) -> Self {
        start_with_retries("a TLS Redis", || {
            let pki = Pki::new(tag);
            let names: Vec<&str> = options.server_names.iter().map(String::as_str).collect();
            pki.issue("server", &names);
            let [tls, plain, sentinel] = ports::reserve_n::<3>();
            let sentinel = options.sentinel.map(|_| sentinel);
            let script = start_script(options, &tls, &plain, sentinel.as_ref());
            let published: Vec<&Port> = [Some(&tls), Some(&plain), sentinel.as_ref()].into_iter().flatten().collect();
            let container = Container::start(tag, &pki, &script, &published)?;
            let redis = TlsRedis { container, pki, tls, plain, sentinel };
            redis.wait_ready()?;
            Ok(redis)
        })
    }

    fn wait_ready(&self) -> Result<()> {
        wait_for_pong("the TLS Redis to accept connections", &self.plain).with_context(|| self.container.logs())?;
        if let Some(port) = &self.sentinel {
            wait_until("the Sentinel to reach its master over TLS", READY_DEADLINE, || {
                let mut conn = RespConn::connect(local(port), None, 0).ok()?;
                let fields = conn.command(&["SENTINEL", "MASTER", MASTER_SET]).ok()?;
                let field = |name: &str| {
                    let items = fields.items();
                    items
                        .iter()
                        .position(|f| f.as_text().as_deref() == Some(name))
                        .and_then(|i| items.get(i + 1)?.as_text())
                };
                let reached = field("flags").as_deref() == Some("master")
                    && field("role-reported").as_deref() == Some("master")
                    && field("runid").is_some_and(|id| !id.is_empty());
                reached.then_some(())
            })
            .with_context(|| self.container.logs())?;
        }
        Ok(())
    }

    /// The TLS port (the same on the host and in the container).
    pub fn tls_port(&self) -> u16 {
        self.tls.get()
    }

    /// `rediss://<host>:<TLS port>`.
    pub fn url(&self, host: &str) -> String {
        format!("rediss://{host}:{}", self.tls.get())
    }

    /// `rediss://<host>:<Sentinel port>`: the Sentinel itself is plain, the
    /// scheme asks for TLS to the master (D-115).
    pub fn sentinels_url(&self, host: &str) -> String {
        let port = self.sentinel.as_ref().expect("a TlsRedis with a Sentinel").get();
        format!("rediss://{host}:{port}")
    }

    /// Runs a command on the plain port (for the test's own observations).
    pub fn command(&self, args: &[&str]) -> Result<Resp> {
        RespConn::connect(local(&self.plain), None, 0)?.ok(args)
    }
}

/// The TLS options of a Redis server's command line: its certificate, the
/// test CA for client certificates and whether TLS clients must present one.
fn server_tls_args(cert: &str, client_auth: bool) -> String {
    let auth = if client_auth { "yes" } else { "no" };
    format!(
        "--tls-cert-file /t/{cert}.crt --tls-key-file /t/{cert}.key --tls-ca-cert-file /t/ca.crt --tls-auth-clients {auth}"
    )
}

/// The container's start script: the server on both ports and, if asked, a
/// Sentinel that monitors it over TLS with the server's certificate (which
/// serves as its client certificate too).
fn start_script(options: &TlsRedisOptions, tls: &Port, plain: &Port, sentinel: Option<&Port>) -> String {
    let tls_args = server_tls_args("server", options.client_auth);
    let mut script = format!(
        "set -e\n\
         redis-server --port {plain} --tls-port {tls} {tls_args} \
         --save '' --appendonly no --daemonize yes --logfile /t/redis.log\n"
    );
    match (sentinel, options.sentinel) {
        (Some(port), Some(announce)) => {
            let (host, hostnames) = match announce {
                Announce::Ip => ("127.0.0.1", ""),
                Announce::Hostname => {
                    ("localhost", "sentinel resolve-hostnames yes\nsentinel announce-hostnames yes\n")
                }
            };
            script.push_str(&format!(
                "cat > /t/sentinel.conf <<EOF\nport {port}\n{hostnames}sentinel monitor {MASTER_SET} {host} {tls} 1\n\
                 sentinel down-after-milliseconds {MASTER_SET} 60000\ntls-replication yes\n\
                 tls-cert-file /t/server.crt\ntls-key-file /t/server.key\ntls-ca-cert-file /t/ca.crt\nEOF\n\
                 exec redis-server /t/sentinel.conf --sentinel\n"
            ));
        }
        _ => script.push_str("exec tail -f /t/redis.log\n"),
    }
    script
}

/// The number of nodes of a [`TlsRedisCluster`].
pub const CLUSTER_NODES: usize = 3;

#[derive(Debug, Clone, Default)]
pub struct TlsClusterOptions {
    /// The names each node's certificate is valid for (`DNS:localhost`,
    /// `IP:127.0.0.1`).
    pub node_names: [Vec<String>; CLUSTER_NODES],
    /// TLS clients must present a certificate signed by the test CA.
    pub client_auth: bool,
    /// The first two nodes hold every slot and the third none, for a test
    /// that moves a slot to it ([`TlsRedisCluster::move_slot_to_third_node`]).
    pub third_node_empty: bool,
}

/// A Redis Cluster of three masters that accept TLS, one process each in a
/// container of its own. Every node accepts TLS on one port and plain
/// connections on another, which only the test uses; the cluster bus uses
/// TLS (`tls-cluster yes`), so the nodes give TLS clients their TLS ports.
/// Nodes announce `127.0.0.1`, and each node's certificate is issued for the
/// names the test asks for.
pub struct TlsRedisCluster {
    container: Container,
    pub pki: Pki,
    /// Each node's TLS port and plain port.
    nodes: [(Port, Port); CLUSTER_NODES],
}

impl TlsRedisCluster {
    /// Makes the certificates and starts the container; returns once every
    /// node reports the cluster as ready, with every slot assigned.
    pub fn start(tag: &str, options: &TlsClusterOptions) -> Self {
        start_with_retries("a TLS Redis Cluster", || {
            let pki = Pki::new(tag);
            for (i, names) in options.node_names.iter().enumerate() {
                pki.issue(&format!("node{i}"), &names.iter().map(String::as_str).collect::<Vec<_>>());
            }
            let [t0, p0, t1, p1, t2, p2] = ports::reserve_n::<6>();
            let nodes = [(t0, p0), (t1, p1), (t2, p2)];
            let script = cluster_script(options, &nodes);
            let published: Vec<&Port> = nodes.iter().flat_map(|(tls, plain)| [tls, plain]).collect();
            let container = Container::start(tag, &pki, &script, &published)?;
            let cluster = TlsRedisCluster { container, pki, nodes };
            cluster.wait_ready().with_context(|| cluster.container.logs())?;
            Ok(cluster)
        })
    }

    fn wait_ready(&self) -> Result<()> {
        for (_, plain) in &self.nodes {
            wait_until("a TLS Redis Cluster node to see the cluster ready", READY_DEADLINE, || {
                let info = RespConn::connect(local(plain), None, 0).ok()?.ok(&["CLUSTER", "INFO"]).ok()?.as_text()?;
                let ready =
                    ["cluster_state:ok", "cluster_slots_ok:16384", &format!("cluster_known_nodes:{CLUSTER_NODES}")]
                        .iter()
                        .all(|field| info.lines().any(|l| l.trim() == *field));
                ready.then_some(())
            })?;
        }
        Ok(())
    }

    /// `rediss://<host>:<TLS port>` of every node, comma-separated.
    pub fn urls(&self, host: &str) -> String {
        self.nodes.iter().map(|(tls, _)| format!("rediss://{host}:{tls}")).collect::<Vec<_>>().join(",")
    }

    /// Node `node`'s TLS port (the same on the host and in the container).
    pub fn tls_port(&self, node: usize) -> u16 {
        self.nodes[node].0.get()
    }

    /// Runs a command on node `node`'s plain port.
    pub fn node_command(&self, node: usize, args: &[&str]) -> Result<Resp> {
        RespConn::connect(local(&self.nodes[node].1), None, 0)?.command(args)
    }

    /// Runs a command on the node that serves it: the first reply that is not
    /// a redirect (`MOVED`, `ASK`), on the nodes' plain ports.
    pub fn command(&self, args: &[&str]) -> Result<Resp> {
        let mut last = None;
        for node in 0..CLUSTER_NODES {
            match self.node_command(node, args)? {
                Resp::Error(e) if e.starts_with("MOVED ") || e.starts_with("ASK ") => last = Some(e),
                Resp::Error(e) => bail!("{args:?}: {e}"),
                reply => return Ok(reply),
            }
        }
        bail!("{args:?}: every node redirects ({last:?})")
    }

    /// The hash slot of `key`.
    pub fn keyslot(&self, key: &str) -> u16 {
        let slot = self.node_command(0, &["CLUSTER", "KEYSLOT", key]).ok().and_then(|r| r.as_int());
        u16::try_from(slot.expect("CLUSTER KEYSLOT")).expect("a slot")
    }

    /// Moves `slot`, which must hold no keys, from the node that serves it to
    /// the third node, as a resharding does (`IMPORTING`, `MIGRATING`, then
    /// `NODE` on every node), and waits until every node sees the change.
    pub fn move_slot_to_third_node(&self, slot: u16) {
        let slots = |node: usize| self.node_command(node, &["CLUSTER", "SLOTS"]).expect("CLUSTER SLOTS");
        let id = |node: usize| {
            self.node_command(node, &["CLUSTER", "MYID"]).ok().and_then(|r| r.as_text()).expect("CLUSTER MYID")
        };
        let target = CLUSTER_NODES - 1;
        let owner = (0..CLUSTER_NODES).find(|&n| self.serves(&slots(0), slot, n)).expect("a node that serves the slot");
        assert_ne!(owner, target, "slot {slot} is on the third node already");
        let (owner_id, target_id, slot_arg) = (id(owner), id(target), slot.to_string());
        let set = |node: usize, args: &[&str]| {
            let mut full = vec!["CLUSTER", "SETSLOT", slot_arg.as_str()];
            full.extend_from_slice(args);
            let reply = self.node_command(node, &full).expect("CLUSTER SETSLOT");
            assert_eq!(Resp::Simple("OK".into()), reply, "{full:?} on node {node}");
        };
        set(target, &["IMPORTING", &owner_id]);
        set(owner, &["MIGRATING", &target_id]);
        for node in [target, owner, (0..CLUSTER_NODES).find(|&n| n != target && n != owner).expect("a third node")] {
            set(node, &["NODE", &target_id]);
        }
        for node in 0..CLUSTER_NODES {
            wait_until("every node to see the moved slot", READY_DEADLINE, || {
                self.serves(&self.node_command(node, &["CLUSTER", "SLOTS"]).ok()?, slot, target).then_some(())
            })
            .unwrap_or_else(|e| panic!("{e:#}\n{}", self.container.logs()));
        }
    }

    /// Whether a `CLUSTER SLOTS` reply (to a plain connection, so with plain
    /// ports) gives `slot` to node `node`.
    fn serves(&self, slots: &Resp, slot: u16, node: usize) -> bool {
        let port = i64::from(self.nodes[node].1.get());
        slots.items().iter().any(|range| {
            let items = range.items();
            let bound = |i: usize| items.get(i).and_then(Resp::as_int);
            let within =
                matches!((bound(0), bound(1)), (Some(from), Some(to)) if (from..=to).contains(&i64::from(slot)));
            within && items.get(2).and_then(|master| master.items().get(1)?.as_int()) == Some(port)
        })
    }
}

/// The cluster container's start script: three nodes on their two ports,
/// with the cluster bus on TLS, given their slots and introduced to each
/// other.
fn cluster_script(options: &TlsClusterOptions, nodes: &[(Port, Port); CLUSTER_NODES]) -> String {
    let mut script = String::from("set -e\n");
    for (i, (tls, plain)) in nodes.iter().enumerate() {
        let tls_args = server_tls_args(&format!("node{i}"), options.client_auth);
        script.push_str(&format!(
            "redis-server --port {plain} --tls-port {tls} {tls_args} --tls-cluster yes --cluster-enabled yes \
             --cluster-port {bus} --cluster-config-file /t/nodes-{i}.conf --cluster-announce-ip 127.0.0.1 \
             --protected-mode no --save '' --appendonly no --daemonize yes --logfile /t/node{i}.log\n",
            bus = 17001 + i
        ));
    }
    let plain: Vec<String> = nodes.iter().map(|(_, plain)| plain.to_string()).collect();
    script.push_str(&format!(
        "for p in {}; do\n  for _ in $(seq 1 100); do redis-cli -p $p ping 2>/dev/null | grep -q PONG && break; sleep 0.1; done\ndone\n",
        plain.join(" ")
    ));
    let ranges: &[(usize, &str)] = if options.third_node_empty {
        &[(0, "0 8191"), (1, "8192 16383")]
    } else {
        &[(0, "0 5460"), (1, "5461 10922"), (2, "10923 16383")]
    };
    for (node, range) in ranges {
        script.push_str(&format!("redis-cli -p {} cluster addslotsrange {range} >/dev/null\n", plain[*node]));
    }
    for (i, p) in plain.iter().enumerate().skip(1) {
        script.push_str(&format!("redis-cli -p {} cluster meet 127.0.0.1 {p} {} >/dev/null\n", plain[0], 17001 + i));
    }
    script.push_str("exec tail -f /t/node0.log\n");
    script
}
