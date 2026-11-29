//! Redis over TLS for the certificate verification scenarios (D-138).
//!
//! [`TlsRedis`] runs a Redis server from the pinned image (`[images] redis` in
//! `compat/upstream.lock`) in a container of its own. It accepts TLS on one
//! port and plain connections on another, which only the test uses to observe
//! the server. With [`TlsRedisOptions::sentinel`] the container also runs a
//! Redis Sentinel that monitors the server over TLS. The container is removed
//! when the value is dropped.
//!
//! [`Pki`] makes the certificates for one test with the `openssl` command: a
//! test CA, another CA that signed nothing the server presents, the server's
//! certificate for the names the test asks for and a client certificate. They
//! are written to a directory under `target/tmp`, removed with the value; no
//! certificate or key is committed.
//!
//! The ports are reserved ([`crate::ports`]) and published with the same
//! number on the host, so the address a Sentinel gives for its master is the
//! one the host connects to.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};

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
        openssl(
            &self.dir,
            &[
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-nodes",
                "-days",
                "2",
                "-keyout",
                &format!("{name}.key"),
                "-out",
                &format!("{name}.crt"),
                "-config",
                &format!("{name}.cnf"),
                "-extensions",
                "ext",
            ],
        );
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
        openssl(
            &self.dir,
            &[
                "req",
                "-new",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-nodes",
                "-keyout",
                &format!("{name}.key"),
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
    container: String,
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

impl TlsRedis {
    /// Makes the certificates and starts the container; returns once the server
    /// accepts connections and, with a Sentinel, once the Sentinel has reached
    /// the master over TLS.
    ///
    /// A failed start (a published port may have been taken meanwhile) is
    /// retried twice, with new ports and certificates.
    pub fn start(tag: &str, options: &TlsRedisOptions) -> Self {
        let mut errors = Vec::new();
        for _ in 0..3 {
            let pki = Pki::new(tag);
            let names: Vec<&str> = options.server_names.iter().map(String::as_str).collect();
            pki.issue("server", &names);
            let [tls, plain, sentinel] = ports::reserve_n::<3>();
            let sentinel = options.sentinel.map(|_| sentinel);
            std::fs::write(pki.path("start.sh"), start_script(options, &tls, &plain, sentinel.as_ref()))
                .expect("writing the start script");
            let redis = TlsRedis { container: format!("cabby-tls-redis-{}", unique(tag)), pki, tls, plain, sentinel };
            match redis.run() {
                Ok(()) => return redis,
                Err(e) => errors.push(format!("{e:#}")),
            }
        }
        panic!("starting a TLS Redis failed: {}", errors.join("; "))
    }

    fn run(&self) -> Result<()> {
        let image = redis_image();
        let mut args = vec!["create".to_owned(), "--name".to_owned(), self.container.clone()];
        for port in [Some(&self.tls), Some(&self.plain), self.sentinel.as_ref()].into_iter().flatten() {
            args.push("-p".to_owned());
            args.push(format!("127.0.0.1:{0}:{0}", port.get()));
        }
        args.extend(["--entrypoint".to_owned(), "sh".to_owned(), image, "/t/start.sh".to_owned()]);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        docker(&args)?;
        docker(&["cp", &self.pki.dir.display().to_string(), &format!("{}:/t", self.container)])?;
        docker(&["start", &self.container])?;
        let plain = SocketAddr::from(([127, 0, 0, 1], self.plain.get()));
        wait_until("the TLS Redis to accept connections", READY_DEADLINE, || {
            let mut conn = RespConn::connect(plain, None, 0).ok()?;
            (conn.command(&["PING"]).ok()? == Resp::Simple("PONG".into())).then_some(())
        })
        .with_context(|| self.logs())?;
        if let Some(port) = &self.sentinel {
            let addr = SocketAddr::from(([127, 0, 0, 1], port.get()));
            wait_until("the Sentinel to reach its master over TLS", READY_DEADLINE, || {
                let mut conn = RespConn::connect(addr, None, 0).ok()?;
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
            .with_context(|| self.logs())?;
        }
        Ok(())
    }

    fn logs(&self) -> String {
        let out = Command::new("docker").args(["logs", &self.container]).output();
        match out {
            Ok(o) => format!(
                "container {} output:\n{}{}",
                self.container,
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            ),
            Err(e) => format!("docker logs {}: {e}", self.container),
        }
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
        RespConn::connect(SocketAddr::from(([127, 0, 0, 1], self.plain.get())), None, 0)?.ok(args)
    }
}

/// The container's start script: the server on both ports and, if asked, a
/// Sentinel that monitors it over TLS with the server's certificate (which
/// serves as its client certificate too).
fn start_script(options: &TlsRedisOptions, tls: &Port, plain: &Port, sentinel: Option<&Port>) -> String {
    let auth = if options.client_auth { "yes" } else { "no" };
    let mut script = format!(
        "set -e\n\
         redis-server --port {plain} --tls-port {tls} --tls-cert-file /t/server.crt --tls-key-file /t/server.key \
         --tls-ca-cert-file /t/ca.crt --tls-auth-clients {auth} --save '' --appendonly no --daemonize yes --logfile /t/redis.log\n"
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

impl Drop for TlsRedis {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", &self.container]).output();
    }
}
