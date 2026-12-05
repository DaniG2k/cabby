//! Redis topologies in Docker for the presence and broker tests (deviations
//! D-143, D-069): a Sentinel group (a master, a replica and a Sentinel) and
//! a Cluster of three masters (and a replica of the first). Each runs in one
//! container named `cabby-presence-<tag>-*` (the image the shared services
//! use, pinned by digest), with bounded resources, removed on drop.
//! The processes share the container's network and announce `127.0.0.1`
//! and their published ports, so the addresses they hand out work from the
//! host as between themselves.
//!
//! Like the shared services, these need Docker; without it a test fails with
//! the reason.

use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::ports::{self, Port};
use crate::services::unique;

/// The Redis image of `compat/scripts/services.sh`.
pub const REDIS_IMAGE: &str = "redis@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe";
/// The Sentinel group's master name.
pub const MASTER_NAME: &str = "mymaster";
const READY: Duration = Duration::from_secs(30);

fn docker(args: &[&str]) -> Result<String> {
    let out = Command::new("docker").args(args).output().context("running docker (is Docker running?)")?;
    if !out.status.success() {
        bail!("docker {}: {}", args.join(" "), String::from_utf8_lossy(&out.stderr));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// A running topology.
pub struct Topology {
    name: String,
    /// Sentinel: master, replica, Sentinel. Cluster: the three masters, then
    /// the replica of the first, when there is one.
    pub ports: Vec<u16>,
    /// The command line of the server on each port (to start it again).
    servers: Vec<String>,
    /// The reservations of `ports` ([`crate::ports`]), held while the container
    /// publishes them.
    _leases: Vec<Port>,
}

impl Topology {
    fn start(tag: &str, n: usize) -> Result<Self> {
        let name = format!("cabby-presence-{}", unique(tag)).replace('_', "-");
        let leases: Vec<Port> = (0..n).map(|_| ports::reserve()).collect();
        let ports: Vec<u16> = leases.iter().map(Port::get).collect();
        let mut args: Vec<String> =
            ["run", "-d", "--rm", "--cpus", "1", "--memory", "512m", "--pids-limit", "512", "--name", &name]
                .map(str::to_owned)
                .into();
        for p in &ports {
            args.extend(["-p".to_owned(), format!("127.0.0.1:{p}:{p}")]);
        }
        args.extend([REDIS_IMAGE.to_owned(), "sleep".to_owned(), "infinity".to_owned()]);
        docker(&args.iter().map(String::as_str).collect::<Vec<_>>())?;
        Ok(Self { name, ports, servers: Vec::new(), _leases: leases })
    }

    /// `redis-cli -p <port> <args>` in the container.
    pub fn cli(&self, port: u16, args: &[&str]) -> Result<String> {
        let port = port.to_string();
        let mut all = vec!["exec", self.name.as_str(), "redis-cli", "-p", port.as_str()];
        all.extend_from_slice(args);
        docker(&all)
    }

    fn spawn(&self, command: &str) -> Result<()> {
        docker(&["exec", "-d", &self.name, "sh", "-c", command]).map(drop)
    }

    fn wait(&self, what: &str, mut ready: impl FnMut() -> bool) -> Result<()> {
        let deadline = Instant::now() + READY;
        while !ready() {
            if Instant::now() >= deadline {
                bail!("{what} not ready within {READY:?} in {}", self.name);
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    }

    fn wait_ping(&self, port: u16) -> Result<()> {
        self.wait(&format!("redis on {port}"), || self.cli(port, &["PING"]).is_ok_and(|r| r.contains("PONG")))
    }

    /// A master, a replica of it and one Sentinel (quorum 1, a master is down
    /// after 1 s).
    pub fn sentinel(tag: &str) -> Result<Self> {
        let mut t = Self::start(tag, 3)?;
        let (m, r, s) = (t.ports[0], t.ports[1], t.ports[2]);
        let base = "redis-server --save '' --appendonly no --replica-announce-ip 127.0.0.1";
        t.servers = vec![format!("{base} --port {m}"), format!("{base} --port {r} --replicaof 127.0.0.1 {m}")];
        for cmd in t.servers.clone() {
            t.spawn(&cmd)?;
        }
        t.wait_ping(m)?;
        t.wait_ping(r)?;
        let conf = format!(
            "port {s}\\nsentinel announce-ip 127.0.0.1\\nsentinel monitor {MASTER_NAME} 127.0.0.1 {m} 1\\nsentinel down-after-milliseconds {MASTER_NAME} 1000\\nsentinel failover-timeout {MASTER_NAME} 5000\\n"
        );
        t.spawn(&format!("printf '{conf}' > /tmp/sentinel.conf && redis-server /tmp/sentinel.conf --sentinel"))?;
        t.wait_ping(s)?;
        t.wait("the replica in sync", || {
            t.cli(r, &["INFO", "replication"]).is_ok_and(|i| i.contains("master_link_status:up"))
        })?;
        t.wait("the Sentinel's view of the master", || {
            t.cli(s, &["SENTINEL", "get-master-addr-by-name", MASTER_NAME]).is_ok_and(|a| a.contains(&m.to_string()))
        })?;
        Ok(t)
    }

    /// `--redis_sentinels` of the group.
    pub fn sentinels(&self) -> String {
        format!("127.0.0.1:{}", self.ports[2])
    }

    /// The port the Sentinel names as the master now.
    pub fn master_port(&self) -> Option<u16> {
        let out = self.cli(self.ports[2], &["SENTINEL", "get-master-addr-by-name", MASTER_NAME]).ok()?;
        out.lines().nth(1)?.trim().parse().ok()
    }

    /// Stops the master without saving: the Sentinel promotes the replica.
    pub fn fail_over(&self) -> Result<u16> {
        let old = self.master_port().context("no master")?;
        let _ = self.cli(old, &["SHUTDOWN", "NOSAVE"]);
        let mut new = None;
        self.wait("the failover", || {
            new = self.master_port().filter(|p| *p != old);
            new.is_some()
        })?;
        Ok(new.unwrap_or(old))
    }

    /// Waits until `count` connections listen to `channel` on the servers on
    /// `ports` together (`PUBSUB NUMSUB` on each: a Cluster node counts its
    /// own connections).
    pub fn wait_subscribers(&self, ports: &[u16], channel: &str, count: u64) -> Result<()> {
        let on = |port: &u16| -> u64 {
            let reply = self.cli(*port, &["PUBSUB", "NUMSUB", channel]).unwrap_or_default();
            reply.lines().nth(1).and_then(|n| n.trim().parse().ok()).unwrap_or_default()
        };
        self.wait(&format!("{count} subscriber(s) of {channel} on {ports:?}"), || {
            ports.iter().map(on).sum::<u64>() == count
        })
    }

    /// Three masters, all slots assigned, no replicas.
    pub fn cluster(tag: &str) -> Result<Self> {
        Self::cluster_with(tag, false, "")
    }

    /// Three masters, all slots assigned, and with `replica` a replica of
    /// the first; `options` go to every server (`--cluster-node-timeout
    /// 2000`, for example).
    pub fn cluster_with(tag: &str, replica: bool, options: &str) -> Result<Self> {
        let mut t = Self::start(tag, 3 + usize::from(replica))?;
        // The bus ports (Redis's default, the port plus 10000) lie above the
        // reserved range, so no node's bus port is another node's port.
        t.servers = t
            .ports
            .iter()
            .map(|p| {
                format!(
                    "redis-server --port {p} --cluster-enabled yes --cluster-config-file /tmp/nodes-{p}.conf --cluster-port {} --cluster-announce-ip 127.0.0.1 --save '' --appendonly no --pidfile /tmp/redis-{p}.pid {options}",
                    p + 10000
                )
            })
            .collect();
        for cmd in t.servers.clone() {
            t.spawn(&cmd)?;
        }
        for p in t.ports.clone() {
            t.wait_ping(p)?;
        }
        let nodes: Vec<String> = t.ports[..3].iter().map(|p| format!("127.0.0.1:{p}")).collect();
        let mut args = vec!["--cluster", "create"];
        args.extend(nodes.iter().map(String::as_str));
        args.extend(["--cluster-replicas", "0", "--cluster-yes"]);
        t.cli(t.ports[0], &args)?;
        if replica {
            let (master, replica) = (t.ports[0], t.ports[3]);
            let id = t.cli(master, &["CLUSTER", "MYID"])?.trim().to_owned();
            let (new, existing) = (format!("127.0.0.1:{replica}"), format!("127.0.0.1:{master}"));
            t.cli(master, &["--cluster", "add-node", &new, &existing, "--cluster-slave", "--cluster-master-id", &id])?;
            t.wait("the replica in sync", || {
                t.cli(replica, &["INFO", "replication"]).is_ok_and(|i| i.contains("master_link_status:up"))
            })?;
        }
        t.wait_cluster_ok()?;
        Ok(t)
    }

    /// Sends `signal` to the cluster server on `port`.
    fn signal(&self, port: u16, signal: &str) -> Result<()> {
        let kill = format!("kill -{signal} $(cat /tmp/redis-{port}.pid)");
        docker(&["exec", &self.name, "sh", "-c", &kill]).map(drop)
    }

    /// Stops the cluster server on `port` without closing anything
    /// (`SIGSTOP`): its connections stay open and get no answer.
    pub fn freeze(&self, port: u16) -> Result<()> {
        self.signal(port, "STOP")
    }

    /// Lets the server on `port` go on after [`Topology::freeze`].
    pub fn thaw(&self, port: u16) -> Result<()> {
        self.signal(port, "CONT")
    }

    fn wait_cluster_ok(&self) -> Result<()> {
        self.wait("cluster_state:ok", || {
            self.ports.iter().all(|p| self.cli(*p, &["CLUSTER", "INFO"]).is_ok_and(|i| i.contains("cluster_state:ok")))
        })
    }

    /// `--redis_url` of the cluster (every node).
    pub fn cluster_url(&self) -> String {
        self.ports.iter().map(|p| format!("redis://127.0.0.1:{p}")).collect::<Vec<_>>().join(",")
    }

    /// The port of the master that holds `key`'s slot.
    pub fn master_of(&self, key: &str) -> Option<u16> {
        let slot: u16 = self.cli(self.ports[0], &["CLUSTER", "KEYSLOT", key]).ok()?.trim().parse().ok()?;
        let nodes = self.cli(self.ports[0], &["CLUSTER", "NODES"]).ok()?;
        nodes.lines().find_map(|l| {
            let f: Vec<&str> = l.split(' ').collect();
            let port = f.get(1)?.split(['@', ':']).nth(1)?.parse().ok()?;
            f.iter()
                .skip(8)
                .any(|r| match r.split_once('-') {
                    Some((a, b)) => {
                        a.parse::<u16>().is_ok_and(|a| a <= slot) && b.parse::<u16>().is_ok_and(|b| slot <= b)
                    }
                    None => r.parse::<u16>() == Ok(slot),
                })
                .then_some(port)
        })
    }

    /// Stops the master on `port` without saving and starts it again (its
    /// data is gone, its slots are its own again).
    pub fn restart(&self, port: u16) -> Result<()> {
        let i = self.ports.iter().position(|p| *p == port).context("no such port")?;
        let _ = self.cli(port, &["SHUTDOWN", "NOSAVE"]);
        self.wait("the stop", || self.cli(port, &["PING"]).is_err())?;
        self.spawn(&self.servers[i])?;
        self.wait_ping(port)?;
        self.wait_cluster_ok()
    }
}

impl Drop for Topology {
    fn drop(&mut self) {
        let _ = docker(&["rm", "-fv", &self.name]);
    }
}
