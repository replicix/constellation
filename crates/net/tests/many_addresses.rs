//! Two healthy nodes on hosts with many addresses must reach each other
//! at once.
//!
//! iroh gives a connection eight path ids at first and opens a path for
//! every pair of addresses that works. With more of them than ids, it can
//! close a connection's last working path in the same moment as it opens
//! the selected one, and noq then sends nothing on either end any more
//! (seen in the engine's epoch test, whose nodes publish every address).
//! These tests run the shapes real hosts have, with what a daemon
//! publishes, also while their network changes.
//!
//! Each host is a network namespace, which needs root: the tests set them
//! up and re-run this binary in them with `sudo -n ip`, and are skipped
//! (with a message) where that or `ip` is missing.
//!
//! They are measurements to run by hand (`--include-ignored`): a request that
//! takes 0.5 s counts as unanswered, and a busy host can do that as well. What
//! they found has tests of its own that do not depend on it: the unit tests of
//! `endpoint.rs`, and `dead_connection.rs`.

use constellation_net::{run_gossip, P2p, Payload, PeerService, Peers, RelayPolicy};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

const INNER_ENV: &str = "CONSTELLATION_NET_TEST_MANY_ADDRESSES_INNER";
/// Fresh pairs of nodes to connect (`CONSTELLATION_NET_TEST_PAIRS`).
const PAIRS: usize = 100;
/// Addresses of a host (`CONSTELLATION_NET_TEST_ADDRESSES`).
const ADDRESSES: usize = 20;
/// Pings per pair and direction, one after the other: the paths are
/// opened, closed and selected within the first moments of a connection.
const PINGS: usize = 40;
/// A request that takes this long got no answer (it gives up after 500 ms).
const UNANSWERED: Duration = Duration::from_millis(400);

struct Quiet(u64);

impl PeerService for Quiet {
    fn segment_published(&self, _part: &str, _seq: u64, _epoch: u64) {}
    fn lease_requested(
        &self,
        part: String,
        _requester: u64,
        _epoch_applied: Option<u64>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::LeaseHandoff {
                part,
                epoch: 1,
                released: false,
                etag: None,
                head_seq: None,
            }
        })
    }
    fn node_id(&self) -> u64 {
        self.0
    }
}

fn number(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| v.parse().expect("a number"))
}

fn sudo_ok() -> bool {
    let sudo = Command::new("sudo").args(["-n", "true"]).status();
    let iproute = Command::new("ip").arg("-V").output();
    matches!(sudo, Ok(s) if s.success()) && matches!(iproute, Ok(o) if o.status.success())
}

/// One host's network namespace, deleted however the test ends.
struct Host(String);

impl Host {
    fn new(shape: &str, side: &str) -> Self {
        let host = Self(format!("cnet-{shape}-{side}-{}", std::process::id()));
        sudo_ip(&format!("netns add {}", host.0));
        host.ip("link set lo up");
        host
    }

    /// `ip <args>` on this host.
    fn ip(&self, args: &str) {
        sudo_ip(&format!("-n {} {args}", self.0));
    }

    /// A docker bridge. Every host has the same addresses on them.
    fn bridge(&self, n: usize) {
        self.ip(&format!("link add br-cnet{n} type dummy"));
        self.ip(&format!("addr add 172.{}.0.1/16 dev br-cnet{n}", 17 + n));
        self.ip(&format!("link set br-cnet{n} up"));
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        let _ = Command::new("sudo")
            .args(["-n", "ip", "netns", "del", &self.0])
            .status();
    }
}

fn sudo_ip(args: &str) {
    let out = Command::new("sudo")
        .args(["-n", "ip"])
        .args(args.split(' '))
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "ip {args}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Link `n` between the two hosts, with an IPv4 address at each end and
/// `v6` IPv6 ones (as a host has that keeps its temporary addresses).
fn cable(a: &Host, b: &Host, n: usize, v6: usize) {
    a.ip(&format!(
        "link add eth{n} type veth peer name eth{n} netns {}",
        b.0
    ));
    for (host, end) in [(a, 1), (b, 2)] {
        host.ip(&format!("addr add 10.99.{n}.{end}/24 dev eth{n}"));
        for m in 0..v6 {
            host.ip(&format!("addr add fd99:{n}::{end}:{m}/64 dev eth{n} nodad"));
        }
        host.ip(&format!("link set eth{n} up"));
    }
}

/// Runs a daemon's P2P half on each of the two hosts (one namespace twice
/// for two daemons on one host): fresh nodes find each other over and over.
/// Returns how many times a request went unanswered.
fn run(shape: &str, a: &Host, b: &Host, meanwhile: impl Fn(usize)) -> usize {
    run_for(shape, a, b, Duration::ZERO, meanwhile).0
}

/// [`run`], where the nodes of each pair go on asking each other for `stay`.
/// Also returns the longest time that one of them got no answer.
fn run_for(
    shape: &str,
    a: &Host,
    b: &Host,
    stay: Duration,
    meanwhile: impl Fn(usize),
) -> (usize, Duration) {
    let dir = tempfile::tempdir().unwrap();
    let pairs = match stay.is_zero() {
        true => number("CONSTELLATION_NET_TEST_PAIRS", PAIRS),
        false => 1,
    };
    let mut nodes: Vec<_> = [(a, 1), (b, 2)]
        .into_iter()
        .map(|(host, side)| {
            let mut cmd = Command::new("sudo");
            cmd.args(["-n", "ip", "netns", "exec", &host.0, "env"])
                .arg(format!("{INNER_ENV}={side}"))
                .arg(format!("CONSTELLATION_NET_TEST_PAIRS={pairs}"))
                .arg(format!("CONSTELLATION_NET_TEST_SECONDS={}", stay.as_secs()))
                .arg(format!(
                    "CONSTELLATION_NET_TEST_DIR={}",
                    dir.path().display()
                ));
            for (key, value) in std::env::vars() {
                if key == "RUST_LOG" || key.starts_with("CONSTELLATION_P2P") {
                    cmd.arg(format!("{key}={value}"));
                }
            }
            cmd.arg(std::env::current_exe().unwrap())
                .args(["node_inner", "--exact", "--nocapture"])
                .spawn()
                .unwrap()
        })
        .collect();
    let mut round = 0;
    while nodes[0].try_wait().unwrap().is_none() {
        meanwhile(round);
        round += 1;
        std::thread::sleep(Duration::from_millis(100));
    }
    for node in &mut nodes {
        assert!(node.wait().unwrap().success(), "{shape}: a node failed");
    }
    let (mut hit, mut silent) = (0, Duration::ZERO);
    for side in 1..=2 {
        let found = std::fs::read_to_string(dir.path().join(format!("result-{side}"))).unwrap();
        let (unanswered, ms) = found.split_once(' ').unwrap();
        hit += unanswered.parse::<usize>().unwrap();
        silent = silent.max(Duration::from_millis(ms.parse().unwrap()));
    }
    println!(
        "{shape}: {hit} unanswered requests in {pairs} pairs of nodes, silent for {silent:?} at most"
    );
    (hit, silent)
}

fn skipped() -> bool {
    if std::env::var(INNER_ENV).is_ok() {
        return true; // we are the inner run
    }
    let ok = sudo_ok();
    if !ok {
        eprintln!("SKIPPED: needs passwordless sudo and iproute2 for private netns");
    }
    !ok
}

fn addresses() -> usize {
    number("CONSTELLATION_NET_TEST_ADDRESSES", ADDRESSES)
}

/// Two daemons on one docker host.
#[test]
#[ignore = "real time and load decide: run by hand"]
fn two_daemons_on_a_host_with_many_bridges() {
    if skipped() {
        return;
    }
    let host = Host::new("onehost", "a");
    host.ip("link add eth0 type dummy");
    host.ip("addr add 10.99.0.1/24 dev eth0");
    host.ip("link set eth0 up");
    (1..addresses()).for_each(|n| host.bridge(n));
    assert_eq!(run("onehost", &host, &host, |_| {}), 0);
}

/// Two docker hosts with one network between them.
#[test]
#[ignore = "real time and load decide: run by hand"]
fn two_hosts_with_many_bridges() {
    if skipped() {
        return;
    }
    let (a, b) = (Host::new("bridges", "a"), Host::new("bridges", "b"));
    cable(&a, &b, 0, 0);
    for host in [&a, &b] {
        (1..addresses()).for_each(|n| host.bridge(n));
    }
    assert_eq!(run("bridges", &a, &b, |_| {}), 0);
}

/// Two hosts with many networks between them.
#[test]
#[ignore = "real time and load decide: run by hand"]
fn two_hosts_with_many_interfaces() {
    if skipped() {
        return;
    }
    let (a, b) = (Host::new("links", "a"), Host::new("links", "b"));
    (0..addresses()).for_each(|n| cable(&a, &b, n, 0));
    assert_eq!(run("links", &a, &b, |_| {}), 0);
}

/// Two hosts with two networks, and IPv6 addresses that change daily.
#[test]
#[ignore = "real time and load decide: run by hand"]
fn two_hosts_with_temporary_ipv6_addresses() {
    if skipped() {
        return;
    }
    let (a, b) = (Host::new("ipv6", "a"), Host::new("ipv6", "b"));
    (0..2).for_each(|n| cable(&a, &b, n, addresses() / 2));
    assert_eq!(run("ipv6", &a, &b, |_| {}), 0);
}

/// Two docker hosts where a network the nodes do not need comes and goes,
/// as a VPN does, and bridges with it.
#[test]
#[ignore = "real time and load decide: run by hand"]
fn two_hosts_where_interfaces_come_and_go() {
    if skipped() {
        return;
    }
    let (a, b) = (Host::new("comego", "a"), Host::new("comego", "b"));
    cable(&a, &b, 0, 2);
    for host in [&a, &b] {
        (1..addresses() / 2).for_each(|n| host.bridge(n));
    }
    let (_, silent) = run_for("comego", &a, &b, Duration::ZERO, |round| match round % 4 {
        0 => {
            cable(&a, &b, 1, 2);
            a.bridge(100);
        }
        2 => {
            // Its peer goes with it.
            a.ip("link del eth1");
            a.ip("link del br-cnet100");
        }
        _ => {}
    });
    // (A request over the link that goes away gets no answer. The next ones do.)
    assert!(
        silent < Duration::from_secs(10),
        "no answer for {silent:?} when a link went away"
    );
}

/// The network between two hosts fails for a moment, again and again. The one
/// that loses its address closes the connections it had there, which the other
/// one cannot hear. That one must find out by itself, and soon: not only when the
/// connection has been idle for its 30 s. (How long it takes depends on when the
/// network fails. Without the fix this fails in some runs only;
/// `dead_connection.rs` fails in each.)
#[test]
#[ignore = "real time and load decide: run by hand"]
fn two_hosts_whose_network_fails_for_a_moment() {
    if skipped() {
        return;
    }
    let (a, b) = (Host::new("moment", "a"), Host::new("moment", "b"));
    cable(&a, &b, 0, 0);
    for host in [&a, &b] {
        (1..4).for_each(|n| host.bridge(n));
    }
    // Far enough apart that each is over, and the nodes connected again, before
    // the next. Open: a network that fails again right after the nodes connected
    // took 12.5 s (`two_docker_hosts_for_a_long_time`), more than is allowed here.
    let up_since = std::cell::Cell::new(Instant::now());
    let (_, silent) = run_for("moment", &a, &b, Duration::from_secs(75), |_| {
        if up_since.get().elapsed() > Duration::from_secs(12) {
            a.ip("link set eth0 down");
            std::thread::sleep(Duration::from_millis(700));
            a.ip("link set eth0 up");
            up_since.set(Instant::now());
        }
    });
    assert!(
        silent < Duration::from_secs(10),
        "no answer for {silent:?} after the network was away for 0.7 s"
    );
}

/// Two docker hosts that stay connected while containers start and stop, a
/// VPN comes and goes and their own network fails for a moment. What each
/// connection did with its path ids is read from the trace. Not a check.
#[test]
#[ignore = "a measurement of several minutes"]
fn two_docker_hosts_for_a_long_time() {
    if skipped() {
        return;
    }
    let (a, b) = (Host::new("long", "a"), Host::new("long", "b"));
    cable(&a, &b, 0, 2);
    for host in [&a, &b] {
        (1..addresses()).for_each(|n| host.bridge(n));
    }
    let vpn = std::cell::Cell::new(false);
    let stay = number("CONSTELLATION_NET_TEST_SECONDS", 300) as u64;
    run_for("long", &a, &b, Duration::from_secs(stay), |round| {
        // One event every 2 s.
        if round % 20 != 19 {
            return;
        }
        let event = round / 20;
        println!("event {event} at {:?}", std::time::SystemTime::now());
        match event % 6 {
            0 => a.bridge(100),
            1 => b.bridge(100),
            2 | 4 if vpn.get() => {
                a.ip("link del eth1");
                vpn.set(false);
            }
            2 | 4 => {
                cable(&a, &b, 1, 2);
                vpn.set(true);
            }
            3 => {
                a.ip("link set eth0 down");
                std::thread::sleep(Duration::from_millis(700));
                a.ip("link set eth0 up");
                // Taking the link down removes its IPv6 addresses.
                for m in 0..2 {
                    a.ip(&format!("addr replace fd99:0::1:{m}/64 dev eth0 nodad"));
                }
            }
            _ => {
                a.ip("link del br-cnet100");
                b.ip("link del br-cnet100");
            }
        }
    });
}

struct Node {
    peers: Peers,
    record: (u64, String, serde_json::Value),
    endpoint: iroh::EndpointId,
}

async fn node(id: u64, topic: &[u8; 32]) -> Node {
    let topic = constellation_net::topic_for(Some(topic), "many-addresses");
    let p2p = P2p::spawn_with(iroh::SecretKey::generate(), topic, RelayPolicy::Disabled)
        .await
        .unwrap();
    // Only the fault's own measurement publishes what a daemon does not.
    let addr = match std::env::var("CONSTELLATION_P2P_TEST_PUBLISH_ALL") {
        Ok(_) => {
            p2p.advertised_addr().await;
            p2p.addr()
        }
        Err(_) => p2p.advertised_addr().await,
    };
    let record = (id, p2p.pubkey_hex(), serde_json::to_value(&addr).unwrap());
    let peers = Peers::new(p2p, id);
    {
        let peers = peers.clone();
        tokio::spawn(async move { peers.serve(Arc::new(Quiet(id))).await });
    }
    Node {
        peers,
        record,
        endpoint: addr.id,
    }
}

/// What became of the pings from one node to the other.
#[derive(Default)]
struct Pings {
    /// Got no answer within the request's own limit.
    unanswered: usize,
    /// Failed at once, with the error.
    failed: Vec<String>,
    /// The longest time without an answer.
    silent: Duration,
}

async fn ping(me: u64, from: Peers, to: u64) -> Pings {
    let mut out = Pings::default();
    let (mut sent, mut last) = (0, Instant::now());
    // Past the usual pings, stay until the link answers again: that is
    // how long a fault keeps two healthy nodes apart.
    while sent < PINGS || (last.elapsed() > UNANSWERED && sent < 200) {
        sent += 1;
        let asked = Instant::now();
        match from
            .request_to_node(to, &Payload::Ping { node_id: me })
            .await
        {
            Ok(_) => {
                out.silent = out.silent.max(last.elapsed());
                last = Instant::now();
            }
            Err(_) if asked.elapsed() >= UNANSWERED => out.unanswered += 1,
            Err(e) => out.failed.push(format!("{:?}: {e:#}", asked.elapsed())),
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    out.silent = out.silent.max(last.elapsed());
    out
}

/// Leaves `text` for the other node and waits for its.
async fn exchange(dir: &Path, what: &str, me: u64, text: &str) -> String {
    let tmp = dir.join(format!("{what}-{me}.tmp"));
    std::fs::write(&tmp, text).unwrap();
    std::fs::rename(&tmp, dir.join(format!("{what}-{me}"))).unwrap();
    let theirs = dir.join(format!("{what}-{}", 3 - me));
    let limit = Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(text) = std::fs::read_to_string(&theirs) {
            return text;
        }
        assert!(Instant::now() < limit, "the other node is gone ({what})");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// This process's node of pair `n` finds the other one and talks to it.
async fn pair(n: usize, me: u64, dir: &Path) -> (usize, Duration) {
    let mut topic = [7u8; 32];
    topic[..8].copy_from_slice(&n.to_le_bytes());
    let node = node(me, &topic).await;
    let mine = serde_json::to_string(&node.record).unwrap();
    let theirs = exchange(dir, &format!("record{n}"), me, &mine).await;
    let theirs: (u64, String, serde_json::Value) = serde_json::from_str(&theirs).unwrap();
    let endpoint = {
        let addr: iroh::EndpointAddr = serde_json::from_value(theirs.2.clone()).unwrap();
        addr.id
    };
    assert_ne!(endpoint, node.endpoint);
    node.peers
        .refresh_registry(vec![node.record.clone(), theirs]);
    exchange(dir, &format!("known{n}"), me, "").await;
    // One of the two begins a little earlier or later.
    if n as u64 % 2 == me - 1 {
        tokio::time::sleep(Duration::from_millis(n as u64 / 2 % 8)).await;
    }
    let rx = node.peers.join_topic(vec![endpoint]).await.unwrap();
    tokio::spawn(run_gossip(node.peers.clone(), rx, Arc::new(Quiet(me))));
    let p = ping(me, node.peers.clone(), 3 - me).await;
    if p.unanswered > 0 || !p.failed.is_empty() {
        println!(
            "pair {n}: node {me}: {} unanswered, silent for {:?}; failed at once: {:?}",
            p.unanswered, p.silent, p.failed
        );
    }
    let stay = Duration::from_secs(number("CONSTELLATION_NET_TEST_SECONDS", 0) as u64);
    let mut silent = p.silent;
    if !stay.is_zero() {
        let (begin, mut last, mut failed) = (Instant::now(), Instant::now(), 0);
        while begin.elapsed() < stay {
            let to = 3 - me;
            match node
                .peers
                .request_to_node(to, &Payload::Ping { node_id: me })
                .await
            {
                Ok(_) => {
                    silent = silent.max(last.elapsed());
                    if failed > 0 {
                        println!(
                            "node {me}: {:?} without an answer until {:?} ({failed} failed)",
                            last.elapsed(),
                            begin.elapsed()
                        );
                    }
                    (last, failed) = (Instant::now(), 0);
                }
                Err(_) => failed += 1,
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        silent = silent.max(last.elapsed());
    }
    exchange(dir, &format!("done{n}"), me, "").await;
    (p.unanswered, silent)
}

#[test]
fn node_inner() {
    let Ok(me) = std::env::var(INNER_ENV) else {
        return; // only inside the netns the outer test made
    };
    let me: u64 = me.parse().unwrap();
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "off".into()),
        )
        .with_writer(std::io::stderr)
        .try_init();
    let dir = std::env::var("CONSTELLATION_NET_TEST_DIR").unwrap();
    let dir = Path::new(&dir);
    let (mut hit, mut silent) = (0, Duration::ZERO);
    for n in 0..number("CONSTELLATION_NET_TEST_PAIRS", PAIRS) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (unanswered, longest) = rt.block_on(pair(n, me, dir));
        hit += unanswered;
        silent = silent.max(longest);
        let dropped = Instant::now();
        drop(rt);
        if dropped.elapsed() > Duration::from_millis(300) {
            println!("pair {n}: the runtime took {:?} to end", dropped.elapsed());
        }
    }
    let result = format!("{hit} {}", silent.as_millis());
    std::fs::write(dir.join(format!("result-{me}")), result).unwrap();
}
