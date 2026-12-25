//! A connection whose other end is gone is replaced soon, also when
//! packets still arrive on it.
//!
//! A host that lost its address closes the connections it had there. If the
//! network is away at that moment the peer does not hear of it, and later each
//! of its packets is answered with a stateless reset. One that the peer does
//! not recognise is a packet it cannot decrypt: no sign of life. It used to be
//! taken for one, for as long as the connection was not idle for 30 s.
//!
//! Here a UDP relay stands between two nodes. One node ends without a word,
//! and the relay goes on sending packets that belong to the other one's
//! connections and that nobody can decrypt.

use constellation_net::{P2p, Payload, PeerService, Peers, RelayPolicy};
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// A request gives up after 0.5 s, and the probe it starts after 3 s.
const BOUND: Duration = Duration::from_secs(10);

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

async fn spawn(id: u64) -> P2p {
    let topic = constellation_net::topic_for(Some(&[9u8; 32]), "dead-connection");
    P2p::spawn_with(iroh::SecretKey::generate(), topic, RelayPolicy::Disabled)
        .await
        .unwrap_or_else(|e| panic!("node {id}: {e:#}"))
}

/// The node's own port, on loopback.
fn loopback(p2p: &P2p) -> SocketAddr {
    let port = p2p.addr().addrs.iter().find_map(|a| match a {
        iroh::TransportAddr::Ip(sa) if sa.is_ipv4() => Some(sa.port()),
        _ => None,
    });
    SocketAddr::from(([127, 0, 0, 1], port.expect("the node is bound")))
}

/// Carries packets between the one node that uses it and `node`.
struct Relay {
    addr: SocketAddr,
    /// `node` is gone: the relay answers for it, with what cannot be decrypted.
    gone: Arc<AtomicBool>,
    junk: Arc<AtomicUsize>,
}

fn relay(node: SocketAddr) -> Relay {
    let front = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
    let back = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
    let relay = Relay {
        addr: front.local_addr().unwrap(),
        gone: Arc::default(),
        junk: Arc::default(),
    };
    let user = Arc::new(Mutex::new(None));
    std::thread::spawn({
        let (front, back, user) = (front.clone(), back.clone(), user.clone());
        move || {
            let mut buf = [0; 65536];
            loop {
                // (An error is what the kernel tells of an earlier packet.)
                let Ok((n, from)) = front.recv_from(&mut buf) else {
                    continue;
                };
                *user.lock().unwrap() = Some(from);
                let _ = back.send_to(&buf[..n], node);
            }
        }
    });
    let (gone, junk) = (relay.gone.clone(), relay.junk.clone());
    std::thread::spawn(move || {
        back.set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let mut buf = [0; 65536];
        // The last packets of the node's connections: each names, in the clear,
        // the connection it is for.
        let mut last: std::collections::VecDeque<Vec<u8>> = Default::default();
        loop {
            let got = back.recv_from(&mut buf);
            let Some(to) = *user.lock().unwrap() else {
                continue;
            };
            if gone.load(Ordering::SeqCst) {
                for packet in &last {
                    let _ = front.send_to(packet, to);
                    junk.fetch_add(1, Ordering::SeqCst);
                }
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }
            let Ok((n, _)) = got else {
                continue;
            };
            let _ = front.send_to(&buf[..n], to);
            let short_header = buf[0] & 0x80 == 0;
            if short_header && n > 40 {
                let mut packet = buf[..n].to_vec();
                packet[n - 1] ^= 0xff; // of the authentication tag
                last.push_back(packet);
                if last.len() > 16 {
                    last.pop_front();
                }
            }
        }
    });
    relay
}

#[test]
fn packets_nobody_can_decrypt_do_not_keep_a_dead_connection() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    };
    let (theirs, ours) = (runtime(), runtime());
    let gone = theirs.block_on(spawn(1));
    let relay = relay(loopback(&gone));
    let node = ours.block_on(spawn(2));
    let through_relay = iroh::EndpointAddr {
        id: gone.addr().id,
        addrs: [iroh::TransportAddr::Ip(relay.addr)].into(),
    };
    let records = vec![
        (
            1,
            gone.pubkey_hex(),
            serde_json::to_value(&through_relay).unwrap(),
        ),
        (
            2,
            node.pubkey_hex(),
            serde_json::to_value(node.addr()).unwrap(),
        ),
    ];
    let gone = Peers::new(gone, 1);
    theirs.block_on(async { gone.refresh_registry(records.clone()) });
    theirs.spawn({
        let gone = gone.clone();
        async move { gone.serve(Arc::new(Quiet(1))).await }
    });

    ours.block_on(async {
        let node = Peers::new(node, 2);
        node.refresh_registry(records);
        let ask = || node.request_to_node(1, &Payload::Ping { node_id: 2 });
        let begin = Instant::now();
        while ask().await.is_err() {
            assert!(begin.elapsed() < Duration::from_secs(30), "never connected");
        }
        // Enough packets of the connection it keeps.
        for _ in 0..20 {
            let _ = ask().await;
        }
        assert!(node.connection_alive(1).await);

        // (Without a word: its tasks are dropped, no connection is closed.)
        theirs.shutdown_background();
        relay.gone.store(true, Ordering::SeqCst);
        let begin = Instant::now();
        while node.connection_alive(1).await {
            assert!(
                begin.elapsed() < BOUND,
                "the connection to a node that is gone is still there after {:?}, with {} packets \
                 nobody can decrypt",
                begin.elapsed(),
                relay.junk.load(Ordering::SeqCst)
            );
            let _ = ask().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        println!("replaced after {:?}", begin.elapsed());
        assert!(relay.junk.load(Ordering::SeqCst) > 0);
    });
    drop(gone);
}
