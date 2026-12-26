//! The node's side of the P2P fast path (DESIGN.md §8): [`P2pBridge`],
//! the `constellation_net::PeerService` that hands every peer request to
//! the authority driver's sync task, and the endpoint's bring-up
//! ([`start_p2p`]) and registry refresh ([`refresh_peers`]). Moved from
//! the `constellation` binary into the engine in plan 31 C4c: it is how
//! an [`crate::Engine`] talks to its peers, whatever process hosts it.

use crate::{authority_driver, epoch, placement, sync};

/// Bridges the P2P layer to the daemon's sync task.
///
/// Both directions are latency-only. A `SegmentPublished` hint just
/// nudges the syncer, which would have polled anyway; a `LeaseRequest`
/// asks the sync task to flush and release, and S3's CAS remains the
/// authority for who actually holds the lease.
/// How long an epoch proposal's member-side S3 probe may take: a member
/// whose probe has not succeeded by then is treated as cut from S3 (and
/// may join, today's behaviour). Well inside the proposer's wait for the
/// answer (`epoch::PROPOSE_REQUEST_TIMEOUT`, 2 s), so a probe that hangs
/// in a real outage never turns the ack into a timeout — which would stop
/// the epoch from forming in exactly the outage it is for.
const EPOCH_MEMBER_S3_PROBE: std::time::Duration = std::time::Duration::from_millis(300);

/// The core's answer to a root that seals generation `gen`. `None`, no answer:
/// the core is gone, as at a stop. The root asks again; "holds nothing" would
/// end the generation without the rows held here.
async fn deleg_seal_answer(
    nudge: &tokio::sync::mpsc::UnboundedSender<sync::SyncRequest>,
    root: u64,
    req_id: u64,
    gen: u64,
) -> Option<constellation_net::Payload> {
    let (reply, receive) = tokio::sync::oneshot::channel();
    nudge
        .send(sync::SyncRequest::PeerDelegSeal { root, gen, reply })
        .ok()?;
    let (sealed, txs, prev_roots) = receive.await.ok()?;
    Some(constellation_net::Payload::DelegSealed {
        req_id,
        gen,
        sealed,
        txs: postcard::to_allocvec(&txs).ok()?,
        prev_roots,
    })
}

pub(crate) struct P2pBridge {
    pub(crate) node_id: u64,
    /// Plan 32 Step 0.1: executes a peer's snapshot batch when this node
    /// holds the root lease.
    pub(crate) snapshot_batches: std::sync::Arc<crate::snapshot_batch::SnapshotBatcher>,
    pub(crate) nudge: tokio::sync::mpsc::UnboundedSender<sync::SyncRequest>,
    /// The driver's urgent lane (`DriverDeps::urgent_rx`): renewals and
    /// the holder's heartbeat, which must not queue behind the ordinary
    /// requests on `nudge` (a lock or delegation renewal answered seconds
    /// late is a lapse; a heartbeat, a seal).
    pub(crate) urgent: tokio::sync::mpsc::UnboundedSender<sync::SyncRequest>,
    /// Shared with the driver off the core's step: when each holder was
    /// last heard from, and whether the driver is progressing.
    pub(crate) off_core: std::sync::Arc<crate::authority_driver::OffCore>,
    pub(crate) epochs: std::sync::Arc<epoch::EpochManager>,
    /// The bucket, for an epoch proposal's member-side S3 probe.
    pub(crate) store: std::sync::Arc<dyn object_store::ObjectStore>,
    pub(crate) coop: std::sync::Arc<crate::coop::Coop>,
    pub(crate) placement: std::sync::Arc<placement::Placement>,
}

impl P2pBridge {
    /// Plan 30 §M10's member-side S3 probe: one lease GET, bounded by
    /// [`EPOCH_MEMBER_S3_PROBE`]. A member whose own rounds are failing at
    /// S3 is in the outage and answers at once (a probe would only delay
    /// an epoch's formation, eating into the carried lease's window).
    async fn probe_s3(&self) -> bool {
        !self.epochs.s3_failing() && {
            let leases = replicix_objcas::LeaseStore::new(
                self.store.clone(),
                constellation_store_s3::log::PARTITION,
                replicix_objcas::LeaseMode::Cas,
            );
            matches!(
                tokio::time::timeout(EPOCH_MEMBER_S3_PROBE, leases.get()).await,
                Ok(Ok(_))
            )
        }
    }
}

impl P2pBridge {
    /// Plan 41 R2: answer a delegation renewal that reached this node's P2P
    /// service from outside the authority core, while the core is stuck in a
    /// step (`constellation_authority::deleg_lane::answer_root` decides and
    /// has the argument). The request was queued to the core already and is
    /// answered there in full; this is its RPC reply, so nothing waits on
    /// this node's runtime beyond the reply itself, and (plan 41 D3) for a
    /// tenure that can be taken over early, at most one read of the lease
    /// object ([`OffCore::answer_root_probing`]). Nothing unless the driver
    /// has been stuck (the common case costs one atomic read and a compare).
    async fn root_answer_off_core(
        &self,
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
    ) -> Option<constellation_net::Payload> {
        let ttl_ms = self
            .off_core
            .answer_root_probing(
                crate::authority_driver::deleg_root_lane_on(),
                crate::authority_driver::holder_stall_ms(),
                self.node_id,
                from,
                gen,
            )
            .await?;
        // Bookkeeping for the core, after the request it answers.
        let _ = self
            .urgent
            .send(sync::SyncRequest::DelegRenewAnsweredOffCore { gen, from, ttl_ms });
        Some(constellation_net::Payload::DelegRenewedOffCore {
            req_id,
            gen,
            round,
            ttl_ms,
        })
    }
}

impl constellation_net::PeerService for P2pBridge {
    /// EC2 follow-up 3c, as fixed for `epoch-member-lost`: a would-be
    /// proposer asks (`PingS3`), and this member probes S3 now — the same
    /// bounded lease GET a proposal's member rule uses — rather than
    /// trusting a last-answer time: a follower on the holder's log stream
    /// may not have made an S3 request for seconds, and in a real bucket
    /// outage its stale "yes" delayed the epoch past the holder's usable
    /// lease (it formed carrying nothing, and every write failed).
    fn s3_probe(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
        Box::pin(self.probe_s3())
    }

    fn segment_published(&self, part: &str, seq: u64, epoch: u64) {
        tracing::debug!(part, seq, epoch, "peer published a segment");
        // The core decides: a node following the holder's log stream has
        // it (or will) and ignores the hint; any other node tails now.
        let _ = self
            .nudge
            .send(sync::SyncRequest::SegmentHint { seq, epoch });
    }

    fn log_subscribe(
        &self,
        requester: u64,
        req_id: u64,
        from: u64,
        stamp: Option<constellation_net::WireStamp>,
    ) -> Option<tokio::sync::mpsc::Receiver<constellation_net::LogEvent>> {
        // The driver queues into `sink` (bounded in frames and in bytes)
        // and never waits; this relay hands frames to the stream writer
        // one at a time, so `queued_bytes` counts exactly what is waiting
        // for the subscriber.
        let (sink, mut queue) = tokio::sync::mpsc::channel(authority_driver::log_stream_queue());
        let (writer_tx, writer_rx) = tokio::sync::mpsc::channel(1);
        let queued_bytes = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        self.nudge
            .send(sync::SyncRequest::LogSubscribe {
                requester,
                req: req_id,
                from,
                sink,
                queued_bytes: queued_bytes.clone(),
                stamp: stamp.map(crate::echo_wire::stamp_from_wire),
            })
            .ok()?;
        tokio::spawn(async move {
            while let Some(event) = queue.recv().await {
                if let constellation_net::LogEvent::Frame {
                    segment: Some((_, bytes)),
                    ..
                } = &event
                {
                    queued_bytes
                        .fetch_sub(bytes.len() as u64, std::sync::atomic::Ordering::Relaxed);
                }
                if writer_tx.send(event).await.is_err() {
                    return;
                }
            }
        });
        Some(writer_rx)
    }

    fn lease_requested(
        &self,
        part: String,
        requester: u64,
        epoch_applied: Option<u64>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let declined = constellation_net::Payload::LeaseHandoff {
                part: part.clone(),
                epoch: 0,
                released: false,
                etag: None,
                head_seq: None,
            };
            let (tx, rx) = tokio::sync::oneshot::channel();
            if self
                .nudge
                .send(sync::SyncRequest::HandOff {
                    requester,
                    epoch_applied,
                    reply: tx,
                })
                .is_err()
            {
                return declined;
            }
            match rx.await {
                Ok(constellation_authority::HandoffAnswer::Released { epoch, head_seq }) => {
                    tracing::info!(part, requester, epoch, "handed the lease to a peer");
                    constellation_net::Payload::LeaseHandoff {
                        part,
                        epoch,
                        released: true,
                        etag: None,
                        head_seq,
                    }
                }
                // A continuation epoch's hold: one transfer of one key.
                Ok(constellation_authority::HandoffAnswer::Hold(offer)) => {
                    tracing::info!(
                        part,
                        requester,
                        n = offer.n.0,
                        reoffer = offer.kind == constellation_authority::OfferKind::Reoffer,
                        "offered the epoch hold to a peer"
                    );
                    constellation_net::Payload::EpochHoldOffer {
                        part,
                        key_node: offer.key.node,
                        key_epoch: offer.key.epoch,
                        key_expires_unix_ms: offer.key.expires_unix_ms,
                        n: offer.n.0,
                        reoffer: offer.kind == constellation_authority::OfferKind::Reoffer,
                    }
                }
                // Not ours, flush failed, or the task went away: the
                // requester falls back to the S3 path, which is always
                // correct — it just costs the TTL wait.
                Ok(constellation_authority::HandoffAnswer::Declined { .. }) | Err(_) => declined,
            }
        })
    }

    fn deleg_backup_append_requested(
        &self,
        from: u64,
        req_id: u64,
        gen: u64,
        txs: Vec<u8>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let sealed = constellation_net::Payload::DelegBackupAck {
                req_id,
                gen,
                acked: 0,
                sealed: true,
            };
            let Ok(txs) =
                constellation_meta::from_bytes_exact::<Vec<constellation_meta::DelegateTx>>(&txs)
            else {
                return sealed;
            };
            let (reply, receive) = tokio::sync::oneshot::channel();
            if self
                .nudge
                .send(sync::SyncRequest::PeerDelegBackupAppend {
                    from,
                    gen,
                    txs,
                    reply,
                })
                .is_err()
            {
                return sealed;
            }
            match receive.await {
                Ok((acked, is_sealed)) => constellation_net::Payload::DelegBackupAck {
                    req_id,
                    gen,
                    acked,
                    sealed: is_sealed,
                },
                Err(_) => sealed,
            }
        })
    }

    fn deleg_seal_requested(
        &self,
        root: u64,
        req_id: u64,
        gen: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Option<constellation_net::Payload>> + Send + '_>,
    > {
        Box::pin(deleg_seal_answer(&self.nudge, root, req_id, gen))
    }

    fn seal_tail_requested(
        &self,
        claimant: u64,
        req_id: u64,
        (epoch, config_version, from_seq): (u64, u64, u64),
        key: constellation_net::LeaseKeyWire,
        (kept, tenure, closed_hold): (bool, (u64, u64), bool),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let none = constellation_net::Payload::SealedTail {
                req_id,
                epoch,
                held: false,
                empty: false,
                txs: Vec::new(),
                through: 0,
                next: None,
                members: Vec::new(),
                sealed: Vec::new(),
                refused: 0,
                short: None,
                loose: Vec::new(),
            };
            let (reply, receive) = tokio::sync::oneshot::channel();
            if self
                .nudge
                .send(sync::SyncRequest::PeerSealTail {
                    claimant,
                    epoch,
                    config_version,
                    from_seq,
                    key: replicix_objcas::RenewalKey {
                        holder: key.holder,
                        epoch: key.epoch,
                        holder_clock: key.holder_clock,
                        holder_wait_ms: key.holder_wait_ms,
                        released: key.released,
                    },
                    kept,
                    tenure,
                    closed_hold,
                    reply,
                })
                .is_err()
            {
                return none;
            }
            match receive.await {
                Ok(a) => constellation_net::Payload::SealedTail {
                    req_id,
                    epoch,
                    held: a.held,
                    empty: a.empty,
                    txs: postcard::to_allocvec(&a.txs).unwrap_or_default(),
                    through: a.through,
                    next: a.next,
                    members: a.members,
                    sealed: a.sealed,
                    refused: a.refused,
                    short: a.short,
                    loose: a.loose,
                },
                Err(_) => none,
            }
        })
    }

    fn epoch_proposed(
        &self,
        epoch_id: String,
        members: Vec<u64>,
        base: Vec<(String, u64)>,
        proposer: u64,
        epoch_slack: u32,
        closed: Option<constellation_net::EpochOver>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            // Plan 30 §M10 (the member rule, see `handle_propose_checked`):
            // probe S3 now — one lease GET, bounded — rather than trust a
            // last-success time that a follower on the holder's log stream
            // may not have refreshed for seconds.
            // A member whose own rounds are failing at S3 is in the
            // outage: it joins at once (a probe would only delay the
            // formation, eating into the carried lease's usable window).
            let reaches_s3 = self.probe_s3().await;
            let answer = self.epochs.handle_propose_checked(
                epoch_id,
                members,
                base,
                proposer,
                epoch_slack,
                reaches_s3,
                closed.as_ref(),
            );
            if matches!(
                answer,
                constellation_net::Payload::EpochAck { accepted: true, .. }
            ) {
                // This node may have left an epoch for it.
                let _ = self.nudge.send(sync::SyncRequest::EpochChanged);
            }
            answer
        })
    }

    fn epoch_queried(&self, epoch_id: &str, retired: bool) -> constellation_net::EpochVerdict {
        self.epochs.handle_query(epoch_id, retired)
    }

    fn epoch_aborted(&self, epoch_id: String, proposer: u64) {
        if self.epochs.handle_abort(&epoch_id, proposer) {
            let _ = self.nudge.send(sync::SyncRequest::EpochChanged);
        }
    }

    fn epoch_activated(&self, activation: constellation_net::EpochActivation) {
        self.epochs.handle_activate(activation);
        let _ = self.nudge.send(sync::SyncRequest::EpochChanged);
        let _ = self.nudge.send(sync::SyncRequest::Nudge);
    }

    fn promise_requested(
        &self,
        requester: u64,
        req_id: u64,
        key: constellation_net::LeaseKeyWire,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let refuse = constellation_net::Payload::PromiseReply {
                req_id,
                granted: false,
                epoch_slack: 0,
            };
            if crate::fault::p2p_denied(requester) {
                // Fault injection: the link is cut; no answer.
                tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                return refuse;
            }
            let (reply, receive) = tokio::sync::oneshot::channel();
            if self
                .nudge
                .send(sync::SyncRequest::PeerPromiseRequest {
                    requester,
                    key: replicix_objcas::RenewalKey {
                        holder: key.holder,
                        epoch: key.epoch,
                        holder_clock: key.holder_clock,
                        holder_wait_ms: key.holder_wait_ms,
                        released: key.released,
                    },
                    reply,
                })
                .is_err()
            {
                return refuse;
            }
            match receive.await {
                Ok((granted, epoch_slack)) => constellation_net::Payload::PromiseReply {
                    req_id,
                    granted,
                    epoch_slack,
                },
                Err(_) => refuse,
            }
        })
    }

    fn lease_probed(
        &self,
        requester: u64,
        req_id: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        use constellation_authority::ProbedLease;
        use constellation_net::{LeaseReadWire, Payload};
        Box::pin(async move {
            let failed = Payload::LeaseProbeReply {
                req_id,
                read: LeaseReadWire::Failed,
            };
            if crate::fault::p2p_denied(requester) {
                // Fault injection: the link is cut; no answer.
                tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                return failed;
            }
            let (reply, receive) = tokio::sync::oneshot::channel();
            if self
                .nudge
                .send(sync::SyncRequest::PeerLeaseProbe { requester, reply })
                .is_err()
            {
                return failed;
            }
            let read = match receive.await {
                Ok(ProbedLease::Absent) => LeaseReadWire::Absent,
                Ok(ProbedLease::Object(lease)) => match serde_json::to_vec(&lease) {
                    Ok(bytes) => LeaseReadWire::Object(bytes),
                    Err(_) => LeaseReadWire::Failed,
                },
                Ok(ProbedLease::Failed) | Err(_) => LeaseReadWire::Failed,
            };
            Payload::LeaseProbeReply { req_id, read }
        })
    }

    fn cache_digest(&self, digest: constellation_net::DigestSnapshot) {
        self.coop.apply_digest(digest);
    }

    fn cache_digest_delta(&self, delta: constellation_net::DigestDelta) {
        self.coop.apply_delta(delta);
    }

    fn cache_summary(&self, node_id: u64, summary: constellation_net::reconcile::Summary) {
        self.coop.apply_summary(node_id, summary);
    }

    fn cache_set_delta(&self, node_id: u64, delta: constellation_net::reconcile::Delta) {
        self.coop.apply_set_delta(node_id, delta);
    }

    fn reconcile_requested(
        &self,
        queries: Vec<constellation_net::reconcile::Query>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move { self.coop.reconcile_reply(queries).await })
    }

    fn replay_requested(
        &self,
        incarnation: u64,
        after_seq: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move { self.coop.replay_reply(incarnation, after_seq) })
    }

    fn serve_chunk(
        &self,
        hash: [u8; 32],
        from_hex: String,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        constellation_net::ServedChunk,
                        constellation_net::ChunkDecline,
                    >,
                > + Send
                + '_,
        >,
    > {
        Box::pin(async move { self.coop.serve_chunk(hash, &from_hex).await })
    }

    fn node_id(&self) -> u64 {
        self.node_id
    }

    fn condemned_published(&self, epoch: u64) {
        let coop = self.coop.clone();
        tokio::spawn(async move { coop.look_at_pointer(epoch).await });
    }

    fn chunks_durable(
        &self,
        from: u64,
        hashes: Vec<[u8; 32]>,
        proven_under: Option<(u64, i64, Option<String>)>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let proven_under = proven_under.map(|(epoch, published_ms, e_tag)| {
                constellation_store_s3::PointerSeen {
                    id: constellation_store_s3::PointerId::from_parts((epoch, published_ms)),
                    e_tag,
                }
            });
            let (reply, done) = tokio::sync::oneshot::channel();
            let hashes = hashes
                .into_iter()
                .map(replicix_chunkfmt::ChunkHash)
                .collect();
            if self
                .nudge
                .send(sync::SyncRequest::ChunksDurable {
                    from,
                    hashes,
                    proven_under,
                    reply,
                })
                .is_ok()
            {
                let _ = done.await;
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn mutate_requested(
        &self,
        part: String,
        requester: u64,
        req_id: u64,
        _epoch_seen: u64,
        op: Vec<u8>,
        rid: (u64, u32, u64),
        acked_through: u64,
        deps: Vec<u8>,
        pending: Vec<[u8; 32]>,
        proven_under: Option<(u64, i64)>,
        applied: u64,
        lock_tag: Vec<(u64, u64, i64, i64, u64, i64)>,
        settle: bool,
        routed_gen: u64,
        touched_gen: u64,
        inbox_ever: bool,
        echo: Option<constellation_net::WireEcho>,
        df: constellation_net::WireDoubtFence,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            // The token's receipt, on this node's honour clock, at the
            // earliest point this node has the op (plan 43 C7b, row 6): the
            // token is honoured for the time its holder said it had left
            // from here, however long the op then queues.
            let recv = constellation_platform::clock::protocol().honour();
            let _ = part;
            let pending = pending
                .into_iter()
                .map(replicix_chunkfmt::ChunkHash)
                .collect();
            let rid = constellation_meta::Rid {
                node: rid.0,
                incarnation: rid.1,
                seq: rid.2,
            };
            let (reply, receive) = tokio::sync::oneshot::channel();
            let started = std::time::Instant::now();
            tracing::trace!(target: "constellation::fwd", rid = rid.seq, rnode = rid.node, "mutate request queued");
            let (
                outcome,
                base,
                position,
                gen,
                (own_chunks, own_rows),
                (committed, non_stealable),
                stamp,
            ) = if self
                .nudge
                .send(sync::SyncRequest::Mutate {
                    requester,
                    op,
                    rid,
                    acked_through,
                    deps,
                    pending,
                    proven_under,
                    applied,
                    tag: constellation_meta::locks::LockTag::from_wire(&lock_tag, Some(recv)),
                    settle,
                    routed_gen,
                    touched_gen,
                    inbox_ever,
                    echo: echo.map(crate::echo_wire::echo_from_wire),
                    df: crate::echo_wire::df_from_wire(df),
                    reply,
                })
                .is_ok()
            {
                receive.await.unwrap_or((
                    constellation_meta::MutateOutcome::Busy,
                    None,
                    constellation_meta::Position::ZERO,
                    0,
                    (constellation_meta::OwnChunks::None, None),
                    (false, false),
                    None,
                ))
            } else {
                (
                    constellation_meta::MutateOutcome::Busy,
                    None,
                    constellation_meta::Position::ZERO,
                    0,
                    (constellation_meta::OwnChunks::None, None),
                    (false, false),
                    None,
                )
            };
            tracing::trace!(target: "constellation::fwd", rid = rid.seq, rnode = rid.node, "mutate reply taken");
            tracing::trace!(
                requester,
                service_us = started.elapsed().as_micros() as u64,
                "forwarded mutate served"
            );
            let own_wire = own_chunks.to_wire();
            constellation_net::Payload::MutateReply {
                req_id,
                outcome: outcome.to_postcard().unwrap_or_default(),
                base,
                position_seq: position.seq,
                position_pending: position.pending.map(|p| (p.epoch, p.jseq)),
                position_streams: position.streams_wire(),
                gen,
                own_chunks: own_wire.0,
                own_inos: own_wire.1,
                own_rows: constellation_meta::OwnRows::to_wire(own_rows.as_ref()),
                committed,
                non_stealable,
                stamp: stamp.map(crate::echo_wire::stamp_to_wire),
            }
        })
    }

    fn snapshot_batch_requested(
        &self,
        requester: u64,
        req_id: u64,
        rid: (u64, u32, u64),
        items: Vec<constellation_net::SnapshotItem>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            tracing::debug!(
                requester,
                items = items.len(),
                "snapshot batch forwarded to this node"
            );
            // The rid keys this node's dedup: a peer may only name its own.
            if rid.0 != requester {
                let outcome = constellation_net::SnapshotBatchOutcome::Failed(format!(
                    "batch rid belongs to node {}, not the requester {requester}",
                    rid.0
                ));
                return constellation_net::Payload::SnapshotBatchReply { req_id, outcome };
            }
            let mut outcome = self
                .snapshot_batches
                .execute(crate::snapshot_batch::rid_from_wire(rid), &items)
                .await;
            // Reasons name paths: bound them, or a large batch's reply
            // outgrows the frame after the batch has run.
            outcome.clip_reasons();
            constellation_net::Payload::SnapshotBatchReply { req_id, outcome }
        })
    }

    fn delegate_stream(
        &self,
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        txs: Vec<u8>,
        leaving: Vec<u8>,
        leaving_barriers: Vec<u8>,
        released: Vec<u8>,
        stamp: Option<constellation_net::WireStamp>,
        proven_under: Option<(u64, i64)>,
    ) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let released = if released.is_empty() {
            Ok(None)
        } else {
            constellation_meta::from_bytes_exact::<constellation_meta::locks::ReleaseNote>(
                &released,
            )
            .map(Some)
        };
        let (Ok(txs), Ok(leaving), Ok(leaving_barriers), Ok(released)) = (
            constellation_meta::from_bytes_exact::<Vec<constellation_meta::DelegateTx>>(&txs),
            constellation_meta::from_bytes_exact::<Vec<constellation_meta::locks::GrantWire>>(
                &leaving,
            ),
            constellation_meta::from_bytes_exact::<Vec<(u64, i64)>>(&leaving_barriers),
            released,
        ) else {
            tracing::warn!(
                from,
                gen = %constellation_meta::delegation::GenLabel::of(gen),
                "dropping a delegate stream batch that does not decode"
            );
            return;
        };
        let _ = self.nudge.send(sync::SyncRequest::PeerDelegateStream {
            from,
            req_id,
            gen,
            round,
            txs,
            leaving,
            leaving_barriers,
            released,
            stamp: stamp.map(crate::echo_wire::stamp_from_wire),
            proven_under,
        });
    }

    fn delegate_stream_acked(
        &self,
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        through: u64,
        committed: u64,
        refused: bool,
        archive_bound: bool,
        committed_on_group: u64,
    ) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerDelegateStreamAck {
            from,
            req_id,
            gen,
            round,
            through,
            committed,
            refused,
            archive_bound,
            committed_on_group,
        });
    }

    fn deleg_renew(
        &self,
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        backup: u64,
        stream_head: u64,
        stream_head_at: i64,
        first: bool,
        stamp: Option<constellation_net::WireStamp>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Option<constellation_net::Payload>> + Send + '_>,
    > {
        if crate::fault::p2p_denied(from) {
            return Box::pin(async { None });
        }
        let _ = self.urgent.send(sync::SyncRequest::PeerDelegRenew {
            from,
            req_id,
            gen,
            round,
            backup,
            stream_head,
            stream_head_at,
            first,
            stamp: stamp.map(crate::echo_wire::stamp_from_wire),
        });
        Box::pin(self.root_answer_off_core(from, req_id, gen, round))
    }

    fn deleg_renew_off_core(
        &self,
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Option<constellation_net::Payload>> + Send + '_>,
    > {
        if crate::fault::p2p_denied(from) {
            return Box::pin(async { None });
        }
        let _ = self.urgent.send(sync::SyncRequest::PeerDelegRenewOffCore {
            from,
            req_id,
            gen,
            round,
        });
        Box::pin(self.root_answer_off_core(from, req_id, gen, round))
    }

    fn deleg_renewed(
        &self,
        from: u64,
        req_id: u64,
        gen: u64,
        round: u64,
        ttl_ms: u64,
        locks: Vec<u8>,
        lock_grace_ms: u64,
        lock_floor: Vec<u8>,
        lock_cut_at: i64,
        lock_cut: Vec<u8>,
        lock_barrier: i64,
        lock_carry: Vec<u8>,
        sent_at: i64,
        ends: bool,
    ) {
        // Before anything that can wait: a stuck core takes it much later.
        let arrived = constellation_platform::clock::protocol().honour();
        if crate::fault::p2p_denied(from) {
            return;
        }
        // What the root granted, for the off-core renewal lane's period
        // (`OffCore::note_granted_ttl`): the core's bookkeeping is behind
        // its step, and a grant the root capped is shorter than the period
        // it renews at. Advisory: it can only shorten the lane's period.
        if ttl_ms > 0 {
            self.off_core.note_granted_ttl(from, gen, round, ttl_ms);
        }
        // On the urgent lane, as the renewal was at the root: a grant
        // handled late here lapses all the same.
        let _ = self.urgent.send(sync::SyncRequest::PeerDelegRenewed {
            from,
            req_id,
            gen,
            round,
            ttl_ms,
            locks: crate::locks::grants_of(&locks),
            lock_grace_ms,
            lock_floor: crate::locks::floor_of(&lock_floor),
            lock_cut_at,
            lock_cut: Box::new(crate::locks::floor_of(&lock_cut)),
            lock_barrier,
            lock_carry: crate::locks::carry_of(&lock_carry),
            sent_at,
            ends,
            arrived,
        });
    }

    fn release_requested(&self, root: u64, req_id: u64, gen: u64, dirs: Vec<u8>, why: u8) {
        if crate::fault::p2p_denied(root) {
            return;
        }
        let Ok(dirs) = constellation_meta::from_bytes_exact::<Vec<u64>>(&dirs) else {
            tracing::warn!(root, "dropping a release request that does not decode");
            return;
        };
        let Some(why) = constellation_authority::ReleaseWhy::from_wire(why) else {
            tracing::warn!(root, why, "dropping a release request of an unknown kind");
            return;
        };
        let _ = self.nudge.send(sync::SyncRequest::PeerReleaseRequest {
            root,
            req_id,
            gen,
            dirs,
            why,
        });
    }

    fn chunk_handoff_requested(
        &self,
        requester: u64,
        req_id: u64,
        hashes: Vec<[u8; 32]>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let (reply, receive) = tokio::sync::oneshot::channel();
            let sent = self
                .nudge
                .send(sync::SyncRequest::AcceptHandoff {
                    requester,
                    hashes: hashes
                        .into_iter()
                        .map(replicix_chunkfmt::ChunkHash)
                        .collect(),
                    reply,
                })
                .is_ok();
            let uploaded = sent && receive.await.unwrap_or(false);
            constellation_net::Payload::ChunkHandoffReply { req_id, uploaded }
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn read_index_requested(
        &self,
        requester: u64,
        req_id: u64,
        ino: u64,
        dir: bool,
        name: Option<String>,
        ahead: u8,
        ahead_dir: u64,
        ahead_name: String,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let (reply, receive) = tokio::sync::oneshot::channel();
            let sent = self
                .nudge
                .send(sync::SyncRequest::PeerReadIndex {
                    requester,
                    ino,
                    dir,
                    name,
                    ahead: match ahead {
                        1 => constellation_authority::ReadAhead::Listing,
                        2 => constellation_authority::ReadAhead::Siblings {
                            dir: ahead_dir,
                            name: ahead_name,
                        },
                        _ => constellation_authority::ReadAhead::None,
                    },
                    reply,
                })
                .is_ok();
            let outcome = if sent {
                receive
                    .await
                    .unwrap_or(constellation_authority::ReadIndexOutcome::Busy)
            } else {
                constellation_authority::ReadIndexOutcome::Busy
            };
            use constellation_authority::ReadIndexOutcome as O;
            let (status, holder, gen, position, grant, ahead_grants) = match outcome {
                O::Ok {
                    position,
                    grant,
                    ahead,
                } => (
                    0,
                    0,
                    0,
                    position,
                    grant.map(|g| (g.id, g.ttl_ms, g.epoch)),
                    ahead.map(|a| (a.ttl_ms, a.epoch, a.grants)),
                ),
                O::NotHolder { holder, gen } => (
                    1,
                    holder,
                    gen,
                    constellation_meta::Position::ZERO,
                    None,
                    None,
                ),
                O::Busy => (2, 0, 0, constellation_meta::Position::ZERO, None, None),
            };
            constellation_net::Payload::ReadIndexReply {
                req_id,
                status,
                holder,
                gen,
                position_seq: position.seq,
                position_pending: position.pending.map(|p| (p.epoch, p.jseq)),
                grant,
                position_streams: position.streams_wire(),
                ahead: ahead_grants,
            }
        })
    }

    fn backup_append_requested(
        &self,
        holder: u64,
        req_id: u64,
        epoch: u64,
        (config_version, candidacy): (u64, u64),
        from: u64,
        txs: Vec<u8>,
        through: u64,
        (sent_ms, expires_ms, clock): (i64, i64, u64),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            // `sealed` is the safe refusal: the holder never counts this
            // node again until a reconfiguration (a node that cannot
            // persist the append must not be credited).
            let refuse = constellation_net::Payload::BackupAck {
                req_id,
                epoch,
                acked: 0,
                sealed: true,
                fresh: false,
                stamp: None,
            };
            if crate::fault::p2p_denied(holder) {
                // Fault injection: the link is cut; no answer.
                tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                return refuse;
            }
            let Ok(txs) =
                constellation_meta::from_bytes_exact::<Vec<constellation_meta::BackupTx>>(&txs)
            else {
                return refuse;
            };
            tracing::trace!(target: "constellation::fwd", from, "append queued");
            // Heard from now, whenever the core gets to it (`OffCore`).
            // Arrival on this node's wait clock (plan 43 C7-H1), the clock
            // the core's seal watch counts silence on, with the holder's
            // readings the append carries (plan 43 C7b, row 24: never a
            // wall expiry).
            let arrival = constellation_platform::clock::protocol().wait().0;
            self.off_core
                .note_holder_heard(holder, epoch, arrival, (clock, sent_ms, expires_ms));
            let (reply, receive) = tokio::sync::oneshot::channel();
            if self
                .nudge
                .send(sync::SyncRequest::PeerBackupAppend {
                    holder,
                    epoch,
                    config_version,
                    candidacy,
                    from,
                    txs,
                    through,
                    stamp: (sent_ms, expires_ms, clock),
                    reply,
                })
                .is_err()
            {
                return refuse;
            }
            let out = match receive.await {
                Ok((acked, sealed, fresh, stamp)) => constellation_net::Payload::BackupAck {
                    req_id,
                    epoch,
                    acked,
                    sealed,
                    fresh,
                    stamp: stamp.map(crate::echo_wire::stamp_to_wire),
                },
                Err(_) => refuse,
            };
            tracing::trace!(target: "constellation::fwd", from, "append reply taken");
            out
        })
    }

    fn backup_hold(&self, holder: u64, epoch: u64, for_ms: u64) {
        if crate::fault::p2p_denied(holder) {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerBackupHold {
            holder,
            epoch,
            for_ms,
        });
    }

    fn stream_ahead(
        &self,
        from: u64,
        epoch: u64,
        base: u64,
        txs: Vec<u8>,
        (rows, lone): (bool, Vec<u64>),
    ) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let Ok(txs) =
            constellation_meta::from_bytes_exact::<Vec<constellation_meta::BackupTx>>(&txs)
        else {
            return;
        };
        if !txs.is_empty() && crate::fault::stream_rows_held() {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerStreamAhead {
            from,
            epoch,
            base,
            txs,
            committed: constellation_authority::Committed { rows, lone },
        });
    }

    fn stream_ahead_ack(&self, from: u64, epoch: u64, through: u64) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerStreamAheadAck {
            from,
            epoch,
            through,
        });
    }

    fn stream_ahead_refused(&self, from: u64, epoch: u64, sealed: bool) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerStreamAheadRefused {
            from,
            epoch,
            sealed,
        });
    }

    fn holder_alive(
        &self,
        holder: u64,
        epoch: u64,
        candidacy: u64,
        listed: bool,
        beat: constellation_net::Beat,
    ) -> bool {
        let now = constellation_platform::clock::protocol().wait().0;
        if crate::fault::p2p_denied(holder) {
            return false;
        }
        if listed {
            self.off_core.note_holder_heard(
                holder,
                epoch,
                now,
                (beat.clock, beat.sent_ms, beat.expires_ms),
            );
        }
        let _ = self.urgent.send(sync::SyncRequest::PeerHolderAlive {
            holder,
            epoch,
            candidacy,
            listed,
            at_unix_ms: now,
            beat,
        });
        // The holder gives a backup that says so longer to acknowledge
        // (`Event::BackupAlive`): true only while this node's driver is
        // progressing, so a hung core does not earn it.
        self.off_core.core_responsive(now)
    }

    fn lock_requested(
        &self,
        requester: u64,
        req_id: u64,
        ino: u64,
        exclusive: bool,
        blocking: bool,
        sent: i64,
        clock: u64,
        incarnation: u32,
        waited_ms: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let (reply, receive) = tokio::sync::oneshot::channel();
            let outcome = if self
                .nudge
                .send(sync::SyncRequest::PeerLockRequest {
                    requester,
                    ino,
                    mode: crate::locks::mode_of(exclusive),
                    blocking,
                    sent,
                    clock,
                    incarnation,
                    waited_ms,
                    reply,
                })
                .is_ok()
            {
                // Bounded: the requester gives up after one forward
                // timeout (and asks again), so an answer later than this
                // reaches nobody; one that never comes (the core dropped
                // the request) must not keep this task and its stream.
                let bound =
                    std::time::Duration::from_millis(2 * crate::forward::forward_timeout_ms());
                match tokio::time::timeout(bound, receive).await {
                    Ok(Ok(outcome)) => outcome,
                    _ => constellation_authority::LockOutcome::Busy,
                }
            } else {
                constellation_authority::LockOutcome::Busy
            };
            constellation_net::Payload::LockReply {
                req_id,
                outcome: crate::locks::outcome_wire(&outcome),
            }
        })
    }

    fn lock_recall_requested(
        &self,
        owner: u64,
        req_id: u64,
        ino: u64,
        grant: (u64, u64),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let (reply, receive) = tokio::sync::oneshot::channel();
            let sent = self
                .nudge
                .send(sync::SyncRequest::PeerLockRecall {
                    owner,
                    ino,
                    grant: crate::locks::grant_of(grant),
                    reply,
                })
                .is_ok();
            // A dropped reply (daemon shutting down) acks nothing: the
            // owner recalls again, and outwaits the grant.
            let again = if sent { receive.await.ok() } else { None };
            constellation_net::Payload::LockRecalled {
                req_id: again.map_or(0, |_| req_id),
                again: again.unwrap_or(true),
            }
        })
    }

    fn lock_renew_requested(
        &self,
        from: u64,
        req_id: u64,
        entries: Vec<constellation_net::LockRenewWire>,
        sent: (u64, i64),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let (reply, receive) = tokio::sync::oneshot::channel();
            let sent = self
                .urgent
                .send(sync::SyncRequest::PeerLockRenew {
                    from,
                    entries: crate::locks::renew_entries_of(entries),
                    sent,
                    reply,
                })
                .is_ok();
            let results = if sent { receive.await.ok() } else { None };
            match results {
                Some(results) => constellation_net::Payload::LockRenewed {
                    req_id,
                    results: crate::locks::renew_results_wire(&results),
                },
                // Unanswered: a reply for no request, which the renewer
                // treats as a failed renewal and retries.
                None => constellation_net::Payload::LockRenewed {
                    req_id: 0,
                    results: Vec::new(),
                },
            }
        })
    }

    fn lock_test_requested(
        &self,
        requester: u64,
        req_id: u64,
        ino: u64,
        exclusive: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let (reply, receive) = tokio::sync::oneshot::channel();
            let outcome = if self
                .nudge
                .send(sync::SyncRequest::PeerLockTest {
                    requester,
                    ino,
                    mode: crate::locks::mode_of(exclusive),
                    reply,
                })
                .is_ok()
            {
                receive
                    .await
                    .unwrap_or(constellation_authority::LockTestOutcome::NotOwner { owner: 0 })
            } else {
                constellation_authority::LockTestOutcome::NotOwner { owner: 0 }
            };
            constellation_net::Payload::LockTestReply {
                req_id,
                outcome: crate::locks::test_outcome_wire(outcome),
            }
        })
    }

    fn lock_granted(
        &self,
        from: u64,
        ino: u64,
        sent: i64,
        outcome: constellation_net::LockOutcomeWire,
        clock: u64,
    ) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerLockGranted {
            from,
            ino,
            sent,
            outcome: crate::locks::outcome_of(outcome),
            clock,
        });
    }

    fn delegate_stream_resume(&self, from: u64, gen: u64) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let _ = self
            .nudge
            .send(sync::SyncRequest::PeerDelegateStreamResume { from, gen });
    }

    fn lock_cancel(&self, from: u64, ino: u64, exclusive: bool, shared: bool, upto: i64) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerLockCancel {
            from,
            ino,
            exclusive,
            shared,
            upto,
        });
    }

    fn lock_released(&self, from: u64, ino: u64, grant: (u64, u64), position: &[u8]) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerLockReleased {
            from,
            ino,
            grant: crate::locks::grant_of(grant),
            position: constellation_meta::Position::from_postcard(position),
        });
    }

    fn epoch_hold_nudged(&self, from: u64, key: (u64, u64, i64), n: u32) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerEpochHoldNudge {
            from,
            key: constellation_authority::Carrier {
                node: key.0,
                epoch: key.1,
                expires_unix_ms: key.2,
            },
            n: constellation_authority::XferNo(n),
        });
    }

    fn lock_mirror(
        &self,
        from: u64,
        ver: u64,
        grants: Vec<u8>,
        floor: Vec<u8>,
        final_for: Option<(u64, u64, i64, u64)>,
    ) {
        if crate::fault::p2p_denied(from) {
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::PeerLockMirror {
            from,
            ver,
            grants: crate::locks::grants_of(&grants),
            floor: crate::locks::floor_of(&floor),
            final_for,
        });
    }

    fn read_recall_requested(
        &self,
        holder: u64,
        req_id: u64,
        ino: u64,
        grant: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let (reply, receive) = tokio::sync::oneshot::channel();
            if self
                .nudge
                .send(sync::SyncRequest::PeerRecall {
                    holder,
                    ino,
                    grant,
                    reply,
                })
                .is_ok()
            {
                // Acked only once the delegation is no longer honoured;
                // a dropped reply (daemon shutting down) acks nothing.
                if receive.await.is_err() {
                    return constellation_net::Payload::ReadRecalled { req_id: 0 };
                }
                return constellation_net::Payload::ReadRecalled { req_id };
            }
            constellation_net::Payload::ReadRecalled { req_id: 0 }
        })
    }

    fn read_void_requested(
        &self,
        root: u64,
        req_id: u64,
        gen: u64,
        restart: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = constellation_net::Payload> + Send + '_>>
    {
        Box::pin(async move {
            let (reply, receive) = tokio::sync::oneshot::channel();
            if self
                .nudge
                .send(sync::SyncRequest::PeerReadVoid {
                    root,
                    gen,
                    restart,
                    reply,
                })
                .is_ok()
            {
                // Acked only once the stream's grants are no longer honoured;
                // a dropped reply (daemon shutting down) acks nothing.
                if receive.await.is_err() {
                    return constellation_net::Payload::ReadRecalled { req_id: 0 };
                }
                return constellation_net::Payload::ReadRecalled { req_id };
            }
            constellation_net::Payload::ReadRecalled { req_id: 0 }
        })
    }

    fn lease_offered(&self, _part: String, epoch: u64) {
        // Only while this node writes: see `Placement::writing_now`.
        if !self.placement.writing_now() {
            tracing::debug!(epoch, "declining a lease offer: not writing now");
            return;
        }
        let _ = self.nudge.send(sync::SyncRequest::ClaimOffer { epoch });
    }

    fn peer_rtts(&self, node_id: u64, rtts: Vec<(u64, u16)>) {
        self.placement.note_peer_rtts(node_id, rtts);
    }
}

/// A P2P endpoint bound before the engine that will use it starts
/// ([`crate::Engine::preopen`]): the node key loaded, the endpoint bound
/// and its first interface scan done. Nobody can reach it until the
/// engine publishes its address (relays off) or it dials anyone — so it
/// may be bound while another process of the same node identity still
/// serves (plan 37 §8's standby), and is dropped unused if no start
/// takes it.
pub struct BoundP2p {
    p2p: constellation_net::P2p,
    topic: constellation_net::TopicId,
}

/// The filesystem's gossip topic: E2E filesystems seed it from the
/// keyring (never on S3 in the clear); non-E2E uses `meta.json`. A
/// pre-secret filesystem with no seed at all falls back to the UUID.
fn gossip_topic(
    fsmeta: &constellation_store_s3::FsMeta,
    e2e_keys: Option<&constellation_store_s3::SharedE2eKeys>,
) -> constellation_net::TopicId {
    let e2e_seed = e2e_keys.map(|keys| *keys.gossip_secret());
    let seed = e2e_seed.or_else(|| fsmeta.gossip_seed());
    if seed.is_none() {
        tracing::info!(
            "filesystem predates gossip_secret; deriving the topic from its UUID \
             (weaker: the UUID is not a secret)"
        );
    }
    constellation_net::topic_for(seed.as_ref(), &fsmeta.uuid.to_string())
}

/// Bind the endpoint [`start_p2p`] would (key, topic, bind, the first
/// interface scan), or `None` (P2P off, no usable key, unbindable): the
/// start then degrades exactly as it would have.
pub(crate) async fn bind_p2p(
    host: &constellation_platform::HostServices,
    fsmeta: &constellation_store_s3::FsMeta,
    e2e_keys: Option<&constellation_store_s3::SharedE2eKeys>,
) -> Option<BoundP2p> {
    if !constellation_net::enabled() {
        tracing::info!("P2P disabled by CONSTELLATION_P2P; using the S3 path only");
        return None;
    }
    let (keys, key_name) = constellation_net::identity::default_key_store(host);
    let key_path = keys.describe(&key_name);
    let (key, generated) = match constellation_net::identity::load_or_create_in(&*keys, &key_name) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(error = %e, path = %key_path,
                "no usable node key; running without the P2P fast path");
            return None;
        }
    };
    if generated {
        tracing::info!(path = %key_path, "generated a host node key");
    }
    let topic = gossip_topic(fsmeta, e2e_keys);
    let p2p = match constellation_net::P2p::spawn(key, topic).await {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(error = %e, "could not bind the P2P endpoint; using the S3 path only");
            return None;
        }
    };
    // The first interface scan (bounded): what the start publishes.
    let _ = p2p.advertised_addr().await;
    Some(BoundP2p { p2p, topic })
}

/// Start the P2P fast path, or return a disabled handle.
///
/// Everything here is best-effort by design (plan 02 / DESIGN.md §8): a
/// missing node key, an unbindable endpoint, or an unreachable gossip
/// topic all degrade to the S3 polling path rather than failing the
/// mount. `CONSTELLATION_P2P=off` skips it entirely. `bound`: an endpoint
/// [`bind_p2p`] bound ahead (used if its topic is this filesystem's).
pub(crate) async fn start_p2p(
    host: &constellation_platform::HostServices,
    fsmeta: &constellation_store_s3::FsMeta,
    e2e_keys: Option<&constellation_store_s3::SharedE2eKeys>,
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    node_id: u64,
    version: &str,
    bound: Option<BoundP2p>,
) -> constellation_net::Peers {
    let bound = match bound {
        Some(b) if b.topic == gossip_topic(fsmeta, e2e_keys) => Some(b),
        Some(_) => {
            tracing::warn!("the pre-bound P2P endpoint is for another topic; binding anew");
            None
        }
        None => None,
    };
    let bound = match bound {
        Some(b) => Some(b),
        None => bind_p2p(host, fsmeta, e2e_keys).await,
    };
    let Some(BoundP2p { p2p, .. }) = bound else {
        return constellation_net::Peers::disabled();
    };
    let relay = p2p.relay_label().to_string();
    let addr = p2p.advertised_addr().await;
    let pubkey = p2p.pubkey_hex();
    let peers = constellation_net::Peers::new(p2p, node_id);
    // Publish how peers reach us, then learn about them.
    match serde_json::to_value(&addr) {
        Ok(addr_json) => {
            if let Err(e) = constellation_store_s3::publish_p2p(
                store.clone(),
                node_id,
                &pubkey,
                addr_json,
                version,
            )
            .await
            {
                tracing::warn!(error = %e, "could not publish our P2P address; peers cannot dial us");
            }
        }
        Err(e) => tracing::warn!(error = %e, "could not serialize our P2P address"),
    }
    let _ = refresh_peers(&peers, store, None).await;
    tracing::info!(
        node_id,
        peers = peers.snapshot().len(),
        %relay,
        "P2P fast path ready"
    );
    peers
}

/// Re-publish this node's P2P address when the registry's copy (in
/// `scan`) is not what [`constellation_net::Peers::advertised_addr_now`]
/// gives now: an admitted interface came, went or changed its address
/// since the last publish (or the home relay changed). Peers dial what
/// the registry says, so a stale record leaves them dialing addresses
/// that are gone. The published address carries no observed (NAT)
/// addresses ([`constellation_net::AddrPolicy::filter`]), so a relay
/// reconnect that changes those re-publishes nothing.
pub async fn republish_addr_if_changed(
    peers: &constellation_net::Peers,
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    node_id: u64,
    version: &str,
    scan: &constellation_store_s3::RegistryScan,
) {
    let (Some(addr), Some(pubkey)) = (peers.advertised_addr_now().await, peers.pubkey_hex()) else {
        return;
    };
    // No direct address at all (the network is down, or not up yet): the
    // record we have is the best guess at what comes back.
    if constellation_net::addrs::direct_addrs(&addr).is_empty() {
        return;
    }
    let Some(own) = scan.live().into_iter().find(|n| n.node_id == node_id) else {
        return;
    };
    let published = own
        .p2p_addr
        .and_then(|v| serde_json::from_value::<constellation_net::EndpointAddr>(v).ok());
    if published.as_ref() == Some(&addr) {
        return;
    }
    let Ok(addr_json) = serde_json::to_value(&addr) else {
        return;
    };
    tracing::info!(
        before = ?published.map(|a| a.addrs),
        now = ?addr.addrs,
        "local P2P addresses changed; re-publishing the registry record"
    );
    if let Err(e) =
        constellation_store_s3::publish_p2p(store, node_id, &pubkey, addr_json, version).await
    {
        tracing::warn!(error = %e, "could not re-publish our P2P address");
    }
}

/// Re-read the registry into the peer directory and allowlist.
pub async fn refresh_peers(
    peers: &constellation_net::Peers,
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    epochs: Option<&epoch::EpochManager>,
) -> Option<constellation_store_s3::RegistryScan> {
    if !peers.is_enabled() {
        return None;
    }
    // One LIST of the registry serves both reads (EC2 finding R2-2: they
    // used to list and read every record separately, every 5 s). The
    // peer directory is tolerant of unreadable records (a peer we cannot
    // dial only loses its fast path); the epoch roster is not, so it
    // takes the scan's fail-closed view (`crate::epoch::apply_roster`).
    let scan = constellation_store_s3::registry_scan(store.as_ref()).await;
    if let Some(epochs) = epochs {
        if let Ok(scan) = &scan {
            epochs.note_retired(scan);
        }
        crate::epoch::apply_roster(
            epochs,
            match &scan {
                Ok(scan) => scan.roster(),
                Err(e) => Err(constellation_store_s3::StoreError::Registry(format!(
                    "registry unreachable: {e}"
                ))),
            },
            scan.is_err(),
        );
        epochs.resolve_left().await;
    }
    let scan = scan.ok();
    match scan.as_ref().map(|scan| scan.live()).ok_or(()) {
        Ok(nodes) => {
            let records: Vec<constellation_net::PeerEnrollment> = nodes
                .into_iter()
                .filter_map(|n| {
                    Some(constellation_net::PeerEnrollment {
                        node_id: n.node_id,
                        pubkey_hex: n.pubkey?,
                        addr_json: n.p2p_addr?,
                        hostname: n.hostname,
                        version: n.version.unwrap_or_default(),
                        created_unix: n.created_unix,
                        p2p_updated_unix: n.p2p_updated_unix,
                        ro: n.ro,
                    })
                })
                .collect();
            // A scan that read every record sets the flag after the refresh,
            // one that did not clears it before, so a reader that sees the
            // flag around a snapshot sees a complete scan's directory
            // (`Peers::registry_complete`).
            let complete = scan.as_ref().is_some_and(|scan| scan.is_complete());
            if !complete {
                peers.set_registry_complete(false);
            }
            peers.refresh_registry_scan(records, complete);
            if complete {
                peers.set_registry_complete(true);
            }
        }
        Err(()) => {
            tracing::debug!("registry refresh failed; keeping the cached peer set")
        }
    }
    scan
}

#[cfg(test)]
mod tests {
    use super::deleg_seal_answer;
    use crate::sync::SyncRequest;

    /// A backup whose core goes away before it answered (it stops) says
    /// nothing: the root took "holds nothing" for the end of the generation.
    #[tokio::test]
    async fn a_seal_the_core_never_answers_has_no_answer() {
        let (nudge, mut core) = tokio::sync::mpsc::unbounded_channel();
        let stops = async {
            let asked = core.recv().await;
            assert!(matches!(asked, Some(SyncRequest::PeerDelegSeal { .. })));
        };
        let (answer, ()) = tokio::join!(deleg_seal_answer(&nudge, 1, 5, 7), stops);
        assert!(answer.is_none(), "{answer:?}");
        drop(core);
        assert!(deleg_seal_answer(&nudge, 1, 5, 7).await.is_none());
    }
}
