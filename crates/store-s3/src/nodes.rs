//! Node registry: each mounting node claims a small, cluster-unique
//! integer id with a CAS-create on `nodes/<id>` (DESIGN.md §2). The id
//! scopes ino allocation (`Meta::set_node_prefix`) and marks log
//! segment origin, so it must never be shared by two live state dirs.
//!
//! From M3.3 the record also carries the host's P2P identity: its
//! `pubkey` (the accept-time allowlist — enrolling requires bucket
//! write, so IAM stays the trust root) and `p2p_addr` (how peers dial
//! it). Both are refreshed by [`publish_p2p`] at mount and periodically.
//!
//! Every change of a record is written over exactly the version that was
//! read (`replace_record`). A node id is owned by one live state dir, but the
//! node is not the only writer of its record: an operator retires it from
//! another node, and its own retirement may be on its way while it
//! refreshes. A tombstone is never written over.
//!
//! # Leave / retirement (phase 4c)
//!
//! Permanent departure is a **tombstone**, not a DELETE:
//! `nodes/<id>.json` stays with `{retired: true, ...}` so
//! [`claim_node_id`] never reuses the numeric id (old log segments and
//! ino prefixes still carry it). [`write_eligible_roster`] and
//! [`list_nodes`] omit retired records. Unmount without [`leave_node`]
//! is a temporary departure — the live record stays and still blocks
//! continuation epochs until an operator retires it.

use crate::error::StoreError;
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub node_id: u64,
    pub hostname: String,
    pub created_unix: i64,
    /// Hex Ed25519 host key. Absent on pre-M3.3 records, which simply
    /// means that node has no P2P fast path (it still works over S3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pubkey: Option<String>,
    /// Serialized iroh `EndpointAddr` telling peers how to dial.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_addr: Option<serde_json::Value>,
    /// When the P2P fields were last refreshed, for staleness checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p2p_updated_unix: Option<i64>,
    /// Running binary version (`git describe` / package version). Absent
    /// on older records; refreshed with [`publish_p2p`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Read-only member: enrolled in the registry but not write-eligible
    /// (DESIGN.md §5.3). Continuation epochs ignore RO nodes when
    /// checking that the live P2P component covers the roster.
    ///
    /// Defaulted so a record written by a binary that predates this
    /// field still decodes as write-eligible — the conservative reading.
    /// The roster's safety does not rest on this default: see
    /// [`write_eligible_roster`], which refuses to answer at all if any
    /// record fails to parse.
    pub ro: bool,
    /// Permanent departure tombstone (phase 4c). The object stays so the
    /// numeric id is never recycled; epochs and P2P ignore it.
    pub retired: bool,
    /// When the record was retired; absent on live members.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_unix: Option<i64>,
    /// Plan 30 §M4: a random nonce written by the claiming CAS-create and
    /// kept for the record's lifetime. It makes the claim's body unique to
    /// the claiming process, so a claim that "lost" with a 412 can be read
    /// back and recognized as its own write (a create that landed behind a
    /// retried 5xx or a lost reply) instead of claiming a second id. The
    /// hostname and a seconds timestamp alone could repeat across hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<String>,
    /// Written by [`settle_retirement`], [`note_unsent`] and [`take_back_unsent`]:
    /// a nonce that makes this version of the record one no earlier write was
    /// made over. Later writes keep it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled: Option<String>,
    /// The node stopped with changes that only its disk had ([`note_unsent`]).
    /// Absent, it says nothing: a node that crashed, or could not reach S3 as it
    /// stopped, wrote none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsent: Option<Unsent>,
}

/// See [`NodeInfo::unsent`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unsent {
    /// The node's incarnation that stopped.
    pub incarnation: u32,
    pub stopped_unix: i64,
    /// Those that it sends once it runs again.
    pub changes: u64,
    /// Those kept aside: it did not find them in the log, and nobody sends them.
    pub kept: u64,
}

impl NodeInfo {
    pub fn is_live(&self) -> bool {
        !self.retired
    }

    pub fn is_write_eligible(&self) -> bool {
        !self.retired && !self.ro
    }

    /// Whether `claim` made this record; true if either is not known.
    pub fn is_of(&self, claim: Option<&str>) -> bool {
        match (self.claim.as_deref(), claim) {
            (Some(made), Some(ours)) => made == ours,
            _ => true,
        }
    }
}

fn node_key(id: u64) -> object_store::path::Path {
    object_store::path::Path::from(format!("nodes/{id:08x}.json"))
}

fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Claim the next free node id (>= 1). Uses `max(taken)+1` over every
/// registry stem — including retired tombstones — so a middle-id leave
/// never recycles a hole onto a different host.
pub async fn claim_node_id(store: Arc<dyn ObjectStore>) -> Result<u64, StoreError> {
    claim_node_id_as(store, false).await
}

/// [`claim_node_id`] for a node that is a read-only member (`read_only`) or
/// not. The id is registered in that mode from its first write on, and
/// nothing changes it.
pub async fn claim_node_id_as(
    store: Arc<dyn ObjectStore>,
    read_only: bool,
) -> Result<u64, StoreError> {
    let prefix = object_store::path::Path::from("nodes");
    let taken: Vec<u64> = store
        .list(Some(&prefix))
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .filter_map(|m| {
            let name = m.location.filename()?.strip_suffix(".json")?.to_string();
            u64::from_str_radix(&name, 16).ok()
        })
        .collect();
    let mut candidate = taken.iter().copied().max().unwrap_or(0) + 1;
    let claim = uuid::Uuid::new_v4().to_string();
    loop {
        let info = NodeInfo {
            node_id: candidate,
            hostname: hostname(),
            created_unix: now_unix(),
            pubkey: None,
            p2p_addr: None,
            p2p_updated_unix: None,
            version: None,
            ro: read_only,
            retired: false,
            retired_unix: None,
            claim: Some(claim.clone()),
            settled: None,
            unsent: None,
        };
        let body = serde_json::to_vec(&info)?;
        // Plan 30 §M4 item 1 (`replicix_objcas::cas`): a 409 retries this candidate;
        // a 412 moves on to the next one unless the record there is our
        // own claim (same nonce) that landed behind a retried 5xx or a
        // lost reply — claiming the next id as well would register this
        // node twice, and the ghost record would count as a write-eligible
        // member that never answers (continuation epochs need them all).
        match replicix_objcas::cas::put_conditional(
            store.as_ref(),
            &node_key(candidate),
            body.into(),
            PutMode::Create,
            replicix_objcas::cas::Verify::Body,
        )
        .await?
        {
            replicix_objcas::cas::CasPut::Won(_) => return Ok(candidate),
            replicix_objcas::cas::CasPut::Lost | replicix_objcas::cas::CasPut::Missing => {
                candidate += 1
            }
        }
    }
}

/// Cluster-unique node ids currently claimed in the registry (live and
/// retired). Used as a cheap "is anyone else here?" signal for the split
/// heuristic (a single-node filesystem must never split).
pub async fn list_node_ids(store: Arc<dyn ObjectStore>) -> Result<Vec<u64>, StoreError> {
    let prefix = object_store::path::Path::from("nodes");
    let mut ids: Vec<u64> = store
        .list(Some(&prefix))
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .filter_map(|m| {
            let name = m.location.filename()?.strip_suffix(".json")?.to_string();
            u64::from_str_radix(&name, 16).ok()
        })
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

/// Fetch one registry record. `Ok(None)` if the object is absent.
pub async fn get_node(
    store: Arc<dyn ObjectStore>,
    node_id: u64,
) -> Result<Option<NodeInfo>, StoreError> {
    Ok(read_record(store.as_ref(), &node_key(node_id))
        .await?
        .map(|(info, _)| info))
}

/// One registry record, re-reading a torn body (`crate::control`).
async fn read_record(
    store: &dyn ObjectStore,
    key: &object_store::path::Path,
) -> Result<Option<(NodeInfo, object_store::ObjectMeta)>, StoreError> {
    replicix_objcas::control::get_json::<NodeInfo>(store, key)
        .await
        .map_err(StoreError::from)
}

/// What is known of a node's retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retirement {
    /// The node's record says `retired`.
    Landed,
    /// The node has no record, and the registry shows those of other nodes
    /// ([`RegistryScan::shows_only_others`]).
    NoRecord,
    /// The node is a member, and no retirement sent before can land any more.
    Never,
}

/// `node_id`'s record was answered with a 404. A 404 comes from a missing
/// bucket, a wrong endpoint or a proxy too, so it alone proves nothing: only a
/// registry that shows other nodes and not this one does.
async fn confirm_no_record(
    store: &dyn ObjectStore,
    node_id: u64,
) -> Result<Retirement, StoreError> {
    if registry_scan(store).await?.shows_only_others(node_id) {
        return Ok(Retirement::NoRecord);
    }
    Err(StoreError::Registry(format!(
        "the store answers that node {node_id} has no record, but its listing of the registry \
         does not confirm it: the bucket or the endpoint may be the wrong one, or unavailable"
    )))
}

/// Refuse a record that another claim than `claim` made: node ids are small
/// numbers, and another file system's bucket has the same ones. (`None`: the
/// caller does not know the claim.)
fn check_claim(record: &NodeInfo, claim: Option<&str>) -> Result<(), StoreError> {
    if record.is_of(claim) {
        return Ok(());
    }
    Err(StoreError::Registry(format!(
        "the record of node {} is not the one this node made: the bucket or the endpoint may \
         be the wrong one",
        record.node_id
    )))
}

/// Permanently retire `node_id` from the write-eligible roster.
///
/// Writes a tombstone (`retired: true`) rather than deleting the object
/// so the numeric id stays reserved. Idempotent: an already-retired record
/// is [`Retirement::Landed`], and one that the registry proves to be gone
/// (never claimed, or deleted by hand) is [`Retirement::NoRecord`]. A 404
/// that nothing confirms is an error: ask again.
///
/// Written over exactly the version read, so that an attempt whose answer was
/// lost can be settled ([`settle_retirement`]).
pub async fn leave_node(
    store: Arc<dyn ObjectStore>,
    node_id: u64,
) -> Result<Retirement, StoreError> {
    leave_node_noting(store, node_id, None, &|| Ok(())).await
}

/// [`leave_node`] for the node itself, which must know after a crash that its
/// retirement may have landed: `will_write` runs before each write is sent.
/// A record of another claim than `claim` is an error.
pub async fn leave_node_noting(
    store: Arc<dyn ObjectStore>,
    node_id: u64,
    claim: Option<&str>,
    will_write: &(dyn Fn() -> Result<(), StoreError> + Sync),
) -> Result<Retirement, StoreError> {
    let key = node_key(node_id);
    loop {
        let Some((existing, meta)) = read_record(store.as_ref(), &key).await? else {
            return confirm_no_record(store.as_ref(), node_id).await;
        };
        check_claim(&existing, claim)?;
        if existing.retired {
            return Ok(Retirement::Landed);
        }
        will_write()?;
        if replace_record(store.as_ref(), &key, &meta, &tombstone(existing)).await? {
            return Ok(Retirement::Landed);
        }
    }
}

/// Whether a retirement of `node_id` whose answer was lost took effect.
/// [`Retirement::Never`]: the record was rewritten with a body of its own, and
/// every retirement is written over the version it read. An error settles
/// nothing (nor does a 404 that nothing confirms, nor a record of another
/// claim than `claim`): ask again.
pub async fn settle_retirement(
    store: Arc<dyn ObjectStore>,
    node_id: u64,
    claim: Option<&str>,
) -> Result<Retirement, StoreError> {
    let key = node_key(node_id);
    loop {
        let Some((mut record, meta)) = read_record(store.as_ref(), &key).await? else {
            return confirm_no_record(store.as_ref(), node_id).await;
        };
        check_claim(&record, claim)?;
        if record.retired {
            return Ok(Retirement::Landed);
        }
        record.settled = Some(uuid::Uuid::new_v4().to_string());
        if replace_record(store.as_ref(), &key, &meta, &record).await? {
            return Ok(Retirement::Never);
        }
    }
}

/// Set [`NodeInfo::unsent`], of a retired node too. A record of another claim
/// than `claim` is an error.
pub async fn note_unsent(
    store: Arc<dyn ObjectStore>,
    node_id: u64,
    claim: Option<&str>,
    unsent: Unsent,
) -> Result<(), StoreError> {
    let noted = replace_note(store, node_id, claim, Some(unsent), |_| true).await?;
    if noted {
        return Ok(());
    }
    Err(StoreError::Registry(format!(
        "node {node_id} has no registry record"
    )))
}

/// Take back [`NodeInfo::unsent`] if an incarnation before `incarnation` wrote it:
/// a later one is of a stop that is under way.
pub async fn take_back_unsent(
    store: Arc<dyn ObjectStore>,
    node_id: u64,
    claim: Option<&str>,
    incarnation: u32,
) -> Result<(), StoreError> {
    let earlier = |note: &Unsent| note.incarnation < incarnation;
    replace_note(store, node_id, claim, None, earlier).await?;
    Ok(())
}

/// Write `next` in the place of a note that `replaces` accepts, or of none.
/// `false`: there is no record.
async fn replace_note(
    store: Arc<dyn ObjectStore>,
    node_id: u64,
    claim: Option<&str>,
    next: Option<Unsent>,
    replaces: impl Fn(&Unsent) -> bool,
) -> Result<bool, StoreError> {
    let key = node_key(node_id);
    loop {
        let Some((mut record, meta)) = read_record(store.as_ref(), &key).await? else {
            return Ok(false);
        };
        check_claim(&record, claim)?;
        if record.unsent == next || !record.unsent.as_ref().is_none_or(&replaces) {
            return Ok(true);
        }
        record.unsent = next.clone();
        // Without it the record could have an earlier version's body and ETag
        // again, and a write sent over that version could still land.
        record.settled = Some(uuid::Uuid::new_v4().to_string());
        if replace_record(store.as_ref(), &key, &meta, &record).await? {
            return Ok(true);
        }
    }
}

/// Write `next` over the version `over` of a record. `false`: the record had
/// moved, and this write can't land any more. A store without conditional
/// updates is the local directory (a mount on S3 requires them,
/// `mount::probe_conditional_update`), where the write is made in place.
async fn replace_record(
    store: &dyn ObjectStore,
    key: &object_store::path::Path,
    over: &object_store::ObjectMeta,
    next: &NodeInfo,
) -> Result<bool, StoreError> {
    use replicix_objcas::cas::{put_conditional, CasPut, Verify};
    let body: bytes::Bytes = serde_json::to_vec(next)?.into();
    let mode = PutMode::Update(UpdateVersion {
        e_tag: over.e_tag.clone(),
        version: over.version.clone(),
    });
    match put_conditional(store, key, body.clone(), mode, Verify::Body).await {
        Ok(CasPut::Won(_)) => Ok(true),
        Ok(CasPut::Lost | CasPut::Missing) => Ok(false),
        Err(object_store::Error::NotImplemented { .. }) => {
            store.put(key, body.into()).await?;
            Ok(true)
        }
        Err(e) => Err(e.into()),
    }
}

fn tombstone(existing: NodeInfo) -> NodeInfo {
    NodeInfo {
        retired: true,
        retired_unix: Some(now_unix()),
        // Drop dialability so peers stop trying.
        pubkey: None,
        p2p_addr: None,
        p2p_updated_unix: None,
        ..existing
    }
}

/// What one registry scan found for one listed object.
#[derive(Debug, Clone)]
pub enum RecordRead {
    Info(Box<NodeInfo>),
    /// Listed, then gone before it could be read.
    Missing,
    /// Listed but not parseable (a corrupt or future-format record).
    Unparseable(String),
    /// Listed and parsed, but its body names another node than its key: not
    /// that node's record, so no roster or directory entry. A scan that has
    /// one is not complete (the id its key names has no record read).
    Mismatch,
}

/// What one registry scan says about the roster ([`RegistryScan::roster_read`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RosterRead {
    /// The live nodes the scan read that may write.
    pub write_eligible: Vec<u64>,
    /// The live read-only members the scan read.
    pub read_only: Vec<u64>,
    /// The live nodes whose P2P key a newer live node has ([`RegistryScan::replaced`]).
    pub replaced: Vec<u64>,
    /// Every object under `nodes/` was read and parsed: the two lists are
    /// the whole membership. Otherwise they are what was read, and a node
    /// missing from them may be a member.
    pub complete: bool,
}

/// One LIST of `nodes/` and every node record under it — the membership
/// and peer-directory polls' shared read ([`registry_scan`]).
#[derive(Debug, Clone, Default)]
pub struct RegistryScan {
    /// `(key, read)` for every object whose key is a node id.
    pub records: Vec<(String, RecordRead)>,
}

impl RegistryScan {
    /// The write-eligible roster: every live non-RO node in the registry.
    ///
    /// Unlike [`RegistryScan::live`] this **fails closed**. A
    /// continuation epoch is legal only when the live P2P component
    /// covers every write-eligible node (DESIGN.md §5.3), so a roster
    /// that silently omits a node is not a degraded answer — it is a
    /// wrong one that authorizes writing while an unaccounted-for node
    /// may also be writing. Any object under `nodes/` that cannot be read
    /// or parsed therefore aborts the whole roster: epoch activation
    /// stops (writes freeze, the safe direction) instead of proceeding
    /// against an incomplete membership view.
    ///
    /// Retired tombstones are parseable and deliberately omitted — they
    /// are not writers.
    pub fn roster(&self) -> Result<Vec<u64>, StoreError> {
        let mut out = Vec::new();
        for (key, read) in &self.records {
            match read {
                RecordRead::Info(info) => {
                    if info.is_write_eligible() {
                        out.push(info.node_id);
                    }
                }
                RecordRead::Missing => {
                    return Err(StoreError::Registry(format!(
                        "node record {key} vanished while listing; refusing to derive a \
                         write-eligible roster from an incomplete registry"
                    )))
                }
                RecordRead::Unparseable(e) => {
                    return Err(StoreError::Registry(format!(
                        "unparseable node record {key}: {e}; refusing to derive a \
                         write-eligible roster from an incomplete registry"
                    )))
                }
                RecordRead::Mismatch => {
                    return Err(StoreError::Registry(format!(
                        "node record {key} names another node than its key; refusing to \
                         derive a write-eligible roster from an incomplete registry"
                    )))
                }
            }
        }
        out.sort_unstable();
        Ok(out)
    }

    /// What this scan says about the roster, for the authority core's
    /// roster object (ADR-50). Unlike [`RegistryScan::roster`] it never
    /// fails: a scan that could not read every record says so
    /// (`complete: false`) and still lists the nodes it did read, so the
    /// reader can learn of a peer from it and cannot conclude from it that
    /// a node is gone.
    pub fn roster_read(&self) -> RosterRead {
        let mut write_eligible = Vec::new();
        let mut read_only = Vec::new();
        for (_, read) in &self.records {
            if let RecordRead::Info(info) = read {
                if info.is_write_eligible() {
                    write_eligible.push(info.node_id);
                } else if info.is_live() {
                    read_only.push(info.node_id);
                }
            }
        }
        write_eligible.sort_unstable();
        read_only.sort_unstable();
        RosterRead {
            write_eligible,
            read_only,
            replaced: self.replaced(),
            complete: self.is_complete(),
        }
    }

    /// The live nodes whose P2P key a newer live node has: that one was started in their
    /// place, with a new state directory. Nobody reaches them any more (ADR-163).
    fn replaced(&self) -> Vec<u64> {
        let live = self.live();
        let newer = |old: &NodeInfo| {
            live.iter()
                .any(|n| n.node_id > old.node_id && n.pubkey == old.pubkey)
        };
        live.iter()
            .filter(|n| n.pubkey.is_some() && newer(n))
            .map(|n| n.node_id)
            .collect()
    }

    /// Whether every object under `nodes/` was read and parsed (retired
    /// tombstones included): the scan then names every node, so a caller
    /// that needs the whole membership (read-only members too) can rely on
    /// [`RegistryScan::live`].
    pub fn is_complete(&self) -> bool {
        self.records
            .iter()
            .all(|(_, read)| matches!(read, RecordRead::Info(_)))
    }

    /// Whether the scan read `id`'s record as live (listed, parsed, not
    /// retired) and made by `claim` ([`NodeInfo::is_of`]). `false` says nothing for sure — absent from a LIST, or
    /// unreadable — so a caller that acts on a missing or retired record
    /// reads it directly first.
    pub fn is_live(&self, id: u64, claim: Option<&str>) -> bool {
        let key = node_key(id).to_string();
        self.records.iter().any(|(k, read)| {
            *k == key
                && matches!(read, RecordRead::Info(info) if info.is_live() && info.is_of(claim))
        })
    }

    /// Whether the registry shows other nodes and has no object for `id`: with
    /// a 404 on `id`'s record itself, the proof that the record is gone. (An
    /// empty listing is also what a wrong or emptied bucket gives.)
    pub fn shows_only_others(&self, id: u64) -> bool {
        let key = node_key(id).to_string();
        self.records.iter().all(|(k, _)| *k != key)
            && self
                .records
                .iter()
                .any(|(_, read)| matches!(read, RecordRead::Info(_)))
    }

    /// Every **live** node record. Unparseable and retired records are
    /// skipped rather than failing the whole listing: one bad object must
    /// not stop the P2P layer from finding its peers, and a tombstone is
    /// not dialable. Do **not** use this to derive the continuation-epoch
    /// roster — see [`RegistryScan::roster`], which fails closed instead.
    pub fn live(&self) -> Vec<NodeInfo> {
        let mut out: Vec<NodeInfo> = self
            .records
            .iter()
            .filter_map(|(_, read)| match read {
                RecordRead::Info(info) if info.is_live() => Some(info.as_ref().clone()),
                _ => None,
            })
            .collect();
        out.sort_by_key(|n| n.node_id);
        out
    }

    fn unsent(&self) -> impl Iterator<Item = (&NodeInfo, &Unsent)> {
        self.records.iter().filter_map(|(_, read)| match read {
            RecordRead::Info(info) => Some((info.as_ref(), info.unsent.as_ref()?)),
            _ => None,
        })
    }

    /// Whether the record of `id` has [`NodeInfo::unsent`].
    pub fn has_unsent(&self, id: u64) -> bool {
        self.unsent().any(|(info, _)| info.node_id == id)
    }

    /// The nodes other than `id` with [`NodeInfo::unsent`], retired ones too, one
    /// line each for an operator to read.
    pub fn unsent_of_others(&self, id: u64) -> Vec<String> {
        let others = self.unsent().filter(|(info, _)| info.node_id != id);
        others
            .map(|(info, unsent)| {
                let next = if info.retired {
                    "It has left the cluster since; keep its state directory"
                } else {
                    "They are sent once it runs again; keep its state directory until then"
                };
                let (changes, kept) = (unsent.changes, unsent.kept);
                let mut said = Vec::new();
                if changes > 0 {
                    said.push(format!(
                        "{changes} change(s) that only its disk had. {next}"
                    ));
                }
                if kept > 0 {
                    said.push(format!(
                        "{kept} kept change(s) that it did not find in the log. Nobody sends \
                         those; keep its state directory"
                    ));
                }
                format!(
                    "node {} ({}) stopped at {} with {}",
                    info.node_id,
                    info.hostname,
                    crate::mount::utc(unsent.stopped_unix),
                    said.join(". It also has ")
                )
            })
            .collect()
    }
}

/// EC2 finding R2-2: node records already read, by key and the listing's
/// ETag, size and modification time. An idle cluster's registry is
/// unchanged from one poll to the next, yet every node used to GET every
/// record twice every 5 s (the roster and the peer directory): ~100 of
/// an idle node's ~140 requests a minute on four nodes, growing with the
/// cluster. A record whose listing still carries the ETag it was read
/// under is the same object; only a changed (or ETag-less) one is read.
///
/// Keyed by the store too (its address: every poll of one filesystem
/// goes through the same store), so two filesystems in one daemon never
/// share an entry however their ETags look.
type RecordKey = (usize, String, String, u64, i64);

fn record_cache() -> &'static std::sync::Mutex<std::collections::HashMap<RecordKey, NodeInfo>> {
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<RecordKey, NodeInfo>>,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

fn record_key(store: &dyn ObjectStore, m: &object_store::ObjectMeta) -> Option<RecordKey> {
    Some((
        store as *const dyn ObjectStore as *const () as usize,
        m.location.to_string(),
        m.e_tag.clone()?,
        m.size,
        m.last_modified.timestamp_millis(),
    ))
}

/// One LIST of `nodes/`, reading only the records that changed since
/// they were last read (see [`record_cache`]). A transient failure to
/// read a record fails the scan (the callers keep what they had).
pub async fn registry_scan(store: &dyn ObjectStore) -> Result<RegistryScan, StoreError> {
    let prefix = object_store::path::Path::from("nodes");
    let metas = store.list(Some(&prefix)).try_collect::<Vec<_>>().await?;
    let mut records = Vec::new();
    for m in metas {
        // Only objects whose key is a node id are registry records.
        let Some(key_id) = m
            .location
            .filename()
            .and_then(|f| f.strip_suffix(".json"))
            .and_then(|stem| u64::from_str_radix(stem, 16).ok())
        else {
            continue;
        };
        let key = m.location.to_string();
        if let Some(info) =
            record_key(store, &m).and_then(|k| record_cache().lock().unwrap().get(&k).cloned())
        {
            records.push((key, RecordRead::Info(Box::new(info))));
            continue;
        }
        // A torn read is re-read (`crate::control`).
        let read = match read_record(store, &m.location).await {
            // `claim_node_id` makes the *key* unique; the body's `node_id`
            // is what every reader keys on. A record whose body names a
            // different node than its key is not that node's record —
            // whichever node wrote it — and must not be able to stand in
            // for one (the peer directory would route "node N" to it).
            Ok(Some((info, _))) if info.node_id != key_id => {
                tracing::warn!(
                    key,
                    claimed = info.node_id,
                    "ignoring a registry record whose node id does not match its key"
                );
                records.push((key, RecordRead::Mismatch));
                continue;
            }
            Ok(Some((info, meta))) => {
                if let Some(k) = record_key(store, &meta) {
                    let mut cache = record_cache().lock().unwrap();
                    if cache.len() >= 4096 {
                        cache.clear();
                    }
                    cache.insert(k, info.clone());
                }
                RecordRead::Info(Box::new(info))
            }
            Ok(None) => RecordRead::Missing,
            Err(StoreError::Json(e)) => RecordRead::Unparseable(e.to_string()),
            Err(e) => return Err(e),
        };
        records.push((key, read));
    }
    Ok(RegistryScan { records })
}

/// The write-eligible roster ([`RegistryScan::roster`]: fails closed).
pub async fn write_eligible_roster(store: Arc<dyn ObjectStore>) -> Result<Vec<u64>, StoreError> {
    registry_scan(store.as_ref()).await?.roster()
}

/// Every **live** node record in the registry ([`RegistryScan::live`]).
pub async fn list_nodes(store: Arc<dyn ObjectStore>) -> Result<Vec<NodeInfo>, StoreError> {
    Ok(registry_scan(store.as_ref()).await?.live())
}

/// Refresh this node's P2P identity in its own registry record.
///
/// Written over exactly the version read ([`replace_record`]), as every
/// change of a record is: an operator's or this node's own retirement may land
/// in between, and is never written over. Only the P2P fields and
/// [`NodeInfo::version`] change.
///
/// Refuses if the record is retired or missing: a departed / admin-
/// removed node must not silently reappear as live.
pub async fn publish_p2p(
    store: Arc<dyn ObjectStore>,
    node_id: u64,
    pubkey_hex: &str,
    addr: serde_json::Value,
    version: &str,
) -> Result<(), StoreError> {
    let key = node_key(node_id);
    loop {
        let Some((existing, meta)) = read_record(store.as_ref(), &key).await? else {
            return Err(StoreError::Registry(format!(
                "node {node_id} has no registry record; remount with a fresh \
                 state dir (or --rejoin) rather than reclaiming a deleted id"
            )));
        };
        if existing.retired {
            return Err(StoreError::Registry(format!(
                "node {node_id} is retired; cannot publish P2P identity for a left member"
            )));
        }
        let info = NodeInfo {
            pubkey: Some(pubkey_hex.to_string()),
            p2p_addr: Some(addr.clone()),
            p2p_updated_unix: Some(now_unix()),
            version: Some(version.to_string()),
            ..existing
        };
        if replace_record(store.as_ref(), &key, &meta, &info).await? {
            return Ok(());
        }
    }
}

/// This host's name for the node record (`uname -n`, from the host's
/// `Process::hostname`), or `unknown`.
fn hostname() -> String {
    constellation_platform::native()
        .process
        .hostname()
        .unwrap_or_else(|_| "unknown".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::PutPayload;

    /// Plan 30 §M4 item 1: the registry claim under each error code. A
    /// 409 retries the same id; a claim that landed behind a 412 is ours
    /// (one id, not two); another node's record moves on to the next id;
    /// a 500 is the store's error.
    #[tokio::test]
    async fn registry_claim_error_codes() {
        use crate::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        faulty.script(OpKind::Put, "nodes/", Calls::Nth(1), Fault::Status(409));
        assert_eq!(claim_node_id(store.clone()).await.unwrap(), 1);
        faulty.clear();
        faulty.script(
            OpKind::Put,
            "nodes/",
            Calls::Nth(1),
            Fault::AppliedThen(412),
        );
        assert_eq!(claim_node_id(store.clone()).await.unwrap(), 2);
        assert_eq!(list_node_ids(store.clone()).await.unwrap(), vec![1, 2]);
        faulty.clear();
        faulty.script(OpKind::Put, "nodes/", Calls::Nth(1), Fault::Status(500));
        assert!(matches!(
            claim_node_id(store.clone()).await,
            Err(StoreError::ObjectStore(_))
        ));
        assert_eq!(list_node_ids(store).await.unwrap(), vec![1, 2]);
    }

    /// A torn registry GET (see `crate::control`) is re-read: it must not
    /// drop a live peer from `list_nodes`, fail the fail-closed roster,
    /// or make `publish_p2p` refuse.
    /// A registry object whose body claims another node's id is not that
    /// node's record (the peer directory ignores it: only the record at
    /// `nodes/<id>.json` speaks for node `id`), but the scan is incomplete
    /// for it (`roster_refuses_a_record_naming_another_node`).
    #[tokio::test]
    async fn a_record_claiming_another_nodes_id_is_ignored() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let own = object_store::path::Path::from(format!("nodes/{id:08x}.json"));
        let body = store.get(&own).await.unwrap().bytes().await.unwrap();
        // The same body, at a key for a node that never claimed anything.
        let forged = object_store::path::Path::from(format!("nodes/{:08x}.json", id + 0xfe));
        store
            .put(&forged, object_store::PutPayload::from(body))
            .await
            .unwrap();
        assert!(write_eligible_roster(store.clone()).await.is_err());
        assert_eq!(list_nodes(store.clone()).await.unwrap().len(), 1);
        // The scan skipped a listed record: it is not complete, so a
        // directory built from it vouches for no audience.
        assert!(!registry_scan(store.as_ref()).await.unwrap().is_complete());
    }

    #[tokio::test]
    async fn torn_registry_reads_are_re_read() {
        use crate::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let id = claim_node_id(store.clone()).await.unwrap();
        let addr = serde_json::json!({"id": "abc", "addrs": []});
        faulty.script(OpKind::Get, "nodes/", Calls::Nth(1), Fault::Truncated(30));
        publish_p2p(store.clone(), id, "aa".repeat(32).as_str(), addr, "t")
            .await
            .expect("a torn read of our own record must not fail the publish");
        faulty.clear();
        faulty.script(OpKind::Get, "nodes/", Calls::Nth(1), Fault::Truncated(30));
        let listed = list_nodes(store.clone()).await.unwrap();
        assert_eq!(listed.len(), 1, "a torn read hid a live peer");
        assert!(listed[0].pubkey.is_some());
        faulty.clear();
        faulty.script(OpKind::Get, "nodes/", Calls::Nth(1), Fault::Truncated(30));
        assert_eq!(
            write_eligible_roster(store.clone()).await.unwrap(),
            vec![id]
        );
        faulty.clear();
        faulty.script(OpKind::Get, "nodes/", Calls::Nth(1), Fault::Truncated(30));
        assert_eq!(
            get_node(store.clone(), id).await.unwrap().unwrap().node_id,
            id
        );
        // Still fails closed on a record that never parses (a changed
        // object: an unchanged one is not read again, see the next test).
        faulty.clear();
        store
            .put(&node_key(id), PutPayload::from_static(b"{not json"))
            .await
            .unwrap();
        assert!(matches!(
            write_eligible_roster(store).await,
            Err(StoreError::Registry(_))
        ));
    }

    /// EC2 finding R2-2: an unchanged registry is listed, not re-read; a
    /// changed record is read again.
    #[tokio::test]
    async fn an_unchanged_registry_is_listed_not_re_read() {
        use crate::faulty::{FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        let gets = || faulty.calls(OpKind::Get, "nodes/");
        let scan = registry_scan(store.as_ref()).await.unwrap();
        assert_eq!(scan.roster().unwrap(), vec![a, b]);
        let first = gets();
        assert_eq!(first, 2, "the first scan reads every record");
        for _ in 0..3 {
            let scan = registry_scan(store.as_ref()).await.unwrap();
            assert_eq!(scan.roster().unwrap(), vec![a, b]);
            assert_eq!(scan.live().len(), 2);
        }
        assert_eq!(gets(), first, "unchanged records are not read again");
        leave_node(store.clone(), b).await.unwrap();
        let before = gets();
        let scan = registry_scan(store.as_ref()).await.unwrap();
        assert_eq!(scan.roster().unwrap(), vec![a], "the retirement is seen");
        assert_eq!(gets(), before + 1, "only the changed record is read");
        assert!(scan.is_live(a, None));
        assert!(!scan.is_live(a, Some("another")), "not that claim's");
        assert!(!scan.is_live(b, None), "retired");
        assert!(!scan.is_live(b + 1, None), "never claimed");
    }

    #[tokio::test]
    async fn ids_are_unique_and_monotonic() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        let c = claim_node_id(store).await.unwrap();
        assert_eq!((a, b, c), (1, 2, 3));
    }

    /// Publishing P2P identity must keep the immutable fields the
    /// CAS-create established, and must be re-runnable (it refreshes on
    /// a timer).
    #[tokio::test]
    async fn publish_p2p_updates_only_the_p2p_fields() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let before = list_nodes(store.clone()).await.unwrap();
        assert_eq!(before.len(), 1);
        assert!(before[0].pubkey.is_none(), "no P2P identity yet");

        let addr = serde_json::json!({"id": "abc", "addrs": []});
        publish_p2p(
            store.clone(),
            id,
            "aa".repeat(32).as_str(),
            addr.clone(),
            "1.0.0-test",
        )
        .await
        .unwrap();
        let after = list_nodes(store.clone()).await.unwrap();
        assert_eq!(after.len(), 1, "must not create a second record");
        assert_eq!(after[0].node_id, id);
        assert_eq!(after[0].hostname, before[0].hostname);
        assert_eq!(after[0].created_unix, before[0].created_unix);
        assert_eq!(after[0].pubkey.as_deref(), Some("aa".repeat(32).as_str()));
        assert_eq!(after[0].p2p_addr, Some(addr));
        assert_eq!(after[0].version.as_deref(), Some("1.0.0-test"));
        assert!(after[0].p2p_updated_unix.is_some());

        // Refresh again: still exactly one record.
        publish_p2p(
            store.clone(),
            id,
            "bb".repeat(32).as_str(),
            serde_json::json!({"id": "def", "addrs": []}),
            "1.0.1-test",
        )
        .await
        .unwrap();
        let again = list_nodes(store.clone()).await.unwrap();
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].pubkey.as_deref(), Some("bb".repeat(32).as_str()));
        assert_eq!(again[0].version.as_deref(), Some("1.0.1-test"));
        // And the id stays claimed, so a new node gets the next one.
        assert_eq!(claim_node_id(store).await.unwrap(), id + 1);
    }

    /// A record without the newer P2P fields must still parse: absent
    /// fields simply mean that node has no fast path. The fixture is
    /// deliberately the original on-disk shape — `ro` is defaulted, not
    /// required, so this stays a real test of a narrower record.
    /// The roster must fail CLOSED. A corrupt record that silently
    /// shrinks it would let `component_covers_roster` authorize a
    /// continuation epoch while an unaccounted-for node may be writing.
    #[tokio::test]
    async fn roster_refuses_an_unreadable_registry() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let good = claim_node_id(store.clone()).await.unwrap();
        assert_eq!(write_eligible_roster(store.clone()).await.unwrap(), [good]);

        store
            .put(&node_key(99), PutPayload::from(b"{ truncated".to_vec()))
            .await
            .unwrap();
        // The tolerant listing still degrades gracefully...
        assert_eq!(list_nodes(store.clone()).await.unwrap().len(), 1);
        // ...but the roster refuses to answer at all.
        let err = write_eligible_roster(store)
            .await
            .expect_err("a corrupt record must abort the roster, not shrink it");
        assert!(
            matches!(err, StoreError::Registry(_)),
            "unexpected error: {err}"
        );
    }

    /// A record whose body names another node than its key is not skipped
    /// silently: the node it names may be real, so the roster would leave
    /// it out. The scan is incomplete (fails closed).
    #[tokio::test]
    async fn roster_refuses_a_record_naming_another_node() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let good = claim_node_id(store.clone()).await.unwrap();
        let bytes = store
            .get(&node_key(good))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let mut body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        body["node_id"] = serde_json::json!(good + 1);
        store
            .put(
                &node_key(good + 7),
                PutPayload::from(serde_json::to_vec(&body).unwrap()),
            )
            .await
            .unwrap();
        let err = write_eligible_roster(store.clone())
            .await
            .expect_err("a mismatched record must make the scan incomplete");
        assert!(
            matches!(err, StoreError::Registry(_)),
            "unexpected error: {err}"
        );
        // The tolerant listing still leaves it out.
        assert_eq!(list_nodes(store).await.unwrap().len(), 1);
    }

    /// An incomplete scan still lists what it read, flagged incomplete: the
    /// core's roster learns of those nodes and does not conclude that the
    /// ones it did not read are gone (ADR-50).
    #[tokio::test]
    async fn an_incomplete_scan_still_lists_the_nodes_it_read() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = claim_node_id(store.clone()).await.unwrap();
        let reader = claim_node_id_as(store.clone(), true).await.unwrap();
        let complete = registry_scan(store.as_ref()).await.unwrap().roster_read();
        assert_eq!(
            complete,
            RosterRead {
                write_eligible: vec![writer],
                read_only: vec![reader],
                replaced: Vec::new(),
                complete: true,
            }
        );
        store
            .put(&node_key(99), PutPayload::from(b"{ truncated".to_vec()))
            .await
            .unwrap();
        let incomplete = registry_scan(store.as_ref()).await.unwrap().roster_read();
        assert_eq!(
            incomplete,
            RosterRead {
                write_eligible: vec![writer],
                read_only: vec![reader],
                replaced: Vec::new(),
                complete: false,
            }
        );
    }

    /// A node counts as replaced once a newer live one has its key, and only then: not for
    /// a key of its own, for none at all, or once the newer one was retired.
    #[tokio::test]
    async fn a_node_whose_key_a_newer_one_has_is_replaced() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for key in [Some("a"), Some("b"), Some("b"), None, None] {
            let id = claim_node_id(store.clone()).await.unwrap();
            if let Some(key) = key {
                publish_p2p(store.clone(), id, key, serde_json::json!({}), "test")
                    .await
                    .unwrap();
            }
        }
        let replaced = |scan: RegistryScan| scan.roster_read().replaced;
        assert_eq!(replaced(registry_scan(store.as_ref()).await.unwrap()), [2]);
        leave_node(store.clone(), 3).await.unwrap();
        assert!(replaced(registry_scan(store.as_ref()).await.unwrap()).is_empty());
    }

    /// A retired node is in neither list.
    #[tokio::test]
    async fn a_retired_node_is_in_no_roster_list() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let kept = claim_node_id(store.clone()).await.unwrap();
        let gone = claim_node_id(store.clone()).await.unwrap();
        leave_node(store.clone(), gone).await.unwrap();
        let read = registry_scan(store.as_ref()).await.unwrap().roster_read();
        assert_eq!(read.write_eligible, vec![kept]);
        assert!(read.read_only.is_empty());
        assert!(read.complete);
    }

    #[tokio::test]
    async fn roster_excludes_read_only_members() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = claim_node_id(store.clone()).await.unwrap();
        claim_node_id_as(store.clone(), true).await.unwrap();
        assert_eq!(write_eligible_roster(store).await.unwrap(), [writer]);
    }

    /// The note of what only a node's disk has stays through a new start of the
    /// node and its retirement, until it is taken back.
    #[tokio::test]
    async fn a_note_of_unsent_changes_stays_until_it_is_taken_back() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let claim = get_node(store.clone(), id).await.unwrap().unwrap().claim;
        let claim = claim.as_deref();
        let unsent = Unsent {
            incarnation: 2,
            stopped_unix: 1_798_288_110,
            changes: 14,
            kept: 0,
        };
        note_unsent(store.clone(), id, Some("other"), unsent.clone())
            .await
            .expect_err("another claim's record");
        note_unsent(store.clone(), id, claim, unsent).await.unwrap();
        // Not by the incarnation that wrote it.
        take_back_unsent(store.clone(), id, claim, 2).await.unwrap();
        let lines = || async {
            let scan = registry_scan(store.as_ref()).await.unwrap();
            assert!(scan.unsent_of_others(id).is_empty(), "its own");
            let lines = scan.unsent_of_others(id + 1);
            assert_eq!(scan.has_unsent(id), !lines.is_empty());
            lines
        };
        publish_p2p(store.clone(), id, "aa", serde_json::json!({}), "t")
            .await
            .unwrap();
        let said = lines().await;
        assert_eq!(said.len(), 1);
        for part in [
            "stopped at 2026-12-26",
            "with 14 change(s)",
            "once it runs again",
        ] {
            assert!(said[0].contains(part), "{said:?}");
        }
        leave_node(store.clone(), id).await.unwrap();
        let said = lines().await;
        assert!(said[0].contains("has left the cluster since"), "{said:?}");
        take_back_unsent(store.clone(), id, claim, 3).await.unwrap();
        assert!(lines().await.is_empty());
        let record = get_node(store.clone(), id).await.unwrap().unwrap();
        assert!(record.retired);
    }

    /// The records as the version before the note writes them: a node that runs or
    /// stopped (it writes nothing as it stops), and one that has left.
    #[tokio::test]
    async fn a_record_from_before_the_note_is_read_and_noted() {
        let running = r#"{"node_id":1,"hostname":"a","created_unix":1,"pubkey":"aa","p2p_addr":{"id":"x"},"p2p_updated_unix":2,"version":"old","ro":false,"retired":false,"claim":"c"}"#;
        let left = r#"{"node_id":2,"hostname":"b","created_unix":1,"ro":false,"retired":true,"retired_unix":3,"claim":"d"}"#;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (id, body) in [(1, running), (2, left)] {
            store.put(&node_key(id), body.into()).await.unwrap();
        }
        let scan = registry_scan(store.as_ref()).await.unwrap();
        assert_eq!(scan.live().len(), 1);
        assert!(!scan.has_unsent(1) && !scan.has_unsent(2));
        assert_eq!(write_eligible_roster(store.clone()).await.unwrap(), [1]);
        for (id, claim) in [(1, "c"), (2, "d")] {
            let unsent = Unsent {
                incarnation: 1,
                stopped_unix: 1,
                changes: 1,
                kept: 1,
            };
            let claim = Some(claim);
            note_unsent(store.clone(), id, claim, unsent).await.unwrap();
            let scan = registry_scan(store.as_ref()).await.unwrap();
            assert!(scan.has_unsent(id));
            take_back_unsent(store.clone(), id, claim, 2).await.unwrap();
            let record = get_node(store.clone(), id).await.unwrap().unwrap();
            assert_eq!(record.unsent, None);
            assert_eq!(record.retired, id == 2);
        }
    }

    /// Changes kept aside are named as what they are: nothing sends them.
    #[tokio::test]
    async fn a_note_names_the_kept_changes_apart() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        for (changes, kept) in [(0, 3), (14, 3), (14, 0)] {
            let unsent = Unsent {
                incarnation: 1,
                stopped_unix: 1,
                changes,
                kept,
            };
            note_unsent(store.clone(), id, None, unsent).await.unwrap();
            let scan = registry_scan(store.as_ref()).await.unwrap();
            let said = scan.unsent_of_others(id + 1).concat();
            assert_eq!(said.contains("14 change(s)"), changes > 0, "{said}");
            assert_eq!(said.contains("are sent once"), changes > 0, "{said}");
            assert_eq!(said.contains("3 kept change(s)"), kept > 0, "{said}");
            assert_eq!(said.contains("Nobody sends"), kept > 0, "{said}");
        }
    }

    /// A retirement sent over the record as it was before the note can't land
    /// once the note is taken back: the record has not that version's body again.
    #[tokio::test]
    async fn a_note_taken_back_leaves_no_earlier_version() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let before = get_node(store.clone(), id).await.unwrap().unwrap();
        let unsent = Unsent {
            incarnation: 1,
            stopped_unix: 1,
            changes: 1,
            kept: 0,
        };
        note_unsent(store.clone(), id, None, unsent).await.unwrap();
        take_back_unsent(store.clone(), id, None, 2).await.unwrap();
        let after = get_node(store, id).await.unwrap().unwrap();
        assert_eq!(after.unsent, None);
        assert_ne!(after.settled, before.settled);
    }

    #[tokio::test]
    async fn the_read_only_mode_is_sticky_across_p2p_refresh() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id_as(store.clone(), true).await.unwrap();
        publish_p2p(
            store.clone(),
            id,
            "aa".repeat(32).as_str(),
            serde_json::json!({"id": "abc", "addrs": []}),
            "1.0.0-test",
        )
        .await
        .unwrap();
        let nodes = list_nodes(store).await.unwrap();
        assert!(nodes[0].ro, "P2P refresh must not clear the RO flag");
        assert_eq!(nodes[0].version.as_deref(), Some("1.0.0-test"));
    }

    /// One corrupt object must not hide every other peer.
    #[tokio::test]
    async fn unparseable_record_is_skipped() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        claim_node_id(store.clone()).await.unwrap();
        store
            .put(&node_key(99), PutPayload::from(b"{ not json".to_vec()))
            .await
            .unwrap();
        let nodes = list_nodes(store).await.unwrap();
        assert_eq!(nodes.len(), 1, "good record still listed");
        assert_eq!(nodes[0].node_id, 1);
    }

    #[tokio::test]
    async fn leave_node_tombstones_and_shrinks_the_roster() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let a = claim_node_id(store.clone()).await.unwrap();
        let b = claim_node_id(store.clone()).await.unwrap();
        let c = claim_node_id(store.clone()).await.unwrap();
        assert_eq!(
            write_eligible_roster(store.clone()).await.unwrap(),
            [a, b, c]
        );

        leave_node(store.clone(), b).await.unwrap();
        leave_node(store.clone(), b).await.unwrap(); // idempotent

        assert_eq!(write_eligible_roster(store.clone()).await.unwrap(), [a, c]);
        assert_eq!(
            list_nodes(store.clone())
                .await
                .unwrap()
                .iter()
                .map(|n| n.node_id)
                .collect::<Vec<_>>(),
            [a, c],
            "P2P listing omits the tombstone"
        );
        let tomb = get_node(store.clone(), b).await.unwrap().unwrap();
        assert!(tomb.retired);
        assert!(tomb.retired_unix.is_some());
        assert!(tomb.p2p_addr.is_none());

        // Middle-id leave must not recycle the hole.
        let d = claim_node_id(store).await.unwrap();
        assert_eq!(d, c + 1, "retired id {b} must stay reserved");
    }

    /// A 404 on a node's record is no proof that the node was removed: not from
    /// a store that lists nothing, nor from one that can't list, nor from one
    /// that lists the record. It is one beside a listing of other nodes.
    #[tokio::test]
    async fn a_404_alone_retires_nobody() {
        use crate::faulty::{Calls, Fault, FaultyStore, OpKind};
        let faulty = FaultyStore::new();
        let store: Arc<dyn ObjectStore> = faulty.clone();
        leave_node(store.clone(), 42).await.unwrap_err();
        settle_retirement(store.clone(), 42, None)
            .await
            .unwrap_err();

        let other = claim_node_id(store.clone()).await.unwrap();
        let id = claim_node_id(store.clone()).await.unwrap();
        faulty.script(
            OpKind::Get,
            node_key(id).as_ref(),
            Calls::Every,
            Fault::Status(404),
        );
        assert!(get_node(store.clone(), id).await.unwrap().is_none());
        leave_node(store.clone(), id).await.unwrap_err();
        settle_retirement(store.clone(), id, None)
            .await
            .unwrap_err();
        faulty.clear();
        // (Nothing it lists can be read: that names no node.)
        let unread = RegistryScan {
            records: vec![(node_key(other).to_string(), RecordRead::Missing)],
        };
        assert!(!unread.shows_only_others(id + 1));

        let gone = Ok(Retirement::NoRecord);
        let left = leave_node(store.clone(), id + 1).await;
        assert_eq!(left.map_err(|e| e.to_string()), gone);
        let settled = settle_retirement(store.clone(), id + 1, None).await;
        assert_eq!(settled.map_err(|e| e.to_string()), gone);
        assert_eq!(list_node_ids(store).await.unwrap(), [other, id]);
    }

    #[tokio::test]
    async fn publish_p2p_refuses_a_retired_record() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        leave_node(store.clone(), id).await.unwrap();
        let err = publish_p2p(
            store,
            id,
            "aa".repeat(32).as_str(),
            serde_json::json!({"id": "x"}),
            "1.0.0-test",
        )
        .await
        .unwrap_err();
        assert!(matches!(err, StoreError::Registry(_)), "{err}");
    }

    /// The record changes between a refresh's read and its write. A tombstone
    /// ends the refresh, and stays; another change is kept, with the refresh
    /// on top.
    #[tokio::test]
    async fn a_refresh_never_writes_over_what_it_did_not_read() {
        use crate::faulty::{FaultyStore, OpKind};
        for retired in [true, false] {
            let faulty = FaultyStore::new();
            let store: Arc<dyn ObjectStore> = faulty.clone();
            let id = claim_node_id(store.clone()).await.unwrap();
            let read = get_node(store.clone(), id).await.unwrap().unwrap();
            let landing = if retired {
                tombstone(read)
            } else {
                NodeInfo {
                    settled: Some("other".into()),
                    ..read
                }
            };
            let body = serde_json::to_vec(&landing).unwrap();
            faulty.land_before(OpKind::Put, node_key(id), body.into());
            let done = publish_p2p(store.clone(), id, "aa", serde_json::json!({}), "t").await;
            let now = get_node(store, id).await.unwrap().unwrap();
            assert_eq!(now.retired, retired, "{done:?}");
            assert_eq!(done.is_err(), retired, "{done:?}");
            if !retired {
                assert_eq!(now.settled.as_deref(), Some("other"));
                assert!(now.pubkey.is_some());
            }
        }
    }

    /// A retirement whose answer was lost is settled for good: found landed,
    /// or refused from then on whenever it arrives, with the member's record
    /// otherwise as it was.
    #[tokio::test]
    async fn a_settled_retirement_lands_before_the_answer_or_never() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let key = node_key(id);
        let (record, meta) = read_record(store.as_ref(), &key).await.unwrap().unwrap();
        // The attempt is on its way; the node asks.
        assert_eq!(
            settle_retirement(store.clone(), id, None).await.unwrap(),
            Retirement::Never
        );
        let landed = replace_record(store.as_ref(), &key, &meta, &tombstone(record.clone()))
            .await
            .unwrap();
        assert!(
            !landed,
            "the old attempt landed after the node was told it had not"
        );
        let now = get_node(store.clone(), id).await.unwrap().unwrap();
        assert!(!now.retired && now.settled.is_some());
        assert_eq!(
            (now.claim, now.created_unix),
            (record.claim, record.created_unix)
        );
        // Asked again, the record is another version again.
        let (_, before) = read_record(store.as_ref(), &key).await.unwrap().unwrap();
        assert_eq!(
            settle_retirement(store.clone(), id, None).await.unwrap(),
            Retirement::Never
        );
        let (_, after) = read_record(store.as_ref(), &key).await.unwrap().unwrap();
        assert_ne!(before.e_tag, after.e_tag);
        // One that landed is found.
        leave_node(store.clone(), id).await.unwrap();
        assert_eq!(
            settle_retirement(store.clone(), id, None).await.unwrap(),
            Retirement::Landed
        );
        assert!(get_node(store, id).await.unwrap().unwrap().retired);
    }

    /// The node hears of each retirement before it is sent, and one it can't
    /// note is not sent.
    #[tokio::test]
    async fn a_retirement_that_cannot_be_noted_is_not_sent() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let id = claim_node_id(store.clone()).await.unwrap();
        let refuse = || Err(StoreError::Registry("disk full".into()));
        let e = leave_node_noting(store.clone(), id, None, &refuse).await;
        assert!(e.unwrap_err().to_string().contains("disk full"));
        assert!(!get_node(store, id).await.unwrap().unwrap().retired);
    }
}
