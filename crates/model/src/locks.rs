//! Plan 30 §M14: strict mode — cross-node `flock`/`fcntl` as leased,
//! recallable per-node file locks, over clocks with bounded drift.
//!
//! # What is modeled
//!
//! One file `X`. Its lock table lives at the *owning sequencer*: the root
//! (the lease register's holder) or, after a delegation move, a delegate.
//! The table is keyed by node: a node holds at most one *grant* on `X`,
//! in mode shared or exclusive, and resolves its applications' POSIX
//! and flock requests locally under that grant (the kernel-facing
//! owner/range table is a node-local matter and not modeled; what can
//! corrupt data across nodes is two nodes acting under conflicting
//! grants). The grant is a lease:
//!
//! - **Grant.** The owner grants `ttl = min(lock_ttl, usable end of its
//!   own authority − now)` (the cap: a root's lease, a delegate's
//!   delegation) and records the grant live until `now + ttl +
//!   seq_margin` in its clock — for a parked request served later, from
//!   the request's *arrival* instead of `now` (the requester's window
//!   counts from its send, which came before). The requester honours it until `sent +
//!   ttl − node_margin`, measured from when it *sent* the request.
//! - **Renew.** A node holding a grant renews it (`Renew` → `RenewAck`,
//!   the same `sent`-based measurement) while it still honours it; a
//!   lapsed grant is lost, never reclaimed in a grace (the checker found
//!   that one: a lapsed grant is asked for back *late*, below, or lost).
//!   An owner that does not know the grant answers `Lost`, except during
//!   its *grace* (below), when it installs a renewal of a grant still
//!   honoured: that is a reclaim. The acknowledgement carries
//!   the grant's recalled flag, so a lost recall is repaired by the next
//!   renewal.
//! - **Cached re-locks.** A node keeps its grant after its application
//!   unlocks; a later local lock in a covered mode is granted locally,
//!   with no message.
//! - **Recall.** A conflicting request makes the owner recall the
//!   conflicting grants (`Recall`) and park the request. A recalled node
//!   releases (`Released`) at once if no application holds a lock under
//!   the grant, else when the last one unlocks. An unreachable node is
//!   outwaited: the owner drops the grant at its `until` (`Expire`).
//! - **Fencing.** A node performs I/O under a lock only while its grant
//!   is honoured (`fencing`; the naive design lets the application go on
//!   until it unlocks).
//! - **Failover.** A TTL takeover starts an empty table (old grants were
//!   capped by the old lease, so they have expired at their holders). A
//!   *fast* takeover (a sealed backup or `ack=s3`, before expiry) starts
//!   from the backup's asynchronously mirrored table (`replicate`) and
//!   applies M9's acknowledgement floor as a **grace period**: no new
//!   grant until `now + takeover_window + lock_ttl + 2·seq_margin`
//!   (not cut short by the old expiry), while reclaims are accepted. The old
//!   root keeps answering until it probes the register, and answers only
//!   within `takeover_window` of a probe (M8's probe freshness) — new
//!   grants and renewals alike, its own grants' renewals included
//!   (`renew_probe_freshness`: the code renewed without the probe until
//!   plan 41 L0, and the checker finds the deposed root renewing its own
//!   grant past the successor's grace).
//! - **Delegation moves.** `Delegate` hands the table to the delegate
//!   (restamped: every entry is live until `now + lock_ttl + seq_margin`
//!   in the receiver's clock, as if renewed at the move — conservative);
//!   a graceful `Recall` hands it back the same way; an unreachable
//!   delegate is outwaited by its delegation's TTL plus margin, after
//!   which the root's table for the subtree is empty *and under a grace
//!   period*: the delegate's own grants were capped by its tenure, but
//!   the grants moved to it at the delegation still carry the windows
//!   the root gave them until their first renewal there (the checker
//!   found this: `tests/locks.rs`, `an_outwaited_delegate_without_grace_violates`).
//!   `move_state = false` is the naive design that starts every move
//!   with an empty table.
//! - **The handoff in flight** (`handoff_in_flight`, the code's shape):
//!   the table rides the delegate's first granting renewal *reply*
//!   (`Handoff`), from which the delegate serves. The generation's recall
//!   can overtake it — the delegate answers the recall with nothing and
//!   drops a handoff for a generation it no longer serves — and it can
//!   be lost. The root keeps a copy of what it handed: every granting
//!   renewal re-sends the live copies (`resend_handoff`; the delegate
//!   installs each id once), and a generation that ends without handing
//!   a copy's grant back leaves the copy reinstated in the root's table
//!   (`reinstate_handed`), whence the next delegation of the subtree
//!   takes it along. A copy never goes into a table holding a newer
//!   grant of its node or a conflicting one (`copies_check_conflicts`;
//!   property `table_consistent`). The design before this
//!   (`handoff_grace`: a grace at the root instead) is the sim's
//!   `locks-delegated` seed 196102: the grace stayed at the root when
//!   the subtree was delegated again.
//! - **A released takeover** (`released_takeover`): the root releases its
//!   lease with grants live (a graceful shutdown) and any node takes it
//!   over at once, with an empty table under a grace (the grants of the
//!   old tenure are nobody's to hand over). A subtree delegated inside
//!   that grace gets what is left of it with its first renewal
//!   (`grace_follows_delegation`, the code's `DelegRenewed::lock_grace_ms`);
//!   left at the root, the delegate granted over a released grant.
//!
//! # A moved grant's window carried as a duration (`move_stamp`)
//!
//! A move restamps every grant to `now + lock_ttl + seq_margin` at its
//! receiver (`MoveStamp::Restamp`, the rule before the carry, and the default
//! here). For a grant nobody
//! uses (its reply was lost, or found no request waiting) that is a full
//! window more for whoever waits behind it, at every move. The rule
//! (`MoveStamp::CarryUnproven`): a grant never renewed or reclaimed since
//! it was made (`Grant::proven`) travels with what is left of its record,
//! `until − now` on the sender's clock at the send, and the receiver
//! records `min(restamp, now + remaining + seq_margin)` on its own clock
//! (a duration: no clock's absolute crosses nodes). The sender gives up
//! the grant as it measures (a delegate stops serving at the recall; the
//! root takes the subtree's grants out of its table at the delegation
//! and keeps only its frozen copy), so nothing extends a holder's window
//! past that record but the receiver itself; the receipt is after the
//! send in real time; and the margin pays for the second clock (each hop
//! measures one more duration: `2D`). A renewed grant is restamped. The
//! variants: `CarryAll` (renewed grants carried too), `CarryNoMargin`
//! (no margin at the receipt) and `KeepAbsolute` (the sender's `until`
//! kept as is, an absolute of another clock). The backup's mirror is
//! restamped under every stamp: it is not frozen (the old root renews
//! after the snapshot), and the fast takeover's grace is its argument.
//! `Grant::carried` and the `carried_*` witnesses mark what the checker
//! saw: an unused grant, a used one, a renewal and a recall in flight at
//! the move, and a carried record outwaited at its receiver.
//!
//! # Plan 43 C7-F F-a: the grace capped by the old root's beats
//!
//! With `beat_cap` the old root (a node holding a lease, while its clock
//! is below the expiry) beats to the backup (`Beat(h)`), which records on
//! its own clock the smallest `local(b) − local(h)` (the code's `at −
//! sent`, never the credit), the highest expiry named and the highest
//! guard (the root's own grace, the code's `Beat::guard_ms`; the
//! model's root has no takeover gate, so the unknown guard never arises
//! here). The backup's fast takeover of that root and epoch ends its
//! grace at `min(bound, X + lag + seq_margin)`, `X = max(old expiry,
//! named, guard)`; none if that has passed. The span filter on the beats
//! (`beat_span`) is the code's (`M/(4ρ)`, see `cto.rs`). `beat_cap_from_named_expiry` is the naive variant (`X` =
//! what the beats named), which must be found violating: a root that
//! renews after its last beat.
//!
//! # Plan 43 C7a: the readings
//!
//! Each node reads three clocks of its one oscillator ([`crate::clk`]): WALL
//! (what a step moves, what crosses nodes), HONOUR (a holder's rights: its
//! lease, its grants, its delegation; never under-counts; follows a forward
//! step once, ignores a backward one) and WAIT (an owner's table, outwaits
//! and graces, the liveness timers; never over-counts; ignores every
//! step), the last two scaled by the design's `rate_budget`. With
//! `clock_split` off every check is on the wall reading (the design before
//! C7-H1, so a step of a node moves every check it makes). Each former
//! `local(i)` is now one of them:
//!
//! | Reading | Where (the code's) |
//! |---|---|
//! | HONOUR | a node's lease use (`usable_root`, `believes_root`), the probe freshness, the cap of a grant by the lease or the delegation (`ttl_at`), a node's cache (`honoured`, `Cache.until`, `renew_at`) and the `sent` it stamps, a delegate's tenure (`dtenure`), the holder's beats' end |
//! | WAIT | the owner's table (`Grant.until`, `Park.recv`, `try_grant`, `Expire`, `Land`), graces (`floor`, `FloorPassed`, `grace_left`), the root's record of a delegation (`dgen`, `RecallByTtl`), the carried and restamped records at a move, a beat's `sent` and arrival (the lag) and the lease end it names (`expires_w`) |
//! | WALL | a TTL claimant's compare with the register's expiry under `claim_rule: Wall` (`ttl_claimable`, `fast`: a stamp of another node's clock; under `Observed` (plan 43 C7b) the claimant waits a TTL of its WAIT reading from its first read of the register's key instead, and a takeover is fast by the permit alone), the expiry written to the register (`Reg::expires`) |
//!
//! `Jump(i, d)` replaces `off[i]` (a wall step); under the split it moves
//! WALL alone. `step_node` and `step_dir` restrict which node steps and which
//! way (the locker back, the root forward). A wall-clock step is no longer
//! outside this model: `tests/locks.rs` has the model counterparts of the
//! simulator's `locks-locker-step-back` and `locks-root-step-forward`. The
//! code's beat carries the holder's wait-clock readings with its clock id
//! (`Beat::guard_ms` and the other values are of one holder clock).
//!
//! # Plan 43 C7-F F-c: a lapsed grant asked for back (`late_reclaim`)
//!
//! A holder whose grant lapsed (it could not renew across an owner's
//! failover: the old root cannot renew without fresh S3 liveness, the
//! successor exists only at the old lease's end) used to lose it and fence
//! its application's I/O (`EIO`). The code now *parks* that I/O and asks
//! for the same grant back with a **late** renewal (`LateRenew`, at most
//! `max_late` times; `Io` is not enabled while the grant is not honoured,
//! which is the park). The checker's earlier counterexample stands: an
//! owner that does not know the grant must not install it as a reclaim,
//! because the old owner may have outwaited it and granted another node,
//! and the successor knew neither. What the owner needs is *continuity*: no
//! grant conflicting with the lapsed one was issued anywhere since it was
//! issued. It proves it from records it keeps:
//!
//! - `Grant::settled`: continuity, as long as the record (or its memory)
//!   stays in this table. A mint is settled (it is made only where no
//!   grace or floor holds the inode, so every earlier grant was issued
//!   before it); a reclaim in a grace, a reinstated copy and a non-final
//!   mirror's record are not; a move keeps what it was (the sender gave
//!   the grant up as it sent it); a re-sent copy installed by a delegate is
//!   not.
//! - `lapsed`: the owner's memory of the settled records it dropped by an
//!   outwait (not a release), **superseded** by every change that could
//!   let another node act on the inode: a conflicting grant (or any
//!   record of the same node: it was granted afresh), a move, a deposition.
//!   (`late_lapsed_unsuperseded` is the naive variant: violation.)
//! - the old root's **final mirror** (`FinalMirror`, `final_for`): when it
//!   can no longer add a record under its lease (the lease not usable) it
//!   sends its backup its whole table, expired records and memory included,
//!   names the lease body (`Key`), and adds nothing under that lease from
//!   then on (`final_sent`, enforced in `owner_until`). A fast successor
//!   whose takeover replaced exactly that lease body (`Mirrored::final_for`
//!   equal to the replaced `Reg`) knows the table is all the old root ever
//!   granted under it and keeps `settled`; any other mirror (older: a later
//!   one may have been lost; a renewed lease: another key) is installed
//!   unsettled and its memory dropped (`late_admit_nonfinal` is the naive
//!   variant: violation, `trusting_a_non_final_mirror_violates`).
//!
//! A late renewal is then answered by looking the grant up *before* anything
//! drops the expired records: a settled record of that id (live, or expired
//! and not dropped) is extended; else its memory is reinstated; else `Lost`
//! — never the grace's reclaim, grace or no grace
//! (`late_admit_unknown`: violation, the recorded counterexample). The
//! holder resumes under the usual rule, `sent + ttl − node_margin` of the
//! late renewal, and the owner's record covers `now + ttl + seq_margin`.
//! Checked clean with the new action added to the existing configurations
//! (`late-lone`, `late-failover`, a lost mirror, a TTL takeover,
//! delegation moves), with the saw-bits `late_admitted`, `late_from_lapsed`,
//! `final_sent`, `final_installed`, `late_io` and `late_at_successor`
//! witnessed (non-vacuous).
//!
//! # Plan 43 C7-F F-a0: the lease's mark
//!
//! A fast takeover arms its grace, and the taker of a released lease waits
//! out the old tenure's grants, only if the lease it replaced is marked
//! (`Reg::marked`, the code's `Lease::granted_delegations`):
//!
//! - **A root that a backup may take over early marks its lease before it
//!   answers anything** (`root_may_answer`: `ensure_granting_marked`,
//!   `renew_kick`): one CAS on the register, which lands only if the root
//!   still holds the lease; a root that finds it replaced is deposed and
//!   answers nothing. A root whose own view of its lease is marked answers
//!   without one (`Node::marked`), within the probe window.
//! - **A release marks exactly what the tenure leaves behind**
//!   (`release_mark_duty`; `issue_release`): a record in its table, a
//!   grace, copies of what it handed.
//! - **A takeover inherits the mark** (`inherit_mark`; `acquire_cas`'s
//!   `inherits_duty`): a fast one of a marked lease, or the taker (not the
//!   releaser) of a marked released one, writes its register marked, so its
//!   own successor waits too. Without it a tenure sealed inside its grace
//!   before it granted leaves its successor no grace (the double seal).
//! - **A node re-claiming its own released lease inherits nothing**: it
//!   waits out the grants it dropped (`Node::dropped`, kept on the node
//!   like the code's quarantine, which outlives the tenure, and of its WAIT
//!   reading like the table and the grace it is taken from), and its lease
//!   is marked from that write only if it stands on such a floor
//!   (`mark_at_sealable`: L3, the claim CAS under `ack=s3`, else the
//!   reconfiguration that lists the first backup; here the backup is there
//!   from the start). Without it the sealer of that tenure arms no grace.
//! - The grace of a takeover is armed only on a marked lease; the backup's
//!   mirror is installed whatever the mark, and a new tenure's backup starts
//!   with an empty one (the code keys a mirror by the epoch it backs).
//!
//! `backup_of` gives each holder its own backup (a double seal needs a
//! chain); `marked_start` starts the initial holder marked (a root that
//! granted before): a counterexample that rests on a deposed root's late
//! grant needs it, an unmarked one is fenced by its first mark CAS.
//!
//! # Plan 41 L2: the renewal lane (`lane`, `max_stalls`)
//!
//! A node's authority core can be stuck in one step (a store write behind a
//! slow journal write: `Stall(i)` until `Unstall(i)`): while it is, its core
//! actions are disabled — messages for it, its probe, lease renewal,
//! takeover, expiry, grace, release, delegation, lock requests — but the
//! application's `Io` under an honoured grant and `Unlock` (local), the
//! node-side `Renew` of a held grant and the delivery of its acknowledgement
//! (the lane sends and applies them) stay enabled. The **lane** extends a
//! window without the core: `LaneRenewOwn(i)`, the node's own grant at its
//! own table, from a *certificate* the core published before it stuck
//! (`Node::cert`: the lease's epoch, its usable end as an honour instant
//! (`expires − lease_margin`), the send of its last probe, whether the
//! tenure is fast). It is enabled only while the certificate stands: `now`
//! on the honour clock below the cap, and on a fast tenure within
//! `takeover_window` of the last probe (the L0 freshness); the node's
//! cache honoured and due; and its record live in its own table
//! (`g.until > now` on the wait clock). It extends the record and the cache
//! by `ttl = min(lock_ttl, cap − now)` as the core's own-grant renewal does.
//! The certificate is refreshed by every core action of an unstuck node and
//! is not cleared by being stuck (a stuck core learns of nothing); a
//! release, a deposition and losing the tenure clear it in the core action.
//! Non-vacuity knobs, each of which must violate `mutual_exclusion`:
//! `lane_ignores_freshness` (a fast takeover while the old root's lane
//! renews), `lane_ignores_cap` (a TTL takeover after the lease expired),
//! and, **together** (see below), `lane_keeps_cert_after_release` and
//! `lane_extends_expired_records` (a released takeover: the old root keeps
//! its certificate and the lane re-creates the record the release dropped).
//! Each of the last two alone finds nothing here: `Release` is atomic in
//! this model and drops the owner's table, so a kept certificate has no
//! record to extend, and a lane that revives records has no certificate
//! after the release. The code's gap (a release decided in one step, its CAS
//! landing in a later one, the table dropped after it) is the certificate's:
//! the step that decides the release publishes it withdrawn before the CAS is
//! dispatched (`core::tests::lock_lane_core_tests`); the record's
//! liveness is the tables' atomic primitive (`LockTables::renew_own`).
//! Witnesses: `lane_renewed_while_stalled`.
//!
//! # The property
//!
//! `mutual_exclusion` (always): a node never performs I/O under a grant
//! after a conflicting grant to another node was issued. Grants carry a
//! global issue order (`id`); at `Io(i)` under grant `c` the ghost
//! `issued` is searched for a conflicting grant with `id > c` to another
//! node. That is the interval form of mutual exclusion: the later grant
//! opened an exclusion interval the earlier holder's I/O now lands in,
//! whether or not the later holder has acted yet, and whether or not it
//! has already unlocked (a lost update needs only an overlap). A reclaim
//! keeps its id; an upgrade is a new grant.
//!
//! # The drift margin (as in `cto`)
//!
//! *Offsets* (cross-node compares, plan 43 C7b's): every clock is within `D`
//! of real time, so a duration measured on one clock is off by at most `2D`.
//! *Rate* (plan 43 C7a): the budget makes each local window exact (up to a
//! tick of the staircase's rounding), and the margin is slack; see
//! `cto`'s "Plan 43 C7a: the readings". The offsets' arguments: A node honours until real time
//! `≤ s + ttl − node_margin + 2D`; the owner considers the grant gone
//! from `≥ g + ttl + seq_margin − 2D` with `g ≥ s`: safe when
//! `node_margin + seq_margin > 4D`. A restamp at a move or takeover is
//! the same inequality with `g` the move. The cap makes an epoch change the
//! lease's own argument (`lease_margin + node_margin > 4D`), and the
//! grace makes a fast takeover M8's floor argument. With every margin
//! equal to the lease's `M`, all of it is `M > 2D`.
//!
//! # An unheld release (a refused late answer, released not installed)
//!
//! The model has no request ids and no replies in flight: a grant is
//! installed at the requester or it is not, and a grant the requester
//! never installs is, to the owner, a node that answers its recall with a
//! `Released` while holding nothing (`Deliver(Recall)` at a node without a
//! grant: the node answers at once). So the code's *unheld release* (a
//! late answer refused with nothing held, released on the owner's recall
//! of its id, `lock_late_reply`/`on_lock_recall`) is that existing
//! action, and what it adds is a *requester-side* rule the owner's record
//! relies on and the model cannot express, kept by the code and by its
//! tests (`a_late_grant_is_released_only_on_the_owners_recall_of_its_id`
//! and the sim's mutual-exclusion oracle):
//!
//! - a release made unheld is for an inode whose lineage here is clean
//!   (no grant of any minter was installed, or the last ended in a clean
//!   release; `lineage_clean`), so the owner's freeing of the record
//!   cannot leave I/O under an older id of the same lineage in doubt;
//! - after it, no id of that minter at or below it, and no request *sent*
//!   before it (`unheld_floor`, `unheld_fence`, checked inside
//!   `install_held_sent`), is installed on the inode, from any minter: a
//!   reply or push of the old request may still be in flight when the
//!   owner serves the next node. Both are kept for `2·lock_ttl + margin`
//!   (every window such a message could open ends within `lock_ttl` of its
//!   send; the grant's ttl is clamped to the local one at install), and
//!   when the tables are full no release is made (fail closed);
//! - the owner frees only on an exact (sender, inode, id) match
//!   (`on_lock_released`); a release of a superseded id recalls the
//!   newer one.
//!
//! The release answers the recall at once, which `lock_recall_here`
//! warns can livelock two contenders; the unheld release is made once
//! per late answer, and the next request of that node is a new request
//! that is parked behind the contender it just served (the node-side test
//! `two_contenders_are_served_in_turn_by_the_nodes_own_releases`).
//!
//! # Model action → code
//!
//! | Model | Code |
//! |---|---|
//! | `Start(Lock)` local hit | `engine/src/view/ops.rs` `lock_acquire` → `Meta::locks().try_local` under a live `CacheGrant` |
//! | `SendLock`/`Deliver(LockReq)` | `SyncRequest::Lock` → `Control::Lock` → `PeerMsg::LockRequest` → `Core::on_lock_request` (`core/locks.rs`) |
//! | recall + park | `on_lock_request` → `recall_needed`-style `LockRecall` + `park_reply(ParkedWhat::LockGrant)` |
//! | `Deliver(Recall)` / `Released` | `Core::on_lock_recall` → `Action::LockFlush` → `Event::LockFlushed` → `PeerMsg::LockReleased` |
//! | `Expire` | `Timer::LockGrantExpiry` |
//! | `Renew`/`RenewAck`/`Lost` | `Timer::LockRenew` → `PeerMsg::LockRenew` → `LockRenewed { ok }`; a node's own grant at the root: `on_lock_renew_tick` → `lock_renew_one(me)` |
//! | `Renew` at a fast root (`owner_until_for(.., true)`) | `Core::renew_fresh` in `lock_renew_one` (answers held behind a lease read until fresh: `lock_answer`, `lock_fresh_release`) and in `on_deleg_renew` |
//! | `cached_owner` routing | `lock_route_for`'s `lease.cached_holder`; `NotOwner` → `lock_apply_renew_result` |
//! | `Io` fenced | `View::lock_fence(ino)` → `EIO` |
//! | `Takeover` grace | `note_marker_landed`'s floor, extended to lock grants; reclaims in `on_lock_renew` |
//! | `Reg::marked`, `root_may_answer` | `Lease::granted_delegations`, `ensure_granting_marked`, `renew_kick`, `ensure_marked_inherited` |
//! | `Release` mark | `issue_release`'s `lock_duty_standing` |
//! | `Takeover` inherits the mark | `acquire_cas`'s `inherits_duty`; `mark_at_sealable`: `tenure_duty_live` at the claim CAS (`ack=s3`) and at `issue_reconfig` |
//! | `Delegate`/`Recall` state | `DelegRenewed { locks }` (every granting renewal: `lock_take_handoff`) and `DelegRecalled { locks }` (`lock_install_returned`) |
//! | `Handoff` delivered / dropped | `lock_install_moved` (`deleg_mine_until`, `moved_seen`, `install_if_consistent`) |
//! | reinstated copies | `lock_on_generation_ended` from `end_generation` (`core/delegate.rs`) |
//! | `Mirror` | `BackupAppend { locks }` (a snapshot rides the next append) |
//! | `LateRenew` | `LockTables::lapse_tick` → `Timer::LockRenewTick` → `LockRenewEntry { late: true }`; the owner: `Core::lock_renew_one` → `LockTables::admit_late` |
//! | `lapsed` memory, `supersede` | `Inner::lapsed`, `Inner::supersede` (every path that adds or strengthens a record, takes an inode out of the table or clears it) |
//! | `FinalMirror`, `final_for` | `Core::lock_final_step` (`Timer::LockFinal`), `PeerMsg::LockMirror { final_for }`; the successor: `Core::lock_install_mirror` against `LockState::takeover_prev` |
//! | `Io` not enabled while lapsed | the lapsing grant's fences answer `Fence::Parked`; `View::park_op` |
//! | `carry_of` (`carry` on `Handoff`/`DelegRecalled`) | `lock_take_handoff` and `lock_hand_back` measure what is left of every grant (`DelegRenewed::lock_carry`, `LockHandback::carry`): `MoveStamp::CarryAll`; `MoveStamp::Restamp` is the rule before |
//! | `stamp_moved` | `lock_install_moved` (`carried_until`; `install_keeping_later` at the root); `restamp` for every other grant |
//! | `Grant::proven` | not read by the code: it carries every grant (`CarryAll`; `CarryUnproven` is the narrower rule the sim measured, see PROGRESS) |

use stateright::{Model, Property};

/// "No node".
pub const NONE: u8 = u8::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Mode {
    Shared,
    Exclusive,
}

impl Mode {
    pub fn conflicts(self, other: Mode) -> bool {
        self == Mode::Exclusive || other == Mode::Exclusive
    }

    /// A grant in `self` covers a local lock in `m`.
    pub fn covers(self, m: Mode) -> bool {
        self == Mode::Exclusive || m == Mode::Shared
    }
}

/// One step of a node's application script.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    Lock(Mode),
    /// Read or write `X` under the lock held.
    Io,
    Unlock,
}

/// How the receiver of a moved grant stamps its record (see the module
/// doc, "A moved grant's window carried as a duration").
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MoveStamp {
    /// As if renewed at the receipt: `now + lock_ttl + seq_margin`.
    Restamp,
    /// The rule: a grant never renewed nor reclaimed carries what is left
    /// of its record (`min(restamp, now + remaining + seq_margin)`); a
    /// renewed one is restamped.
    CarryUnproven,
    /// Every grant of a delegation move carried, renewed ones too.
    CarryAll,
    /// Naive: carried with no margin at the receipt (`now + remaining`).
    CarryNoMargin,
    /// Naive: the sender's `until` kept as is (another clock's absolute).
    KeepAbsolute,
}

/// Who owns `X`'s lock table (the replicated delegation table).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Owner {
    Root,
    Delegate(u8),
    /// A graceful recall in flight: nobody answers until it lands.
    Recalling(u8),
}

#[derive(Clone, Debug)]
pub struct LockModel {
    pub scripts: Vec<Vec<Op>>,
    /// A node stops I/O when its grant is no longer honoured.
    pub fencing: bool,
    /// F1 (`cst-load-review` §2): an `Io` is admitted (`Start`, fenced as
    /// above) and its effect lands at the owner later, at `Land` — a
    /// write that passed its fencing-token check and then waited for the
    /// store's writer lock behind a slow writer. `false`: atomic, as
    /// before.
    pub delayed_io: bool,
    /// F1: the owner checks the write's token where it lands
    /// (`LockTables::check_tag_at_write`): it lands only while the grant
    /// is live in the owner's table, and is refused (`EIO`) otherwise.
    /// `false` is the code before: checked only at admission, it lands
    /// whenever its turn comes.
    pub token_check_at_write: bool,
    /// Grants are capped by the owner's own authority.
    pub cap_by_lease: bool,
    /// A fast takeover's successor applies the grace period.
    pub grace: bool,
    /// A `fast` holder answers only within `takeover_window` of a probe.
    pub probe_freshness: bool,
    /// Plan 41 L0: `probe_freshness` holds for *renewals* too (a node's
    /// `Renew`, its own included, answered by a fast root). `false` is
    /// the code before the fix: `lock_renew_one` checked only that the
    /// lease was usable, so a deposed root that had not probed renewed
    /// grants (its own and its peers') past its successor's grace, while
    /// new grants kept the probe (`lock_serve`'s `strict_answer_allowed`).
    pub renew_probe_freshness: bool,
    /// A node renews at the owner that last answered it (`Ok` to a lock
    /// request or a renewal), as the code routes by `lease.cached_holder`;
    /// a `NotOwner` answer clears it and the node renews at the register's
    /// holder. `false`: renewals go where `owner_for` says (the register).
    pub cached_owner: bool,
    /// The root mirrors its table to the backup (asynchronously).
    pub replicate: bool,
    /// A delegation move carries the table.
    pub move_state: bool,
    /// The table rides the delegate's first granting renewal *reply*
    /// (`Msg::Handoff`), as in the code: the delegate serves from its
    /// delivery, the generation's recall can overtake it (a delegate
    /// that answered the recall drops what arrives for the generation),
    /// and it can be lost (the delegate renews again). `false`: the move
    /// is atomic (the delegate serves at once with the table).
    pub handoff_in_flight: bool,
    /// The root keeps a copy of what it handed a generation, and a
    /// generation that ends without handing a grant back leaves that copy
    /// reinstated in the root's table (with the root's own `until`).
    pub reinstate_handed: bool,
    /// Every granting renewal re-sends the live copies; the delegate
    /// installs each id once, never over a grant of the same node.
    pub resend_handoff: bool,
    /// A copy is reinstated (or installed from a re-send) only into a
    /// table with no conflicting grant: one there is newer, and the copy
    /// had left. `false` revives released copies next to them (the sim's
    /// seed 196004 against a first version of the fix).
    pub copies_check_conflicts: bool,
    /// Delegation renewals (`DelegRenewal`) the root may answer.
    pub max_deleg_renews: u8,
    /// The root may *release* its lease with grants live (a graceful
    /// shutdown), and any node take it over at once: the successor's
    /// table is empty and under a grace (`lock_on_released_takeover`).
    pub released_takeover: bool,
    /// A delegation carries what is left of the root's grace to its
    /// delegate (`DelegRenewed::lock_grace_ms`); `false`: the grace stays
    /// at the root, and a subtree delegated inside it starts free.
    pub grace_follows_delegation: bool,
    /// The design before `reinstate_handed` (M14's follow-up to sim seed
    /// 196252): a generation that was sent a handoff ends with a grace
    /// on the subtree *at the root* — which the subtree's next delegate
    /// never learns of.
    pub handoff_grace: bool,
    pub seq_margin: i16,
    pub node_margin: i16,
    pub lease_margin: i16,
    pub lease_ttl: i16,
    pub lock_ttl: i16,
    pub deleg_ttl: i16,
    pub takeover_window: i16,
    /// `D`.
    pub max_offset: i16,
    pub init_offsets: Option<Vec<i16>>,
    pub max_jumps: u8,
    pub max_drops: u8,
    pub max_tick: u8,
    pub max_epoch: u8,
    pub max_renews: u8,
    pub max_moves: u8,
    pub initial_holder: u8,
    /// The node that may take the lease over before it expires (a sealed
    /// backup / any peer under `ack=s3`), or `NONE`.
    pub backup: u8,
    /// A TTL takeover is allowed (by any node with a lock to take).
    pub ttl_takeover: bool,
    /// The node that may be delegated `X`'s subtree, or `NONE`.
    pub delegate: u8,
    /// The root may end an unanswered recall by the delegation's TTL.
    pub recall_by_ttl: bool,
    /// The root may renew its lease.
    pub allow_renew: bool,
    // ---- plan 43 C7-F F-a ----
    /// The backup's grace after a fast takeover is capped by what the old
    /// root's beats say of its lease.
    pub beat_cap: bool,
    /// The naive cap: `X` is only what the beats named. Must violate.
    pub beat_cap_from_named_expiry: bool,
    /// How a moved grant is stamped at its receiver.
    pub move_stamp: MoveStamp,
    // ---- plan 43 C7a: rate and the honour/wait/wall split (see `clk`) ----
    /// A node's oscillator gains or loses `rate[i]` ticks every
    /// `rate_period` real ticks (`rate[i]` in `[-max_rate, max_rate]`,
    /// chosen at start; every combination when `explore_rates`). 0: no
    /// rate error.
    pub rate_period: i16,
    pub max_rate: i16,
    pub explore_rates: bool,
    pub init_rates: Option<Vec<i16>>,
    /// The design's rate budget, in ticks per `rate_period` (the code's
    /// rho): the wait reading runs slow, and the honour reading fast, by it.
    pub rate_budget: i16,
    /// Plan 43 C7-H1's split: a holder judges its rights on its honour
    /// reading (its lease, its grants, its delegation), an owner its table,
    /// outwaits and graces on its wait reading, cross-node values on the
    /// wall reading. `false`: every check on the wall reading (the design
    /// before C7-H1).
    pub clock_split: bool,
    /// An undisciplined host: the wall follows the oscillator too.
    pub wall_follows_rate: bool,
    /// Which node steps, and which way (plan 43 C7a): `Jump` is offered only
    /// for `step_node` (`None`: any node) and only backwards (`step_dir <
    /// 0`) or forwards (`step_dir > 0`) of the node's present offset (`0`:
    /// either).
    pub step_node: Option<u8>,
    pub step_dir: i8,
    /// The span filter of the beat cap: only beats sent at most this many
    /// ticks before the end `X` the cap counts to are used. `None`: no
    /// filter.
    pub beat_span: Option<i16>,
    // ---- plan 43 C7b ----
    /// How a TTL claimant decides the register's lease has run out
    /// ([`crate::clk::ClaimRule`]): its wall reading against the holder's
    /// wall expiry, or one TTL of its own wait reading from its first read of
    /// the register's current renewal key. Under `Observed` a takeover is a
    /// fast one only by the permit (the backup).
    pub claim_rule: crate::clk::ClaimRule,
    // ---- plan 43 C7-F F-c ----
    /// A holder whose grant lapsed asks for it back (`LateRenew`, at most
    /// `max_late` times) and the owner admits it where it can prove
    /// nothing conflicting was granted since: a `settled` record in its
    /// table, or a memory of one (`lapsed`), superseded by every
    /// conflicting grant; the old root's last snapshot (`FinalMirror`)
    /// makes its table the successor's. See "Plan 43 C7-F F-c" above.
    pub late_reclaim: bool,
    pub max_late: u8,
    /// Naive (a): a late renewal of a grant the owner does not know is
    /// answered by the grace's reclaim. Must violate (the counterexample
    /// recorded before F-c).
    pub late_admit_unknown: bool,
    /// Naive (b): a successor trusts a mirror that is not the old root's
    /// final one (its records' `settled` and its lapsed memory as sent).
    /// Must violate.
    pub late_admit_nonfinal: bool,
    /// Naive (c): the lapsed memory is not superseded by a conflicting
    /// grant. Must violate.
    pub late_lapsed_unsuperseded: bool,
    // ---- plan 43 C7-F F-a0: the lease's mark ----
    /// Each holder's backup, by node (the one that may take it over fast
    /// and receives its table's mirror), `NONE` for none; empty: `backup`
    /// for every holder (a node is never its own). A double seal needs a
    /// backup per holder.
    pub backup_of: Vec<u8>,
    /// A takeover that waits out its predecessor's grants (a fast one of a
    /// marked lease; a released one, by another node) writes its register
    /// marked, so its own successor waits too (`acquire_cas`'s
    /// `inherits_duty`). Off, a tenure sealed inside its floor before it
    /// granted leaves its successor no floor.
    pub inherit_mark: bool,
    /// A release marks the register exactly when its tenure leaves
    /// something behind (a grant record, a grace, copies of what it
    /// handed): `issue_release`. Off, a release never marks.
    pub release_mark_duty: bool,
    /// A tenure that is sealable and stands on a duty no inherited mark
    /// covers says so from the lease write that makes it sealable (L3: the
    /// claim under `ack=s3`, else the reconfiguration that lists its first
    /// backup). Modelled for the one such duty here: the floor a node
    /// waits out when it re-claims its own released lease
    /// (`lock_quarantine_dropped_tenure`; here the backup is there from
    /// the start, so the sealable write is the re-claim). Off, the lease is
    /// unmarked until the tenure grants, and its successor arms no floor.
    pub mark_at_sealable: bool,
    // ---- plan 41 L2: the renewal lane ----
    /// The most core stalls (`Stall`) in a run.
    pub max_stalls: u8,
    /// The renewal lane (`LaneRenewOwn`) exists. The design has it (the
    /// lane tests set it); off by default so that every other configuration
    /// keeps its state space (the lane adds a transition wherever an own
    /// grant is due).
    pub lane: bool,
    /// Non-vacuity: the lane ignores the freshness rule of a fast tenure.
    pub lane_ignores_freshness: bool,
    /// Non-vacuity: the lane ignores the cap (the lease's usable end).
    pub lane_ignores_cap: bool,
    /// Non-vacuity: a release does not clear the lane's certificate.
    pub lane_keeps_cert_after_release: bool,
    /// Non-vacuity: the lane extends (or re-creates) a record that has
    /// expired at its owner.
    pub lane_extends_expired_records: bool,
    /// The initial holder has granted before: its lease is marked. (The
    /// default is an unmarked lease, as a new tenure's: a deposed root that
    /// never granted is fenced by its first mark CAS, so a counterexample
    /// that rests on a deposed root's late grant needs this.)
    pub marked_start: bool,
}

impl LockModel {
    /// The design: fencing, the cap, the grace, state moves.
    pub fn design(scripts: Vec<Vec<Op>>) -> Self {
        LockModel {
            scripts,
            fencing: true,
            delayed_io: false,
            token_check_at_write: true,
            cap_by_lease: true,
            grace: true,
            probe_freshness: true,
            renew_probe_freshness: true,
            cached_owner: false,
            replicate: true,
            move_state: true,
            handoff_in_flight: true,
            reinstate_handed: true,
            resend_handoff: true,
            copies_check_conflicts: true,
            max_deleg_renews: 1,
            handoff_grace: false,
            released_takeover: false,
            grace_follows_delegation: true,
            seq_margin: 1,
            node_margin: 1,
            lease_margin: 1,
            lease_ttl: 8,
            lock_ttl: 3,
            deleg_ttl: 4,
            takeover_window: 1,
            max_offset: 0,
            init_offsets: None,
            max_jumps: 0,
            max_drops: 1,
            max_tick: 8,
            max_epoch: 1,
            max_renews: 1,
            max_moves: 0,
            initial_holder: 0,
            backup: NONE,
            ttl_takeover: false,
            delegate: NONE,
            recall_by_ttl: false,
            allow_renew: false,
            beat_cap: false,
            beat_cap_from_named_expiry: false,
            move_stamp: MoveStamp::Restamp,
            rate_period: 0,
            max_rate: 0,
            explore_rates: false,
            init_rates: None,
            rate_budget: 0,
            clock_split: false,
            wall_follows_rate: false,
            step_node: None,
            step_dir: 0,
            beat_span: None,
            claim_rule: crate::clk::ClaimRule::Wall,
            late_reclaim: false,
            max_late: 1,
            late_admit_unknown: false,
            late_admit_nonfinal: false,
            late_lapsed_unsuperseded: false,
            backup_of: Vec::new(),
            inherit_mark: true,
            release_mark_duty: true,
            mark_at_sealable: true,
            marked_start: false,
            max_stalls: 0,
            lane: false,
            lane_ignores_freshness: false,
            lane_ignores_cap: false,
            lane_keeps_cert_after_release: false,
            lane_extends_expired_records: false,
        }
    }

    /// Whether a root `h` answers within a window of a probe and, from the
    /// mark, only once its lease says so: every root when one `backup` is
    /// configured (as before `backup_of`), else those with a backup of
    /// their own.
    fn fast_root(&self, h: usize) -> bool {
        if self.backup_of.is_empty() {
            self.backup != NONE
        } else {
            self.backup_for(h) != NONE
        }
    }

    /// Holder `h`'s backup, or `NONE`.
    fn backup_for(&self, h: usize) -> u8 {
        let b = self.backup_of.get(h).copied().unwrap_or(self.backup);
        if b as usize == h {
            NONE
        } else {
            b
        }
    }

    /// Whether a grant that changes owner travels with what is left of
    /// its record (else it is restamped).
    fn carries(&self, g: &Grant) -> bool {
        match self.move_stamp {
            MoveStamp::Restamp => false,
            MoveStamp::CarryUnproven => !g.proven,
            MoveStamp::CarryAll | MoveStamp::CarryNoMargin | MoveStamp::KeepAbsolute => true,
        }
    }

    /// The table's grants are marked when renewed (`proven`) and when
    /// carried only under a carrying rule (the restamp's state space is
    /// unchanged).
    fn marks(&self) -> bool {
        self.move_stamp != MoveStamp::Restamp
    }

    fn n(&self) -> usize {
        self.scripts.len()
    }

    fn spec(&self) -> crate::clk::ClockSpec {
        crate::clk::ClockSpec {
            rate_period: self.rate_period,
            rate_budget: self.rate_budget,
            clock_split: self.clock_split,
            wall_follows_rate: self.wall_follows_rate,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Reg {
    pub holder: u8,
    pub epoch: u8,
    /// The lease's end on the writer's wall clock (what a claimant compares
    /// its own wall reading with).
    pub expires: i16,
    /// Plan 43 C7a: the same end on the holder's wait clock (the lease
    /// body's `holder_wait_ms`: what the beat cap counts to).
    pub expires_w: i16,
    /// The holder released it (a graceful shutdown): any node may take
    /// it over at once.
    pub released: bool,
    /// Plan 43 C7-F F-a0: the lease says its tenure granted, or leaves
    /// something to wait out (`Lease::granted_delegations`): a successor
    /// arms its grace (a fast takeover) or waits out the released tenure's
    /// grants only for a lease so marked. Set by a grant at the root.
    pub marked: bool,
}

/// Owner side: a node's grant on `X`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Grant {
    pub node: u8,
    pub mode: Mode,
    /// Live until the owner's clock reaches this.
    pub until: i16,
    pub id: u8,
    pub recalled: bool,
    /// Renewed (or reclaimed) since it was made: its holder used it
    /// (marked only under a carrying `move_stamp`).
    pub proven: bool,
    /// Its record was carried, not restamped, at a move (ghost; marked
    /// only under a carrying `move_stamp`).
    pub carried: bool,
    /// Plan 43 C7-F F-c (`late_reclaim`; else always `false`): no grant
    /// conflicting with it was issued anywhere since it was issued, as
    /// long as it (or its lapsed memory) stays in this table. A mint is
    /// settled; a reclaim in a grace, a reinstated copy and a non-final
    /// mirror's record are not; a move keeps what it was.
    pub settled: bool,
}

/// Owner side: a blocking request waiting for recalls.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Park {
    pub node: u8,
    pub mode: Mode,
    pub sent: i16,
    /// The owner's clock when the request arrived: a parked request is
    /// granted live from here, not from when it is served (the code's
    /// `Waiter::recv` — a requester killed while parked then costs one
    /// window from its last message, not from the push).
    pub recv: i16,
}

/// Node side: the grant it holds (cached across local unlocks).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Cache {
    pub mode: Mode,
    pub until: i16,
    /// Renew from here (`sent + ttl/2`, as the code does).
    pub renew_at: i16,
    pub id: u8,
    pub recalled: bool,
    /// Resumed by a late renewal after its window ended (ghost).
    pub late: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NodeOp {
    Idle,
    /// `delayed_io`: an admitted `Io` under grant `id` in `mode`, waiting
    /// to land (`Action::Land`).
    Writing {
        id: u8,
        mode: Mode,
    },
    /// A lock request in flight (or waiting to be (re)sent).
    Locking {
        mode: Mode,
        sent: i16,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Node {
    /// `(epoch, the lease's end on this node's honour clock, on its wait
    /// clock)`; with no split the one end of the one clock.
    pub lease: Option<(u8, i16, i16)>,
    pub pc: u8,
    pub op: NodeOp,
    // ---- application / node side ----
    pub cache: Option<Cache>,
    /// The application's lock under the cache.
    pub held: Option<Mode>,
    pub renews: u8,
    /// The owner that last answered this node `Ok` (`cached_owner`;
    /// always `NONE` without it).
    pub cached: u8,
    /// Recalls of grants this node does not hold (yet): a recall can
    /// overtake the reply carrying the grant it recalls. The reply then
    /// installs the grant already recalled — the application gets its
    /// turn and the node releases at its unlock. Answering `Released`
    /// instead would let the owner grant the waiter, whose grant the
    /// re-sent request would recall before *its* reply lands: a livelock
    /// the checker found (see `tests/locks.rs`).
    pub pending_recalls: Vec<u8>,
    // ---- owner side (root or delegate) ----
    pub table: Vec<Grant>,
    pub parks: Vec<Park>,
    /// Grace: no new grant while the clock is below this.
    pub floor: Option<i16>,
    pub last_probe: i16,
    /// Delegate side: the delegation is honoured below this.
    pub dtenure: Option<i16>,
    /// Root side: the delegation it granted is live below this.
    pub dgen: Option<i16>,
    /// Delegate side: the generation it serves (from the delegation
    /// record; `None` once it answered a recall or was outwaited).
    pub dmine: Option<u8>,
    /// Root side: its copies of what it handed the current generation.
    pub handed: Vec<Grant>,
    /// Root side: a non-empty handoff was sent to the current generation.
    pub handoff_sent: bool,
    /// Delegate side: the moved ids it installed (each once).
    pub moved_seen: Vec<u8>,
    /// Backup side: the mirrored table and its version.
    pub mirror: Mirrored,
    /// Root side: the mirror version counter.
    pub mirror_ver: u8,
    /// This node's own view of its lease's mark (it wrote it, or read it at
    /// its claim): a root with it answers without a CAS
    /// ([`State::root_may_answer`]).
    pub marked: bool,
    /// The end of the grants this node's tenure dropped when it released
    /// (0: none): what it waits out if it re-claims its own released lease
    /// (`lock_quarantine_dropped_tenure`).
    pub dropped: i16,
    /// Backup side (`beat_cap`): what it heard of one root's beats
    /// `(holder, epoch, lag, named, guard)`: the smallest arrival minus
    /// send, the highest expiry and guard named (0: none).
    pub heard: Option<(u8, u8, i16, i16, i16)>,
    // ---- plan 43 C7-F F-c ----
    /// Owner side: settled records that expired here and that nothing
    /// conflicting has superseded since (the memory of a lapsed grant).
    pub lapsed: Vec<Grant>,
    /// Old root side: the lease `(holder, epoch, expires)` whose final
    /// mirror was sent; while it is the lease held, nothing is added.
    pub final_for: Option<Key>,
    /// Holder side: late renewals sent.
    pub late: u8,
    /// Owner side: the table came from a final mirror (ghost).
    pub from_final: bool,
    // ---- plan 41 L2 ----
    /// The node's authority core is stuck in a step.
    pub stalled: bool,
    /// What the core published for the lane (`State::lane_cert`).
    pub cert: Option<Cert>,
}

/// The renewal lane's certificate: what the core vouched for before it
/// stuck (the code's `LeaseView` lane fields, `Core::lock_lane_view`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Cert {
    pub epoch: u8,
    /// The lease's usable end as an honour instant (`expires − lease_margin`).
    pub cap: i16,
    /// The send of the last probe that proved the tenure live (honour).
    pub fresh_from: i16,
    /// The tenure may be taken over before its lease expires.
    pub fast: bool,
}

/// A lease body's identity as the code compares it: `(holder, epoch,
/// expires_w)` — the lease's end on the holder's wait clock (`Reg::expires_w`,
/// the third of `Node::lease`) — stands for `(holder_clock, holder_wait_ms,
/// epoch)`.
pub type Key = (u8, u8, i16);

/// What a backup holds of the root's table.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Mirrored {
    pub ver: u8,
    pub table: Vec<Grant>,
    /// The old root's lapsed memory and expired records (final only).
    pub lapsed: Vec<Grant>,
    /// The lease whose last snapshot this is, if it is.
    pub final_for: Option<Key>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Msg {
    LockReq {
        from: u8,
        to: u8,
        mode: Mode,
        sent: i16,
    },
    /// `ok`: `(id, ttl)`; `None`: not the owner (retry). `from`: the
    /// answering owner under `cached_owner`, else `NONE`.
    LockReply {
        to: u8,
        from: u8,
        sent: i16,
        ok: Option<(u8, Mode, i16)>,
    },
    Recall {
        to: u8,
        from: u8,
        id: u8,
    },
    Released {
        to: u8,
        from: u8,
        id: u8,
    },
    Renew {
        from: u8,
        to: u8,
        id: u8,
        mode: Mode,
        sent: i16,
        /// Plan 43 C7-F F-c: sent for a grant whose window ended.
        late: bool,
    },
    RenewAck {
        to: u8,
        /// As `LockReply::from`.
        from: u8,
        id: u8,
        sent: i16,
        outcome: RenewOutcome,
    },
    /// Root → backup: the table as of version `ver`, of the tenure at
    /// `epoch` (the code keys a mirror by the epoch it backs).
    Mirror {
        to: u8,
        ver: u8,
        epoch: u8,
        table: Vec<Grant>,
        lapsed: Vec<Grant>,
        final_for: Option<Key>,
    },
    /// Root → delegate: a granting renewal reply of generation `gen`,
    /// carrying the moved table (`first`: the first one of the
    /// generation). `sent`: the delegate's clock when it asked.
    Handoff {
        to: u8,
        gen: u8,
        sent: i16,
        first: bool,
        table: Vec<Grant>,
        /// What is left of the root's grace (0: none).
        grace: i16,
        /// What is left of each carried grant's record at the send, by
        /// id (`move_stamp`; `KeepAbsolute`: the sender's `until`).
        carry: Vec<(u8, i16)>,
    },
    DelegRecall {
        to: u8,
    },
    DelegRecalled {
        to: u8,
        table: Vec<Grant>,
        /// As `Handoff::carry`.
        carry: Vec<(u8, i16)>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RenewOutcome {
    /// `(ttl, recalled)`: the heartbeat repairs a lost recall.
    Ok(i16, bool),
    Lost,
    NotOwner,
}

pub const SAW_LOCAL_RELOCK: u32 = 1;
pub const SAW_RECALL_RELEASED: u32 = 2;
pub const SAW_RECALL_EXPIRED: u32 = 4;
pub const SAW_RECLAIM: u32 = 8;
pub const SAW_MOVE: u32 = 16;
pub const SAW_FAST_TAKEOVER: u32 = 32;
pub const SAW_TTL_TAKEOVER: u32 = 64;
pub const SAW_FENCED: u32 = 128;
pub const SAW_RECALL_BY_TTL: u32 = 256;
pub const SAW_MIRROR_USED: u32 = 512;
pub const SAW_REINSTATED: u32 = 1024;
pub const SAW_RESENT: u32 = 2048;
pub const SAW_RELEASED_TAKEOVER: u32 = 4096;
pub const SAW_GRACE_INHERITED: u32 = 8192;
pub const SAW_GRACE_CAPPED: u32 = 16384;
/// A grant's record was carried at a move, shorter than a restamp.
pub const SAW_CARRIED: u32 = 1 << 15;
/// Carried while its holder had not installed it (unused).
pub const SAW_CARRIED_UNUSED: u32 = 1 << 16;
/// Carried while its holder held it (used).
pub const SAW_CARRIED_USED: u32 = 1 << 17;
/// Carried with a renewal of it, or its answer, in flight.
pub const SAW_CARRIED_RENEWING: u32 = 1 << 18;
/// Carried with a recall of it in flight.
pub const SAW_CARRIED_RECALLING: u32 = 1 << 19;
/// A carried record outwaited at its receiver.
pub const SAW_CARRIED_OUTWAITED: u32 = 1 << 20;
/// Carried over two moves (the sim's seed 15: delegate → root → delegate).
pub const SAW_CARRIED_TWICE: u32 = 1 << 21;
/// A late renewal admitted.
pub const SAW_LATE_ADMITTED: u32 = 1 << 22;
/// ... from the lapsed memory (the record had been dropped).
pub const SAW_LATE_FROM_LAPSED: u32 = 1 << 23;
/// An old root's final mirror sent.
pub const SAW_FINAL_SENT: u32 = 1 << 24;
/// A successor installed a final mirror.
pub const SAW_FINAL_INSTALLED: u32 = 1 << 25;
/// I/O performed under a grant resumed by a late renewal.
pub const SAW_LATE_IO: u32 = 1 << 26;
/// A late renewal admitted by a successor from a final mirror.
pub const SAW_LATE_AT_SUCCESSOR: u32 = 1 << 27;
/// A late renewal refused (`Lost`).
pub const SAW_LATE_REFUSED: u32 = 1 << 28;
/// Plan 41 L2: the lane renewed a node's own grant.
pub const SAW_LANE_RENEWED: u32 = 1 << 29;
/// ... while that node's core was stuck.
pub const SAW_LANE_RENEWED_STALLED: u32 = 1 << 30;

/// A beat the backup heard: `(holder, epoch, sent, lag)`.
pub type BeatLag = (u8, u8, i16, i16);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    pub t: u8,
    /// Each node's clock (plan 43 C7a: wall offset, initial offset, rate,
    /// honour jump).
    pub clk: Vec<crate::clk::Clk>,
    pub jumps: u8,
    pub drops: u8,
    pub reg: Reg,
    pub owner: Owner,
    pub moves: u8,
    /// The delegation generation counter.
    pub gen: u8,
    pub deleg_renews: u8,
    pub nodes: Vec<Node>,
    pub net: Vec<Msg>,
    /// Plan 41 L2: core stalls so far.
    pub stalls: u8,
    pub next_id: u8,
    /// Ghost: every grant ever issued, `(id, node, mode)`.
    pub issued: Vec<(u8, u8, Mode)>,
    /// `(node, its grant id, the conflicting later grant id)`.
    pub violation: Option<(u8, u8, u8)>,
    pub saw: u32,
    /// Plan 43 C7a (`beat_span`): the beats the backup heard, `(holder,
    /// epoch, sent, lag)`, on the Pareto frontier (a later beat with a lag
    /// at most an earlier one's leaves the earlier one out: it is in every
    /// window the earlier one is). Empty without a span.
    pub beat_lags: Vec<BeatLag>,
    /// Plan 43 C7b (`ClaimRule::Observed`): each node's first read of the
    /// register's current renewal key (all `None` under `Wall`).
    pub seen: Vec<crate::clk::Seen>,
}

impl Reg {
    /// The renewal key (`ClaimRule::Observed`).
    pub fn key(&self) -> crate::clk::RegKey {
        (self.holder, self.epoch, self.expires_w, self.released)
    }
}

impl State {
    fn wall(&self, cfg: &LockModel, i: usize) -> i16 {
        cfg.spec().wall(self.t, &self.clk[i])
    }

    /// A holder's rights (its lease, its grants, its delegation) are judged
    /// on this reading.
    fn honour(&self, cfg: &LockModel, i: usize) -> i16 {
        cfg.spec().honour(self.t, &self.clk[i])
    }

    /// An owner's table and outwaits, its graces and the liveness timers are
    /// on this one.
    fn wait(&self, cfg: &LockModel, i: usize) -> i16 {
        cfg.spec().wait(self.t, &self.clk[i])
    }

    fn usable_root(&self, cfg: &LockModel, i: usize) -> bool {
        let Some((epoch, expires_h, _)) = self.nodes[i].lease else {
            return false;
        };
        self.honour(cfg, i) < expires_h - cfg.lease_margin
            && self.reg.holder == i as u8
            && self.reg.epoch == epoch
    }

    /// Node `i` believes it holds a usable root lease (its own honour
    /// clock, no look at the register: a lock grant is not a log append, so
    /// nothing but the lease discipline and the probe fences a deposed
    /// root).
    fn believes_root(&self, cfg: &LockModel, i: usize) -> bool {
        let Some((_, expires_h, _)) = self.nodes[i].lease else {
            return false;
        };
        self.honour(cfg, i) < expires_h - cfg.lease_margin
    }

    /// The usable end of node `i`'s authority over `X`'s table, in its
    /// clock, if it believes it is the owner now.
    fn owner_until(&self, cfg: &LockModel, i: usize) -> Option<i16> {
        self.owner_until_for(cfg, i, false)
    }

    /// As `owner_until`, for a renewal (`renewal`) or a new grant: the
    /// probe clause applies to renewals only under
    /// `renew_probe_freshness` (plan 41 L0).
    fn owner_until_for(&self, cfg: &LockModel, i: usize, renewal: bool) -> Option<i16> {
        match self.owner {
            Owner::Root => {
                if !self.believes_root(cfg, i) || self.final_sent(cfg, i) {
                    return None;
                }
                if cfg.fast_root(i)
                    && cfg.probe_freshness
                    && (!renewal || cfg.renew_probe_freshness)
                    && self.honour(cfg, i) - self.nodes[i].last_probe >= cfg.takeover_window
                {
                    return None;
                }
                let (_, expires_h, _) = self.nodes[i].lease?;
                Some(expires_h - cfg.lease_margin)
            }
            Owner::Delegate(d) if d as usize == i => {
                let until = self.nodes[i].dtenure?;
                (self.honour(cfg, i) < until).then_some(until)
            }
            _ => None,
        }
    }

    fn current_owner(&self) -> u8 {
        match self.owner {
            Owner::Root => self.reg.holder,
            Owner::Delegate(d) => d,
            Owner::Recalling(_) => NONE,
        }
    }

    /// Where node `i` sends lock traffic: a node that believes itself
    /// the root asks itself (it learns of a deposition only by probing);
    /// any other node reads the register (an S3 GET) and the delegation
    /// table.
    fn owner_for(&self, cfg: &LockModel, i: usize) -> u8 {
        if self.owner == Owner::Root && self.believes_root(cfg, i) {
            return i as u8;
        }
        self.current_owner()
    }

    /// Where node `i` renews: as `owner_for`, except that under
    /// `cached_owner` a node that is not the root renews at the owner
    /// that last answered it, while it has one.
    fn renew_target(&self, cfg: &LockModel, i: usize) -> u8 {
        if self.owner == Owner::Root && self.believes_root(cfg, i) {
            return i as u8;
        }
        if cfg.cached_owner && self.nodes[i].cached != NONE {
            return self.nodes[i].cached;
        }
        self.current_owner()
    }

    fn send(&mut self, m: Msg) {
        self.net.push(m);
        self.net.sort();
    }

    fn fresh_id(&mut self) -> u8 {
        self.next_id += 1;
        self.next_id
    }

    fn finish_op(&mut self, i: usize) {
        self.nodes[i].pc += 1;
        self.nodes[i].op = NodeOp::Idle;
    }

    fn honoured(&self, cfg: &LockModel, i: usize) -> Option<Cache> {
        let c = self.nodes[i].cache?;
        (self.honour(cfg, i) < c.until).then_some(c)
    }

    /// The identity of the lease node `i` holds, as `final_for` names it.
    fn lease_key(&self, i: usize) -> Option<Key> {
        self.nodes[i].lease.map(|(e, _, w)| (i as u8, e, w))
    }

    /// Plan 43 C7-F F-c: node `i` sent its final mirror for the lease it
    /// still holds: it adds nothing under it (enforced, not derived).
    fn final_sent(&self, cfg: &LockModel, i: usize) -> bool {
        cfg.late_reclaim
            && self.nodes[i].final_for.is_some()
            && self.nodes[i].final_for == self.lease_key(i)
    }

    fn mirror_push(&mut self, cfg: &LockModel, h: usize) {
        let to = cfg.backup_for(h);
        if to == NONE || !cfg.replicate {
            return;
        }
        // After the final one the backup holds the last word: a later
        // (removal-only) push would replace it by a non-final snapshot.
        if self.final_sent(cfg, h) {
            return;
        }
        // The mirror is of the tenure at the epoch its root believes it
        // holds (a deposed root's goes stale at the backup).
        let Some((epoch, _, _)) = self.nodes[h].lease else {
            return;
        };
        self.nodes[h].mirror_ver = self.nodes[h].mirror_ver.wrapping_add(1);
        let ver = self.nodes[h].mirror_ver;
        let table = self.nodes[h].table.clone();
        self.send(Msg::Mirror {
            to,
            ver,
            epoch,
            table,
            lapsed: Vec::new(),
            final_for: None,
        });
    }

    /// Owner `h` forgets its expired records, the settled ones into the
    /// lapsed memory (`LockTables::drop_expired`).
    fn drop_expired(&mut self, cfg: &LockModel, h: usize) {
        let now = self.wait(cfg, h);
        let table = std::mem::take(&mut self.nodes[h].table);
        let (live, dead): (Vec<Grant>, Vec<Grant>) = table.into_iter().partition(|g| g.until > now);
        self.nodes[h].table = live;
        if cfg.late_reclaim {
            for g in dead {
                if g.settled {
                    self.remember(h, g);
                }
            }
        }
    }

    fn remember(&mut self, h: usize, g: Grant) {
        self.nodes[h].lapsed.retain(|e| e.id != g.id);
        self.nodes[h].lapsed.push(g);
        self.nodes[h].lapsed.sort();
    }

    /// A record of `node` in `mode` enters `h`'s table (any way): the
    /// lapsed memories it could let another node act against, and any of
    /// the same node, are superseded (`LockTables::supersede`).
    fn supersede(&mut self, cfg: &LockModel, h: usize, node: u8, mode: Mode) {
        if !cfg.late_reclaim || cfg.late_lapsed_unsuperseded {
            return;
        }
        self.nodes[h]
            .lapsed
            .retain(|e| e.node != node && !e.mode.conflicts(mode));
    }

    /// Plan 43 C7-F F-a0: before a root that a backup may take over early
    /// answers anything (a grant, a recall that serves one, a renewal, a
    /// reclaim), its lease says so (`ensure_granting_marked`, `renew_kick`):
    /// one CAS on the register, which lands only if this root still holds
    /// the lease. A root that finds it replaced is deposed, and answers
    /// nothing. `false`: it answers nothing now. (A deposed root whose own
    /// view of its lease is already marked answers without a CAS, within
    /// the probe window: the successor's grace covers it.)
    fn root_may_answer(&mut self, cfg: &LockModel, h: usize) -> bool {
        if self.owner != Owner::Root || !cfg.fast_root(h) || self.nodes[h].marked {
            return true;
        }
        let Some((mine, _, _)) = self.nodes[h].lease else {
            return false;
        };
        if self.reg.holder as usize == h && self.reg.epoch == mine && !self.reg.released {
            self.reg.marked = true;
            self.nodes[h].marked = true;
            true
        } else {
            self.nodes[h].lease = None;
            self.nodes[h].dgen = None;
            self.depose_owner(h);
            false
        }
    }

    /// Issue a grant at owner `h` to `node`, live from `base` (the
    /// request's arrival; never later than now).
    fn grant(
        &mut self,
        cfg: &LockModel,
        h: usize,
        node: u8,
        mode: Mode,
        ttl: i16,
        base: i16,
    ) -> u8 {
        // The table is the owner's wait clock's (`base` is a wait stamp of
        // the request's arrival).
        let now = self.wait(cfg, h);
        let id = self.fresh_id();
        self.nodes[h].table.retain(|g| g.node != node);
        self.nodes[h].table.push(Grant {
            node,
            mode,
            until: base.min(now) + ttl + cfg.seq_margin,
            id,
            recalled: false,
            proven: false,
            carried: false,
            // A mint: every predecessor grant was issued before it (no
            // grace or floor holds the inode here).
            settled: cfg.late_reclaim,
        });
        self.nodes[h].table.sort();
        self.supersede(cfg, h, node, mode);
        self.issued.push((id, node, mode));
        self.mirror_push(cfg, h);
        id
    }

    fn ttl_at(&self, cfg: &LockModel, h: usize, until: i16) -> i16 {
        let mut ttl = cfg.lock_ttl;
        if cfg.cap_by_lease {
            // `until` is the end of the owner's authority on its honour
            // clock (its lease, its delegation).
            ttl = ttl.min(until - self.honour(cfg, h));
        }
        ttl
    }

    /// Try to grant `mode` to `node` at `h`; else recall the conflicting
    /// grants and return `false`.
    fn try_grant(
        &mut self,
        cfg: &LockModel,
        h: usize,
        node: u8,
        mode: Mode,
        sent: i16,
        base: i16,
    ) -> bool {
        let now = self.wait(cfg, h);
        self.drop_expired(cfg, h);
        if self.nodes[h].floor.is_some_and(|f| now < f) {
            return false;
        }
        let Some(until) = self.owner_until(cfg, h) else {
            return false;
        };
        if !self.root_may_answer(cfg, h) {
            return false;
        }
        // A recalled grant of the requester's own: nothing until it is
        // released (the code's rule; re-affirming it lets the release
        // drop a grant with locks under it).
        if self.nodes[h]
            .table
            .iter()
            .any(|g| g.node == node && g.recalled)
        {
            return false;
        }
        let conflicting: Vec<Grant> = self.nodes[h]
            .table
            .iter()
            .filter(|g| g.node != node && g.mode.conflicts(mode))
            .copied()
            .collect();
        if conflicting.is_empty() {
            let ttl = self.ttl_at(cfg, h, until);
            if ttl <= 0 {
                return false;
            }
            let id = self.grant(cfg, h, node, mode, ttl, base);
            self.send(Msg::LockReply {
                to: node,
                from: if cfg.cached_owner { h as u8 } else { NONE },
                sent,
                ok: Some((id, mode, ttl)),
            });
            return true;
        }
        for g in conflicting {
            if !g.recalled {
                self.send(Msg::Recall {
                    to: g.node,
                    from: h as u8,
                    id: g.id,
                });
                for e in self.nodes[h].table.iter_mut() {
                    if e.id == g.id {
                        e.recalled = true;
                    }
                }
            }
        }
        false
    }

    /// A grant left the table: serve the parks in order.
    fn grant_done(&mut self, cfg: &LockModel, h: usize, id: u8) {
        self.nodes[h].table.retain(|g| g.id != id);
        self.mirror_push(cfg, h);
        self.serve_parks(cfg, h);
    }

    fn serve_parks(&mut self, cfg: &LockModel, h: usize) {
        let parks = std::mem::take(&mut self.nodes[h].parks);
        let mut rest = Vec::new();
        for p in parks {
            if !self.try_grant(cfg, h, p.node, p.mode, p.sent, p.recv) {
                rest.push(p);
            }
        }
        self.nodes[h].parks = rest;
    }

    /// Node `i`'s application releases: the cache is kept unless recalled.
    fn app_unlock(&mut self, cfg: &LockModel, i: usize) {
        self.nodes[i].held = None;
        if let Some(c) = self.nodes[i].cache {
            if c.recalled {
                self.release_cache(cfg, i);
            }
        }
    }

    fn release_cache(&mut self, cfg: &LockModel, i: usize) {
        let Some(c) = self.nodes[i].cache.take() else {
            return;
        };
        let to = self.owner_for(cfg, i);
        if to != NONE {
            self.send(Msg::Released {
                to,
                from: i as u8,
                id: c.id,
            });
        }
    }

    /// The owner `h` stops being one: its table and parks are gone.
    fn depose_owner(&mut self, h: usize) {
        self.nodes[h].table.clear();
        self.nodes[h].lapsed.clear();
        self.nodes[h].parks.clear();
        self.nodes[h].floor = None;
    }

    /// Root `r`: what is left of its grace, carried to a delegate
    /// (`grace_follows_delegation`).
    fn grace_left(&self, cfg: &LockModel, r: usize) -> i16 {
        if !cfg.grace_follows_delegation {
            return 0;
        }
        self.nodes[r]
            .floor
            .map_or(0, |f| (f - self.wait(cfg, r)).max(0))
    }

    /// Root `r`: the generation ended; its copies of what it handed come
    /// back unless the delegate handed that node's grant back
    /// (`returned`) — with this root's own `until` (the holders measure
    /// against the grants it made; the delegate never renewed one it did
    /// not install).
    fn reinstate_handed(&mut self, cfg: &LockModel, r: usize, returned: &[Grant]) {
        let handed = std::mem::take(&mut self.nodes[r].handed);
        if !cfg.reinstate_handed {
            return;
        }
        let now = self.wait(cfg, r);
        for h in handed {
            // A grant here of the same node, or a conflicting one, is
            // newer: whoever made it knew the copy (the delegate serves
            // only with the handoff installed), so the copy had left.
            if h.until > now
                && !returned.iter().any(|g| g.node == h.node)
                && !self.nodes[r].table.iter().any(|g| {
                    g.node == h.node || (cfg.copies_check_conflicts && g.mode.conflicts(h.mode))
                })
            {
                self.supersede(cfg, r, h.node, h.mode);
                self.nodes[r].table.push(Grant {
                    settled: false,
                    ..h
                });
                self.saw |= SAW_REINSTATED;
            }
        }
        self.nodes[r].table.sort();
    }

    /// Sender `h` gives up `table`: what is left of each carried grant's
    /// record, measured now on its clock (`KeepAbsolute`: its `until`).
    /// Notes what the move found of each carried grant at its holder and
    /// in flight.
    fn carry_of(&mut self, cfg: &LockModel, h: usize, table: &[Grant]) -> Vec<(u8, i16)> {
        let now = self.wait(cfg, h);
        let mut carry = Vec::new();
        for g in table.iter().filter(|g| cfg.carries(g)) {
            let left = match cfg.move_stamp {
                MoveStamp::KeepAbsolute => g.until,
                _ => g.until - now,
            };
            carry.push((g.id, left));
            let held = self.nodes[g.node as usize]
                .cache
                .is_some_and(|c| c.id == g.id);
            self.saw |= if held {
                SAW_CARRIED_USED
            } else {
                SAW_CARRIED_UNUSED
            };
            if self.net.iter().any(
                |m| matches!(m, Msg::Renew { id, .. } | Msg::RenewAck { id, .. } if *id == g.id),
            ) {
                self.saw |= SAW_CARRIED_RENEWING;
            }
            if self
                .net
                .iter()
                .any(|m| matches!(m, Msg::Recall { id, .. } if *id == g.id))
            {
                self.saw |= SAW_CARRIED_RECALLING;
            }
        }
        carry
    }

    /// Receiver `h` stamps a moved `table`: a carried grant's record ends
    /// what was left of it after the receipt, plus the margin, never later
    /// than a restamp; any other is restamped. With each, the witnesses
    /// its install sets.
    fn stamp_moved(
        &self,
        cfg: &LockModel,
        h: usize,
        table: Vec<Grant>,
        carry: &[(u8, i16)],
    ) -> Vec<(Grant, u32)> {
        let now = self.wait(cfg, h);
        let restamp = now + cfg.lock_ttl + cfg.seq_margin;
        let mut out = Vec::with_capacity(table.len());
        for g in table {
            let Some(&(_, left)) = carry.iter().find(|(id, _)| *id == g.id) else {
                out.push((
                    Grant {
                        until: restamp,
                        carried: false,
                        ..g
                    },
                    0,
                ));
                continue;
            };
            let until = restamp.min(match cfg.move_stamp {
                MoveStamp::KeepAbsolute => left,
                MoveStamp::CarryNoMargin => now + left.max(0),
                _ => now + left.max(0) + cfg.seq_margin,
            });
            let mut saw = 0;
            if until < restamp {
                saw |= SAW_CARRIED;
                if g.carried {
                    saw |= SAW_CARRIED_TWICE;
                }
            }
            out.push((
                Grant {
                    until,
                    carried: true,
                    ..g
                },
                saw,
            ));
        }
        out
    }

    /// Installs a whole moved table at `h` (a recall's answer, an atomic
    /// delegation).
    fn install_moved(&mut self, cfg: &LockModel, h: usize, table: Vec<Grant>, carry: &[(u8, i16)]) {
        let stamped = self.stamp_moved(cfg, h, table, carry);
        let mut t = Vec::with_capacity(stamped.len());
        for (g, saw) in stamped {
            self.saw |= saw;
            t.push(g);
        }
        self.nodes[h].table = t;
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    Tick,
    Jump(u8, i16),
    Drop(usize),
    Deliver(usize),
    RenewLease(u8),
    /// A TTL takeover, or a fast one by the backup.
    Takeover(u8),
    Probe(u8),
    Start(u8),
    /// (Re)send node `i`'s lock request to the current owner.
    SendLock(u8),
    /// Node `i` renews its cached grant.
    Renew(u8),
    /// Owner `h` drops its expired grants.
    Expire(u8),
    /// Owner `h`'s grace period ended: its parked requests are served.
    FloorPassed(u8),
    Delegate(u8),
    /// Root: graceful recall of the delegation.
    RecallDelegation,
    /// Root: the delegation's TTL and margin passed without an answer.
    RecallByTtl,
    /// Root: answer the delegate's renewal (with the handoff's live
    /// copies when `resend_handoff`).
    DelegRenewal,
    /// Root: release the lease (a graceful shutdown).
    Release(u8),
    /// Plan 43 C7-F F-a: root `h` beats to the backup (`beat_cap`).
    Beat(u8),
    /// `delayed_io`: node `i`'s admitted write lands at the owner.
    Land(u8),
    /// Plan 43 C7-F F-c: node `i` asks for its lapsed grant back.
    LateRenew(u8),
    /// Plan 43 C7-F F-c: the old root `h` sends its final mirror (its
    /// lease is no longer usable: it adds nothing under it from here).
    FinalMirror(u8),
    /// Plan 43 C7b: node `i` reads the register; the first read showing its
    /// current renewal key starts the node's observation of it
    /// (`ClaimRule::Observed`).
    Observe(u8),
    /// Plan 41 L2: node `i`'s core gets stuck in a step.
    Stall(u8),
    /// The step ends.
    Unstall(u8),
    /// Plan 41 L2: the renewal lane extends node `i`'s own grant at its own
    /// table, from the certificate its core published.
    LaneRenewOwn(u8),
}

impl Model for LockModel {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let n = self.n();
        let off = self.init_offsets.clone().unwrap_or(vec![0; n]);
        crate::clk::initial_rates(n, self.max_rate, self.explore_rates, &self.init_rates)
            .into_iter()
            .map(|rate| self.init_state(&off, &rate))
            .collect()
    }

    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        self.actions_of(s, actions)
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        self.next_state_of(last, action)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        self.properties_of()
    }

    fn within_boundary(&self, s: &State) -> bool {
        s.t <= self.max_tick
    }
}

impl LockModel {
    fn init_state(&self, off: &[i16], rate: &[i16]) -> State {
        let n = self.n();
        let mut nodes: Vec<Node> = (0..n)
            .map(|_| Node {
                lease: None,
                pc: 0,
                op: NodeOp::Idle,
                cache: None,
                held: None,
                renews: 0,
                cached: NONE,
                pending_recalls: Vec::new(),
                table: Vec::new(),
                parks: Vec::new(),
                floor: None,
                last_probe: 0,
                dtenure: None,
                dgen: None,
                dmine: None,
                handed: Vec::new(),
                handoff_sent: false,
                moved_seen: Vec::new(),
                mirror: Mirrored::default(),
                mirror_ver: 0,
                marked: false,
                dropped: 0,
                heard: None,
                lapsed: Vec::new(),
                final_for: None,
                late: 0,
                from_final: false,
                stalled: false,
                cert: None,
            })
            .collect();
        let h = self.initial_holder as usize;
        let expires = off[h] + self.lease_ttl;
        nodes[h].lease = Some((1, expires, expires));
        nodes[h].last_probe = off[h];
        nodes[h].marked = self.marked_start;
        let mut state = State {
            t: 0,
            clk: crate::clk::initial_clocks(off, rate),
            jumps: 0,
            drops: 0,
            reg: Reg {
                holder: h as u8,
                epoch: 1,
                expires,
                expires_w: expires,
                released: false,
                marked: self.marked_start,
            },
            owner: Owner::Root,
            moves: 0,
            gen: 0,
            deleg_renews: 0,
            nodes,
            net: Vec::new(),
            next_id: 0,
            issued: Vec::new(),
            stalls: 0,
            violation: None,
            saw: 0,
            beat_lags: Vec::new(),
            seen: vec![None; n],
        };
        state.refresh_certs(self, None);
        state
    }

    fn actions_of(&self, s: &State, actions: &mut Vec<Action>) {
        self.actions_core(s, actions);
        if s.violation.is_some() || (self.max_stalls == 0 && !self.lane) {
            return;
        }
        let n = self.n();
        let stalled = |i: usize| s.nodes[i].stalled;
        let root_stalled = stalled(s.reg.holder as usize % n);
        // A stuck core does nothing: no message for it (but the
        // acknowledgement of a renewal the lane sent), no probe, lease
        // renewal, takeover, expiry, grace, release, delegation or lock
        // request; the application's local ops stay (a lock only under a
        // grant it holds).
        if self.max_stalls > 0 {
            actions.retain(|a| match a {
                Action::RenewLease(i)
                | Action::Probe(i)
                | Action::Takeover(i)
                | Action::SendLock(i)
                | Action::Expire(i)
                | Action::FloorPassed(i)
                | Action::Release(i)
                | Action::Beat(i)
                | Action::FinalMirror(i)
                | Action::LateRenew(i) => !stalled(*i as usize),
                Action::Delegate(_)
                | Action::RecallDelegation
                | Action::RecallByTtl
                | Action::DelegRenewal => !root_stalled,
                Action::Deliver(k) => {
                    let m = &s.net[*k];
                    let to = msg_to(m);
                    to == NONE || !stalled(to as usize) || matches!(m, Msg::RenewAck { .. })
                }
                Action::Start(i) => {
                    let i = *i as usize;
                    !stalled(i)
                        || match self.scripts[i][s.nodes[i].pc as usize] {
                            Op::Lock(m) => s.honoured(self, i).is_some_and(|c| c.mode.covers(m)),
                            Op::Io | Op::Unlock => true,
                        }
                }
                _ => true,
            });
            for i in 0..n {
                if stalled(i) {
                    actions.push(Action::Unstall(i as u8));
                } else if s.stalls < self.max_stalls {
                    actions.push(Action::Stall(i as u8));
                }
            }
        }
        if self.lane {
            for i in 0..n {
                if s.lane_can_renew(self, i) {
                    actions.push(Action::LaneRenewOwn(i as u8));
                }
            }
        }
    }

    fn actions_core(&self, s: &State, actions: &mut Vec<Action>) {
        if s.violation.is_some() {
            return;
        }
        let n = self.n();
        if s.t < self.max_tick {
            actions.push(Action::Tick);
        }
        if s.jumps < self.max_jumps {
            for i in 0..n {
                if self.step_node.is_some_and(|n| n as usize != i) {
                    continue;
                }
                for d in -self.max_offset..=self.max_offset {
                    let dir_ok = match self.step_dir {
                        0 => true,
                        x if x < 0 => d < s.clk[i].off,
                        _ => d > s.clk[i].off,
                    };
                    if d != s.clk[i].off && dir_ok {
                        actions.push(Action::Jump(i as u8, d));
                    }
                }
            }
        }
        for k in 0..s.net.len() {
            if k == 0 || s.net[k] != s.net[k - 1] {
                if s.drops < self.max_drops {
                    actions.push(Action::Drop(k));
                }
                actions.push(Action::Deliver(k));
            }
        }
        let anyone_wants = (0..n).any(|i| {
            // Plan 43 C7-F F-c: an application holding a lock is waiting
            // for its grant to be re-established: a takeover matters.
            (self.late_reclaim && s.nodes[i].held.is_some())
                || matches!(s.nodes[i].op, NodeOp::Locking { .. })
                || (s.nodes[i].op == NodeOp::Idle
                    && matches!(
                        self.scripts[i].get(s.nodes[i].pc as usize),
                        Some(Op::Lock(_))
                    ))
        });
        for i in 0..n {
            let node = &s.nodes[i];
            let iu = i as u8;
            // A holder's liveness (its probe, its lease, its renewals) is on
            // its honour clock, an owner's table, outwaits and graces on its
            // wait clock, a claimant's compare with the register on its wall.
            let now_h = s.honour(self, i);
            let now = s.wait(self, i);
            let now_wall = s.wall(self, i);
            if s.usable_root(self, i) {
                if self.allow_renew {
                    actions.push(Action::RenewLease(iu));
                }
                if self.fast_root(i) && now_h - node.last_probe >= self.takeover_window {
                    actions.push(Action::Probe(iu));
                }
                if self.delegate != NONE
                    && s.owner == Owner::Root
                    && s.moves < self.max_moves
                    && self.delegate != iu
                {
                    actions.push(Action::Delegate(self.delegate));
                }
                if let Owner::Delegate(d) = s.owner {
                    if s.moves < self.max_moves {
                        actions.push(Action::RecallDelegation);
                    }
                    if self.handoff_in_flight
                        && s.deleg_renews < self.max_deleg_renews
                        && !s
                            .net
                            .iter()
                            .any(|m| matches!(m, Msg::Handoff { to, .. } if *to == d))
                    {
                        actions.push(Action::DelegRenewal);
                    }
                }
                if self.recall_by_ttl
                    && matches!(s.owner, Owner::Delegate(_) | Owner::Recalling(_))
                    && node.dgen.is_some_and(|u| now >= u)
                {
                    actions.push(Action::RecallByTtl);
                }
            } else if node.lease.is_some() && self.fast_root(i) && s.reg.holder != iu {
                actions.push(Action::Probe(iu));
            }
            if self.beat_cap && self.backup_for(i) != NONE {
                if let Some((_, expires_h, _)) = node.lease {
                    if now_h < expires_h {
                        actions.push(Action::Beat(iu));
                    }
                }
            }
            if self.late_reclaim
                && self.replicate
                && self.backup_for(i) != NONE
                && node.lease.is_some()
                && !s.believes_root(self, i)
                && !s.final_sent(self, i)
                && s.reg.holder == iu
                && s.lease_key(i) == Some((s.reg.holder, s.reg.epoch, s.reg.expires_w))
            {
                actions.push(Action::FinalMirror(iu));
            }
            let ttl_claimable = self.ttl_takeover
                && match self.claim_rule {
                    crate::clk::ClaimRule::Wall => now_wall >= s.reg.expires,
                    // One TTL of this node's own wait reading since its
                    // first read of the register's current key.
                    crate::clk::ClaimRule::Observed => {
                        s.reg.holder != NONE
                            && s.seen[i].is_some_and(|(key, since)| {
                                key == s.reg.key() && now - since >= self.lease_ttl
                            })
                    }
                };
            // A read of the register that shows a key this node has not
            // seen: a node with a lock to take reads it.
            if self.claim_rule == crate::clk::ClaimRule::Observed
                && self.ttl_takeover
                && anyone_wants
                && s.reg.holder != NONE
                && s.reg.holder != iu
                && !s.reg.released
                && s.seen[i].map(|(k, _)| k) != Some(s.reg.key())
            {
                actions.push(Action::Observe(iu));
            }
            let fast = s.reg.holder != iu && self.backup_for(s.reg.holder as usize) == iu;
            let released = self.released_takeover && s.reg.released;
            if (ttl_claimable || fast || released) && anyone_wants && s.reg.epoch <= self.max_epoch
            {
                actions.push(Action::Takeover(iu));
            }
            if self.released_takeover
                && s.usable_root(self, i)
                && s.owner == Owner::Root
                && s.reg.epoch <= self.max_epoch
            {
                actions.push(Action::Release(iu));
            }
            if node.table.iter().any(|g| g.until <= now) {
                actions.push(Action::Expire(iu));
            }
            // A request to an owner that cannot answer yet would only be
            // retried after a timeout: the node waits for one (a state
            // the checker reaches through `Tick`/`Takeover`/`Deliver`).
            let owner_ready = {
                let o = s.owner_for(self, i);
                o != NONE && s.owner_until(self, o as usize).is_some()
            };
            // A renewal goes to `renew_target`; under `cached_owner` it is
            // sent whether or not that node still owns (a stale owner
            // answers `NotOwner`, which clears the cache).
            let renew_ready = {
                let o = s.renew_target(self, i);
                o != NONE
                    && (self.cached_owner || s.owner_until_for(self, o as usize, true).is_some())
            };
            if node.floor.is_some_and(|f| now >= f) {
                actions.push(Action::FloorPassed(iu));
            }
            // Only a grant still honoured is renewed (or reclaimed): a
            // lapsed one is lost, and the node fences itself until it
            // acquires afresh. (A late reclaim of a lapsed grant during a
            // successor's grace is the counterexample the checker found:
            // the old owner had expired it and granted another node.)
            if s.honoured(self, i).is_some_and(|c| now_h >= c.renew_at)
                && node.renews < self.max_renews
            {
                let in_flight = s.net.iter().any(|m| {
                    matches!(m, Msg::Renew { from, .. } if *from == iu)
                        || matches!(m, Msg::RenewAck { to, .. } if *to == iu)
                });
                if !in_flight && renew_ready {
                    actions.push(Action::Renew(iu));
                }
            }
            // Plan 43 C7-F F-c: a lapsed grant is asked for back, once the
            // owner can be reached (the application's I/O waits meanwhile:
            // `Io` is not enabled while the grant is not honoured).
            if self.late_reclaim
                && node.late < self.max_late
                && node.cache.is_some_and(|c| now_h >= c.until)
                && renew_ready
            {
                let in_flight = s.net.iter().any(|m| {
                    matches!(m, Msg::Renew { from, .. } if *from == iu)
                        || matches!(m, Msg::RenewAck { to, .. } if *to == iu)
                });
                if !in_flight {
                    actions.push(Action::LateRenew(iu));
                }
            }
            match node.op {
                NodeOp::Idle => {
                    if (node.pc as usize) < self.scripts[i].len() {
                        let op = self.scripts[i][node.pc as usize];
                        let ok = match op {
                            Op::Lock(_) => node.held.is_none(),
                            Op::Io => {
                                node.held.is_some()
                                    && (!self.fencing || s.honoured(self, i).is_some())
                            }
                            Op::Unlock => node.held.is_some(),
                        };
                        if ok {
                            actions.push(Action::Start(iu));
                        }
                    }
                }
                NodeOp::Writing { .. } => actions.push(Action::Land(iu)),
                NodeOp::Locking { .. } => {
                    let in_flight =
                        s.net.iter().any(|m| {
                            matches!(m, Msg::LockReq { from, .. } if *from == iu)
                                || matches!(m, Msg::LockReply { to, .. } if *to == iu)
                        }) || s.nodes.iter().any(|x| x.parks.iter().any(|p| p.node == iu));
                    if !in_flight && owner_ready {
                        actions.push(Action::SendLock(iu));
                    }
                }
            }
        }
    }

    fn next_state_of(&self, last: &State, action: Action) -> Option<State> {
        let mut s = match action {
            Action::Stall(i) => {
                let mut s = last.clone();
                s.nodes[i as usize].stalled = true;
                s.stalls += 1;
                return Some(s);
            }
            Action::Unstall(i) => {
                let mut s = last.clone();
                s.nodes[i as usize].stalled = false;
                s.refresh_certs(self, None);
                return Some(s);
            }
            Action::LaneRenewOwn(i) => {
                let mut s = last.clone();
                s.lane_renew_own(self, i as usize);
                return Some(s);
            }
            _ => self.next_state_core(last, action.clone())?,
        };
        // Every core action of an unstuck node publishes its certificate
        // afresh; a release's (with `lane_keeps_cert_after_release`) is
        // not cleared.
        let kept = match action {
            Action::Release(i) if self.lane_keeps_cert_after_release => Some(i as usize),
            _ => None,
        };
        s.refresh_certs(self, kept);
        Some(s)
    }

    fn next_state_core(&self, last: &State, action: Action) -> Option<State> {
        let mut s = last.clone();
        match action {
            // (Handled by `next_state_of`.)
            Action::Stall(_) | Action::Unstall(_) | Action::LaneRenewOwn(_) => return None,
            Action::Tick => {
                s.t += 1;
                let (t, spec) = (s.t, self.spec());
                spec.follow_wall(t, &mut s.clk);
            }
            Action::Jump(i, d) => {
                s.clk[i as usize].off = d;
                s.jumps += 1;
                let (t, spec) = (s.t, self.spec());
                spec.follow_wall(t, &mut s.clk);
            }
            Action::Drop(k) => {
                s.net.remove(k);
                s.drops += 1;
            }
            Action::Deliver(k) => {
                let m = s.net.remove(k);
                deliver(self, &mut s, m);
            }
            Action::RenewLease(i) => {
                let i = i as usize;
                // Three stamps of one instant: the register's (wall), the
                // holder's own (honour: what it honours the lease until;
                // wait: what its beats name).
                s.reg.expires = s.wall(self, i) + self.lease_ttl;
                s.reg.expires_w = s.wait(self, i) + self.lease_ttl;
                s.nodes[i].lease = Some((
                    s.reg.epoch,
                    s.honour(self, i) + self.lease_ttl,
                    s.wait(self, i) + self.lease_ttl,
                ));
                s.nodes[i].last_probe = s.honour(self, i);
            }
            Action::Takeover(i) => {
                let i = i as usize;
                // The claimant's wall (the compare with the old expiry, the
                // register's stamp), honour (its own lease window, its
                // probe) and wait (its table, its graces) readings.
                let (now_wall, now_h, now) = (s.wall(self, i), s.honour(self, i), s.wait(self, i));
                let prev = s.reg;
                // A takeover the backup's permit allowed is a fast one,
                // whatever its clock says of the old expiry (a stamp of
                // the old holder's clock: plan 43 C7-H2, the code's
                // `acquire_won`); any other takeover claimed an expired
                // lease by its own clock. The backup is always permitted
                // here: a superset of the code's permit, so the backup's
                // takeovers explore no path without the grace (the code's
                // floor-less TTL path of a backup is the sim's).
                let permitted =
                    prev.holder != i as u8 && self.backup_for(prev.holder as usize) == i as u8;
                // Under `Observed` a claim that is not permitted was proved
                // expired by the observation: not fast (no grace).
                let fast = permitted
                    || (self.claim_rule == crate::clk::ClaimRule::Wall && now_wall < prev.expires);
                let epoch = prev.epoch + 1;
                // Plan 43 C7-F F-a0: the register of a takeover that waits
                // out its predecessor's grants is marked from its first
                // write (`acquire_cas`'s `inherits_duty`: a permitted
                // takeover of a marked lease, or the taker, not the
                // releaser, of a marked released one). A node's own
                // re-claim of its released lease inherits nothing.
                let inherits = self.inherit_mark
                    && prev.marked
                    && if prev.released {
                        prev.holder != i as u8
                    } else {
                        fast
                    };
                s.reg = Reg {
                    holder: i as u8,
                    epoch,
                    expires: now_wall + self.lease_ttl,
                    expires_w: now + self.lease_ttl,
                    released: false,
                    marked: inherits,
                };
                s.nodes[i].lease = Some((epoch, now_h + self.lease_ttl, now + self.lease_ttl));
                s.nodes[i].last_probe = now_h;
                s.nodes[i].parks.clear();
                s.nodes[i].lapsed.clear();
                s.nodes[i].from_final = false;
                s.nodes[i].floor = None;
                // The delegation, if any, is inherited as is (M11): the
                // delegate keeps owning `X` under the new root.
                s.nodes[i].dgen = s.nodes[prev.holder as usize].dgen;
                s.nodes[prev.holder as usize].dgen = None;
                // A root's copies of a handoff die with its tenure (the
                // code clears them when the lease is gone).
                s.nodes[i].handed.clear();
                s.nodes[prev.holder as usize].handed.clear();
                if prev.released {
                    // The old root's grants may still be honoured (they
                    // were capped by a lease that has not expired), and
                    // nobody knows them: a grace on everything — when the
                    // release says it left any (`acquire_won`; an
                    // unmarked one left nothing to wait out). The node
                    // that re-claims its own released lease waits out
                    // what it dropped (`lock_quarantine_dropped_tenure`):
                    // no takeover, whatever its mark.
                    s.saw |= SAW_RELEASED_TAKEOVER;
                    s.nodes[i].table.clear();
                    if prev.holder == i as u8 {
                        let end = s.nodes[i].dropped;
                        s.nodes[i].floor = (end > now).then_some(end);
                        // L3: a duty no inherited mark covers, said by the
                        // lease from this node's first write.
                        if self.mark_at_sealable && s.nodes[i].floor.is_some() {
                            s.reg.marked = true;
                        }
                    } else if self.grace && prev.marked {
                        s.nodes[i].floor = Some(now + self.lock_ttl + self.seq_margin);
                    }
                } else if fast {
                    s.saw |= SAW_FAST_TAKEOVER;
                    let m = std::mem::take(&mut s.nodes[i].mirror);
                    let mirrored = m.table;
                    if !mirrored.is_empty() {
                        s.saw |= SAW_MIRROR_USED;
                    }
                    // Plan 43 C7-F F-c: the old root's *final* mirror (the
                    // table as of the end of its authority under the lease
                    // this takeover replaced) is the whole of what it
                    // granted: its records keep what they were (settled or
                    // not) and its lapsed memory comes along. Any other
                    // mirror may have missed a later grant: unsettled, no
                    // memory.
                    let is_final = self.late_reclaim
                        && m.final_for == Some((prev.holder, prev.epoch, prev.expires_w));
                    let trusted = is_final || (self.late_reclaim && self.late_admit_nonfinal);
                    if is_final {
                        s.saw |= SAW_FINAL_INSTALLED;
                    }
                    s.nodes[i].from_final = is_final;
                    if trusted {
                        s.nodes[i].lapsed = m.lapsed;
                    }
                    // Restamped, whatever the move stamp: the mirror is
                    // not frozen (the old root renewed after the
                    // snapshot), and the grace covers it anyway.
                    let restamp = now + self.lock_ttl + self.seq_margin;
                    s.nodes[i].table = mirrored
                        .into_iter()
                        .map(|g| Grant {
                            until: restamp,
                            carried: false,
                            settled: g.settled && trusted,
                            ..g
                        })
                        .collect();
                    // The lapsed memory a mirrored live record supersedes.
                    let held: Vec<(u8, Mode)> =
                        s.nodes[i].table.iter().map(|g| (g.node, g.mode)).collect();
                    for (n, md) in held {
                        s.supersede(self, i, n, md);
                    }
                    if self.grace && prev.marked {
                        let bound =
                            now + self.takeover_window + self.lock_ttl + 2 * self.seq_margin;
                        // Plan 43 C7-F F-a: capped by the old root's beats
                        // (the code's `Core::beat_cap`): none if passed.
                        let cap = if self.beat_cap {
                            s.nodes[i]
                                .heard
                                .filter(|h| h.0 == prev.holder && h.1 == prev.epoch)
                                .and_then(|(_, _, lag, named, guard)| {
                                    // `X`, the holder's wait-clock end, all
                                    // of one clock.
                                    let x = if self.beat_cap_from_named_expiry {
                                        named
                                    } else {
                                        prev.expires_w.max(named).max(guard)
                                    };
                                    // The beats' lag, over those sent within
                                    // `beat_span` of `X` when there is a
                                    // span (the earliest in the window has
                                    // the least lag on the frontier).
                                    let lag = match self.beat_span {
                                        None => Some(lag),
                                        Some(span) => s
                                            .beat_lags
                                            .iter()
                                            .filter(|(holder, epoch, sent, _)| {
                                                *holder == prev.holder
                                                    && *epoch == prev.epoch
                                                    && (0..=span).contains(&(x - sent))
                                            })
                                            .map(|(.., lag)| *lag)
                                            .min(),
                                    };
                                    lag.map(|lag| x + lag + self.seq_margin)
                                })
                        } else {
                            None
                        };
                        let end = cap.map_or(bound, |c| bound.min(c));
                        if end < bound {
                            s.saw |= SAW_GRACE_CAPPED;
                        }
                        s.nodes[i].floor = (end > now).then_some(end);
                    }
                } else {
                    s.saw |= SAW_TTL_TAKEOVER;
                    s.nodes[i].table.clear();
                }
                s.nodes[i].marked = s.reg.marked;
                // The new tenure's backup starts with no mirror of it: what
                // an earlier tenure's mirror held is of another epoch (the
                // code keys it by the epoch it backs), and a backup listed
                // after the table last changed is never sent it.
                let nb = self.backup_for(i);
                if nb != NONE {
                    s.nodes[nb as usize].mirror = Mirrored::default();
                }
            }
            Action::Beat(h) => {
                let h = h as usize;
                let b = self.backup_for(h) as usize;
                // Sent on the holder's wait clock, arriving on the backup's:
                // `at - sent`, the code's lag; it names the holder's
                // wait-clock end and its grace (also wait).
                let (epoch, _, expires) = s.nodes[h].lease?;
                let (sent, at) = (s.wait(self, h), s.wait(self, b));
                let lag = at - sent;
                let guard = s.nodes[h].floor.unwrap_or(0);
                if self.beat_span.is_some() {
                    // The frontier of this holder's beats (a new epoch
                    // starts the book over; a beat whose lag is at most an
                    // earlier one's leaves that one out).
                    let lags = &mut s.beat_lags;
                    lags.retain(|(hh, e, _, l)| *hh == h as u8 && *e == epoch && *l < lag);
                    lags.push((h as u8, epoch, sent, lag));
                }
                s.nodes[b].heard = Some(match s.nodes[b].heard {
                    Some((o, e, l, n, g)) if o == h as u8 && e == epoch => {
                        (o, e, l.min(lag), n.max(expires), g.max(guard))
                    }
                    _ => (h as u8, epoch, lag, expires, guard),
                });
            }
            Action::Probe(i) => {
                let i = i as usize;
                let (mine, ..) = s.nodes[i].lease?;
                if s.reg.holder != i as u8 || s.reg.epoch != mine {
                    s.nodes[i].lease = None;
                    s.nodes[i].dgen = None;
                    s.depose_owner(i);
                } else {
                    s.nodes[i].last_probe = s.honour(self, i);
                }
            }
            Action::Start(i) => {
                let i = i as usize;
                let op = self.scripts[i][s.nodes[i].pc as usize];
                match op {
                    Op::Lock(mode) => {
                        if let Some(c) = s.honoured(self, i) {
                            if c.mode.covers(mode) && !c.recalled {
                                s.nodes[i].held = Some(mode);
                                s.saw |= SAW_LOCAL_RELOCK;
                                s.finish_op(i);
                                return Some(s);
                            }
                        }
                        let sent = s.honour(self, i);
                        s.nodes[i].op = NodeOp::Locking { mode, sent };
                        send_lock(self, &mut s, i);
                    }
                    Op::Io if self.delayed_io => {
                        let mode = s.nodes[i].held?;
                        let id = s.nodes[i].cache.map(|c| c.id).unwrap_or(0);
                        s.nodes[i].op = NodeOp::Writing { id, mode };
                    }
                    Op::Io => {
                        let held = s.nodes[i].held?;
                        let c = s.nodes[i].cache;
                        let mine = c.map(|c| c.id).unwrap_or(0);
                        if c.is_some_and(|c| c.late) {
                            s.saw |= SAW_LATE_IO;
                        }
                        if let Some((later, _, _)) = s.issued.iter().find(|(id, node, m)| {
                            *id > mine && *node != i as u8 && m.conflicts(held)
                        }) {
                            s.violation = Some((i as u8, mine, *later));
                        }
                        s.finish_op(i);
                    }
                    Op::Unlock => {
                        s.app_unlock(self, i);
                        s.finish_op(i);
                    }
                }
            }
            Action::Land(i) => {
                let i = i as usize;
                let NodeOp::Writing { id, mode } = s.nodes[i].op else {
                    return None;
                };
                // The owner executes it: with the check at the write, only
                // while the grant is live in its table (its clock); else
                // refused (the application sees `EIO`), nothing written.
                let o = s.current_owner();
                let live = o != NONE && {
                    let now = s.wait(self, o as usize);
                    s.nodes[o as usize]
                        .table
                        .iter()
                        .any(|g| g.id == id && g.node == i as u8 && g.until > now)
                };
                if live || !self.token_check_at_write {
                    if let Some((later, _, _)) = s
                        .issued
                        .iter()
                        .find(|(gid, node, m)| *gid > id && *node != i as u8 && m.conflicts(mode))
                    {
                        s.violation = Some((i as u8, id, *later));
                    }
                }
                s.finish_op(i);
            }
            Action::SendLock(i) => {
                let i = i as usize;
                let NodeOp::Locking { mode, .. } = s.nodes[i].op else {
                    return None;
                };
                let sent = s.honour(self, i);
                s.nodes[i].op = NodeOp::Locking { mode, sent };
                send_lock(self, &mut s, i);
            }
            Action::Renew(i) => {
                let i = i as usize;
                let c = s.nodes[i].cache?;
                let to = s.renew_target(self, i);
                s.nodes[i].renews += 1;
                let sent = s.honour(self, i);
                s.send(Msg::Renew {
                    from: i as u8,
                    to,
                    id: c.id,
                    mode: c.mode,
                    sent,
                    late: false,
                });
            }
            Action::LateRenew(i) => {
                let i = i as usize;
                let c = s.nodes[i].cache?;
                let to = s.renew_target(self, i);
                s.nodes[i].late += 1;
                let sent = s.honour(self, i);
                s.send(Msg::Renew {
                    from: i as u8,
                    to,
                    id: c.id,
                    mode: c.mode,
                    sent,
                    late: true,
                });
            }
            Action::Observe(i) => {
                let i = i as usize;
                let key = s.reg.key();
                if s.seen[i].map(|(k, _)| k) != Some(key) {
                    s.seen[i] = Some((key, s.wait(self, i)));
                }
            }
            Action::FinalMirror(h) => {
                let h = h as usize;
                let key = s.lease_key(h)?;
                let to = self.backup_for(h);
                let now = s.wait(self, h);
                s.nodes[h].final_for = Some(key);
                s.nodes[h].mirror_ver = s.nodes[h].mirror_ver.wrapping_add(1);
                let ver = s.nodes[h].mirror_ver;
                let mut table = Vec::new();
                let mut lapsed = s.nodes[h].lapsed.clone();
                for g in s.nodes[h].table.iter() {
                    if g.until > now {
                        table.push(*g);
                    } else {
                        lapsed.push(*g);
                    }
                }
                lapsed.sort();
                lapsed.dedup();
                s.saw |= SAW_FINAL_SENT;
                s.send(Msg::Mirror {
                    to,
                    ver,
                    epoch: key.1,
                    table,
                    lapsed,
                    final_for: Some(key),
                });
            }
            Action::FloorPassed(h) => {
                let h = h as usize;
                s.nodes[h].floor = None;
                s.serve_parks(self, h);
            }
            Action::Expire(h) => {
                let h = h as usize;
                let now = s.wait(self, h);
                let expired: Vec<Grant> = s.nodes[h]
                    .table
                    .iter()
                    .filter(|g| g.until <= now)
                    .copied()
                    .collect();
                for g in expired {
                    if g.recalled {
                        s.saw |= SAW_RECALL_EXPIRED;
                    }
                    if g.carried {
                        s.saw |= SAW_CARRIED_OUTWAITED;
                    }
                    if self.late_reclaim && g.settled {
                        s.remember(h, g);
                    }
                    s.grant_done(self, h, g.id);
                }
            }
            Action::Delegate(d) => {
                let d = d as usize;
                let r = s.reg.holder as usize;
                s.moves += 1;
                s.saw |= SAW_MOVE;
                let table = std::mem::take(&mut s.nodes[r].table);
                s.nodes[r].lapsed.clear();
                s.nodes[r].parks.clear();
                s.nodes[r].dgen = Some(s.wait(self, r) + self.deleg_ttl + self.seq_margin);
                s.owner = Owner::Delegate(d as u8);
                s.gen += 1;
                if self.handoff_in_flight {
                    // The delegate learns of the generation from the log
                    // and serves from its first granting renewal, whose
                    // reply carries the table.
                    s.nodes[d].dmine = Some(s.gen);
                    s.nodes[d].moved_seen.clear();
                    s.nodes[r].handed =
                        if self.move_state && (self.reinstate_handed || self.resend_handoff) {
                            table.clone()
                        } else {
                            Vec::new()
                        };
                    s.nodes[r].handoff_sent = self.move_state && !table.is_empty();
                    let sent = s.honour(self, d);
                    let gen = s.gen;
                    let grace = s.grace_left(self, r);
                    let table = if self.move_state { table } else { Vec::new() };
                    let carry = s.carry_of(self, r, &table);
                    s.send(Msg::Handoff {
                        to: d as u8,
                        gen,
                        sent,
                        first: true,
                        table,
                        grace,
                        carry,
                    });
                } else {
                    let grace = s.grace_left(self, r);
                    if grace > 0 {
                        s.nodes[d].floor = Some(s.wait(self, d) + grace + self.seq_margin);
                        s.saw |= SAW_GRACE_INHERITED;
                    }
                    s.nodes[d].dtenure =
                        Some(s.honour(self, d) + self.deleg_ttl - self.node_margin);
                    if self.move_state {
                        let carry = s.carry_of(self, r, &table);
                        s.install_moved(self, d, table, &carry);
                    } else {
                        s.nodes[d].table = Vec::new();
                    }
                }
            }
            Action::RecallDelegation => {
                let Owner::Delegate(d) = s.owner else {
                    return None;
                };
                s.moves += 1;
                s.owner = Owner::Recalling(d);
                s.send(Msg::DelegRecall { to: d });
            }
            Action::RecallByTtl => {
                let d = match s.owner {
                    Owner::Delegate(d) | Owner::Recalling(d) => d,
                    Owner::Root => return None,
                };
                let r = s.reg.holder as usize;
                s.saw |= SAW_RECALL_BY_TTL;
                s.nodes[r].dgen = None;
                s.nodes[d as usize].dtenure = None;
                s.nodes[d as usize].dmine = None;
                s.nodes[d as usize].table.clear();
                s.nodes[d as usize].lapsed.clear();
                s.nodes[d as usize].parks.clear();
                s.owner = Owner::Root;
                s.nodes[r].table.clear();
                s.nodes[r].lapsed.clear();
                s.reinstate_handed(self, r, &[]);
                // The delegate's own grants were capped by its tenure,
                // but the grants *moved* to it at the delegation carry
                // the windows this root gave them (up to `lock_ttl` from
                // the move, before their first renewal there): a grace
                // period, as after a fast takeover, lets them lapse or
                // reclaim.
                if self.grace {
                    s.nodes[r].floor = Some(s.wait(self, r) + self.lock_ttl + self.seq_margin);
                }
            }
            Action::Release(i) => {
                let i = i as usize;
                // Plan 43 C7-F F-a0 (`issue_release`): the release marks
                // exactly what its tenure leaves behind — a record in the
                // table (a lapsed one too: a renewal revives it), a grace,
                // copies of what it handed — not the held lease's own mark.
                let left = !s.nodes[i].table.is_empty()
                    || s.nodes[i].floor.is_some_and(|f| f > s.wait(self, i))
                    || !s.nodes[i].handed.is_empty();
                // Kept on the node, not with the tenure: a quarantine
                // outlives the tenure's own release, so a second release
                // of an own re-claim still waits out the first one's grants.
                let grants = s.nodes[i].table.iter().map(|g| g.until).max().unwrap_or(0);
                s.nodes[i].dropped = s.nodes[i]
                    .dropped
                    .max(grants)
                    .max(s.nodes[i].floor.unwrap_or(0));
                s.reg.marked = self.release_mark_duty && left;
                s.nodes[i].marked = false;
                s.reg.released = true;
                s.nodes[i].lease = None;
                s.nodes[i].dgen = None;
                s.nodes[i].handed.clear();
                s.depose_owner(i);
            }
            Action::DelegRenewal => {
                let Owner::Delegate(d) = s.owner else {
                    return None;
                };
                let r = s.reg.holder as usize;
                s.deleg_renews += 1;
                // A renewal extends the root's record of the generation
                // (measured from now, as the code's `until = now + ttl`).
                let dgen = s.wait(self, r) + self.deleg_ttl + self.seq_margin;
                s.nodes[r].dgen = Some(s.nodes[r].dgen.map_or(dgen, |u| u.max(dgen)));
                let now = s.wait(self, r);
                s.nodes[r].handed.retain(|g| g.until > now);
                let table = if self.resend_handoff {
                    s.nodes[r].handed.clone()
                } else {
                    Vec::new()
                };
                let sent = s.honour(self, d as usize);
                let gen = s.gen;
                let grace = s.grace_left(self, r);
                let carry = s.carry_of(self, r, &table);
                s.send(Msg::Handoff {
                    to: d,
                    gen,
                    sent,
                    first: false,
                    table,
                    grace,
                    carry,
                });
            }
        }
        Some(s)
    }

    fn properties_of(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("mutual_exclusion", |_, s: &State| s.violation.is_none()),
            // The owner's shortcuts (a node's own grant re-affirmed
            // without a conflict check) rely on this: no table holds two
            // live conflicting grants to different nodes.
            Property::always("table_consistent", |m: &LockModel, s: &State| {
                (0..s.nodes.len()).all(|h| {
                    let now = s.wait(m, h);
                    let live: Vec<&Grant> =
                        s.nodes[h].table.iter().filter(|g| g.until > now).collect();
                    live.iter().all(|a| {
                        live.iter()
                            .all(|b| a.node == b.node || !a.mode.conflicts(b.mode))
                    })
                })
            }),
            Property::sometimes("all_ops_done", |m: &LockModel, s: &State| {
                s.nodes
                    .iter()
                    .zip(&m.scripts)
                    .all(|(n, sc)| n.pc as usize == sc.len())
            }),
            Property::sometimes("local_relock", |_, s: &State| s.saw & SAW_LOCAL_RELOCK != 0),
            Property::sometimes("recall_released", |_, s: &State| {
                s.saw & SAW_RECALL_RELEASED != 0
            }),
            Property::sometimes("recall_expired", |_, s: &State| {
                s.saw & SAW_RECALL_EXPIRED != 0
            }),
            Property::sometimes("reclaimed", |_, s: &State| s.saw & SAW_RECLAIM != 0),
            // Plan 43 C7-F F-a0: two takeovers (register epoch 3): the
            // double seal, the released chain, an own re-claim and a seal.
            Property::sometimes("double_takeover", |_, s: &State| s.reg.epoch >= 3),
            Property::sometimes("moved", |_, s: &State| s.saw & SAW_MOVE != 0),
            Property::sometimes("fast_takeover", |_, s: &State| {
                s.saw & SAW_FAST_TAKEOVER != 0
            }),
            Property::sometimes("ttl_takeover", |_, s: &State| s.saw & SAW_TTL_TAKEOVER != 0),
            Property::sometimes("fenced", |m: &LockModel, s: &State| {
                s.saw & SAW_FENCED != 0
                    || (0..s.nodes.len())
                        .any(|i| s.nodes[i].held.is_some() && s.honoured(m, i).is_none())
            }),
            Property::sometimes("recall_by_ttl", |_, s: &State| {
                s.saw & SAW_RECALL_BY_TTL != 0
            }),
            Property::sometimes("mirror_used", |_, s: &State| s.saw & SAW_MIRROR_USED != 0),
            Property::sometimes("reinstated", |_, s: &State| s.saw & SAW_REINSTATED != 0),
            Property::sometimes("resent", |_, s: &State| s.saw & SAW_RESENT != 0),
            Property::sometimes("released_takeover", |_, s: &State| {
                s.saw & SAW_RELEASED_TAKEOVER != 0
            }),
            Property::sometimes("grace_inherited", |_, s: &State| {
                s.saw & SAW_GRACE_INHERITED != 0
            }),
            Property::sometimes("grace_capped", |_, s: &State| s.saw & SAW_GRACE_CAPPED != 0),
            Property::sometimes("carried", |_, s: &State| s.saw & SAW_CARRIED != 0),
            Property::sometimes("carried_unused", |_, s: &State| {
                s.saw & SAW_CARRIED_UNUSED != 0
            }),
            Property::sometimes("carried_used", |_, s: &State| s.saw & SAW_CARRIED_USED != 0),
            Property::sometimes("carried_renewing", |_, s: &State| {
                s.saw & SAW_CARRIED_RENEWING != 0
            }),
            Property::sometimes("carried_recalling", |_, s: &State| {
                s.saw & SAW_CARRIED_RECALLING != 0
            }),
            Property::sometimes("carried_outwaited", |_, s: &State| {
                s.saw & SAW_CARRIED_OUTWAITED != 0
            }),
            Property::sometimes("carried_twice", |_, s: &State| {
                s.saw & SAW_CARRIED_TWICE != 0
            }),
            Property::sometimes("late_admitted", |_, s: &State| {
                s.saw & SAW_LATE_ADMITTED != 0
            }),
            Property::sometimes("late_from_lapsed", |_, s: &State| {
                s.saw & SAW_LATE_FROM_LAPSED != 0
            }),
            Property::sometimes("final_sent", |_, s: &State| s.saw & SAW_FINAL_SENT != 0),
            Property::sometimes("final_installed", |_, s: &State| {
                s.saw & SAW_FINAL_INSTALLED != 0
            }),
            Property::sometimes("late_io", |_, s: &State| s.saw & SAW_LATE_IO != 0),
            Property::sometimes("late_at_successor", |_, s: &State| {
                s.saw & SAW_LATE_AT_SUCCESSOR != 0
            }),
            Property::sometimes("late_refused", |_, s: &State| s.saw & SAW_LATE_REFUSED != 0),
            Property::sometimes("lane_renewed_while_stalled", |_, s: &State| {
                s.saw & SAW_LANE_RENEWED_STALLED != 0
            }),
        ]
    }
}

/// The node a message is for.
fn msg_to(m: &Msg) -> u8 {
    match m {
        Msg::LockReq { to, .. }
        | Msg::LockReply { to, .. }
        | Msg::Recall { to, .. }
        | Msg::Released { to, .. }
        | Msg::Renew { to, .. }
        | Msg::RenewAck { to, .. }
        | Msg::Mirror { to, .. }
        | Msg::Handoff { to, .. }
        | Msg::DelegRecall { to }
        | Msg::DelegRecalled { to, .. } => *to,
    }
}

// ----------------------------------------------- plan 41 L2: the renewal lane

impl State {
    /// What node `i`'s core would publish for the lane now: its lease as it
    /// believes it (a usable root's, no final mirror sent, and for a fast
    /// tenure the lease marked), its usable end as an honour instant, the
    /// send of its last probe. `None` while it is not a root with a lease
    /// to stand on.
    fn lane_cert(&self, cfg: &LockModel, i: usize) -> Option<Cert> {
        if !cfg.lane || self.owner != Owner::Root || !self.believes_root(cfg, i) {
            return None;
        }
        if self.final_sent(cfg, i) {
            return None;
        }
        let (epoch, expires_h, _) = self.nodes[i].lease?;
        let fast = cfg.fast_root(i);
        if fast && !self.nodes[i].marked {
            return None;
        }
        Some(Cert {
            epoch,
            cap: expires_h - cfg.lease_margin,
            fresh_from: self.nodes[i].last_probe,
            fast,
        })
    }

    /// After a core action: every unstuck node's core publishes afresh
    /// (`keep`: a node whose certificate a knob leaves as it was).
    fn refresh_certs(&mut self, cfg: &LockModel, keep: Option<usize>) {
        for i in 0..self.nodes.len() {
            if self.nodes[i].stalled || keep == Some(i) {
                continue;
            }
            // `lane_keeps_cert_after_release`: a node that gave its lease up
            // keeps the certificate it published before (nothing clears it).
            if cfg.lane_keeps_cert_after_release
                && self.nodes[i].lease.is_none()
                && self.nodes[i].cert.is_some()
            {
                continue;
            }
            self.nodes[i].cert = self.lane_cert(cfg, i);
        }
    }

    /// The lane would extend node `i`'s own grant now.
    fn lane_can_renew(&self, cfg: &LockModel, i: usize) -> bool {
        let mut probe = self.clone();
        probe.lane_renew_own(cfg, i)
    }

    /// The lane extends node `i`'s own grant at its own table and its cache,
    /// as the core's own-grant renewal (`Route::Me`) would, under the
    /// certificate and nothing else. `false`: it does nothing.
    fn lane_renew_own(&mut self, cfg: &LockModel, i: usize) -> bool {
        let Some(cert) = self.nodes[i].cert else {
            return false;
        };
        let now_h = self.honour(cfg, i);
        if !cfg.lane_ignores_cap && now_h >= cert.cap {
            return false;
        }
        if cert.fast
            && !cfg.lane_ignores_freshness
            && now_h - cert.fresh_from >= cfg.takeover_window
        {
            return false;
        }
        let Some(c) = self.honoured(cfg, i) else {
            return false;
        };
        if now_h < c.renew_at || self.nodes[i].renews >= cfg.max_renews {
            return false;
        }
        let ttl = if cfg.lane_ignores_cap {
            cfg.lock_ttl
        } else {
            cfg.lock_ttl.min(cert.cap - now_h)
        };
        if ttl <= 0 {
            return false;
        }
        let now = self.wait(cfg, i);
        let revive = cfg.lane_extends_expired_records;
        let k = self.nodes[i].table.iter().position(|g| {
            g.id == c.id && g.node == i as u8 && g.mode.covers(c.mode) && (revive || g.until > now)
        });
        let recalled = match k {
            Some(k) => {
                let g = &mut self.nodes[i].table[k];
                g.until = g.until.max(now + ttl + cfg.seq_margin);
                g.proven |= cfg.marks();
                g.recalled
            }
            None if revive => {
                self.nodes[i].table.push(Grant {
                    node: i as u8,
                    mode: c.mode,
                    until: now + ttl + cfg.seq_margin,
                    id: c.id,
                    recalled: false,
                    proven: cfg.marks(),
                    carried: false,
                    settled: false,
                });
                self.nodes[i].table.sort();
                false
            }
            None => return false,
        };
        self.nodes[i].renews += 1;
        self.nodes[i].cache = Some(Cache {
            until: c.until.max(now_h + ttl - cfg.node_margin),
            renew_at: c.renew_at.max(now_h + ttl / 2),
            recalled: c.recalled || recalled,
            ..c
        });
        self.saw |= SAW_LANE_RENEWED;
        if self.nodes[i].stalled {
            self.saw |= SAW_LANE_RENEWED_STALLED;
        }
        true
    }
}

fn send_lock(cfg: &LockModel, s: &mut State, i: usize) {
    let NodeOp::Locking { mode, sent, .. } = s.nodes[i].op else {
        return;
    };
    let to = s.owner_for(cfg, i);
    if to == NONE {
        return;
    }
    s.send(Msg::LockReq {
        from: i as u8,
        to,
        mode,
        sent,
    });
}

fn deliver(cfg: &LockModel, s: &mut State, m: Msg) {
    match m {
        Msg::LockReq {
            from,
            to,
            mode,
            sent,
        } => {
            let h = to as usize;
            if s.owner_until(cfg, h).is_none() {
                s.send(Msg::LockReply {
                    to: from,
                    from: NONE,
                    sent,
                    ok: None,
                });
                return;
            }
            // A re-sent request of a parked node refreshes its `sent`.
            s.nodes[h].parks.retain(|p| p.node != from);
            let recv = s.wait(cfg, h);
            if !s.try_grant(cfg, h, from, mode, sent, recv) {
                s.nodes[h].parks.push(Park {
                    node: from,
                    mode,
                    sent,
                    recv,
                });
            }
        }
        Msg::LockReply {
            to,
            from: owner,
            sent,
            ok,
        } => {
            let i = to as usize;
            let NodeOp::Locking { mode, sent: mine } = s.nodes[i].op else {
                return;
            };
            if sent != mine {
                // A stale reply to an earlier attempt.
                return;
            }
            let Some((id, gmode, ttl)) = ok else {
                // Not the owner: `SendLock` retries.
                return;
            };
            let recalled = s.nodes[i].pending_recalls.contains(&id);
            s.nodes[i].pending_recalls.clear();
            s.nodes[i].cache = Some(Cache {
                mode: gmode,
                until: sent + ttl - cfg.node_margin,
                renew_at: sent + ttl / 2,
                id,
                recalled,
                late: false,
            });
            s.nodes[i].held = Some(mode);
            s.nodes[i].cached = owner;
            s.finish_op(i);
        }
        Msg::Recall { to, from, id } => {
            let i = to as usize;
            match s.nodes[i].cache {
                Some(c) if c.id == id => {
                    if s.nodes[i].held.is_none() {
                        s.nodes[i].cache = None;
                        s.send(Msg::Released {
                            to: from,
                            from: to,
                            id,
                        });
                    } else {
                        s.nodes[i].cache = Some(Cache {
                            recalled: true,
                            ..c
                        });
                    }
                }
                _ => {
                    // Not a grant this node holds (yet): remember it (see
                    // `pending_recalls`). If no reply ever brings it, the
                    // owner outwaits it.
                    if !s.nodes[i].pending_recalls.contains(&id) {
                        s.nodes[i].pending_recalls.push(id);
                        s.nodes[i].pending_recalls.sort();
                    }
                }
            }
        }
        Msg::Released { to, id, .. } => {
            let h = to as usize;
            // A release forgets the grant for good, its lapsed memory too.
            s.nodes[h].lapsed.retain(|g| g.id != id);
            if s.nodes[h].table.iter().any(|g| g.id == id) {
                s.saw |= SAW_RECALL_RELEASED;
                s.grant_done(cfg, h, id);
            }
        }
        Msg::Renew {
            from,
            to,
            id,
            mode,
            sent,
            late,
        } => {
            let h = to as usize;
            let answering = if cfg.cached_owner { to } else { NONE };
            let until = s
                .owner_until_for(cfg, h, true)
                .filter(|_| s.root_may_answer(cfg, h));
            let Some(until) = until else {
                s.send(Msg::RenewAck {
                    to: from,
                    from: answering,
                    id,
                    sent,
                    outcome: RenewOutcome::NotOwner,
                });
                return;
            };
            let now = s.wait(cfg, h);
            let ttl = s.ttl_at(cfg, h, until);
            if late && cfg.late_reclaim {
                // Plan 43 C7-F F-c. Looked up before anything drops the
                // expired records: a settled record of that id (live, or
                // expired and not dropped yet) is extended; else its
                // lapsed memory is reinstated; anything else is refused
                // (never the grace's reclaim: an unknown or unsettled
                // grant may have been outwaited and granted over).
                if ttl <= 0 {
                    return;
                }
                let present = s.nodes[h]
                    .table
                    .iter()
                    .position(|g| g.id == id && g.node == from && g.mode.covers(mode) && g.settled);
                let remembered = s.nodes[h]
                    .lapsed
                    .iter()
                    .position(|g| g.id == id && g.node == from && g.mode.covers(mode) && g.settled);
                let waiting = s.nodes[h].parks.iter().any(|p| p.mode.conflicts(mode));
                let outcome = if let Some(k) = present {
                    let g = &mut s.nodes[h].table[k];
                    g.until = g.until.max(now + ttl + cfg.seq_margin);
                    g.proven |= cfg.marks();
                    s.saw |= SAW_LATE_ADMITTED;
                    RenewOutcome::Ok(ttl, s.nodes[h].table[k].recalled)
                } else if let Some(k) = remembered {
                    let mut g = s.nodes[h].lapsed.remove(k);
                    g.until = now + ttl + cfg.seq_margin;
                    g.recalled = waiting;
                    g.proven |= cfg.marks();
                    s.nodes[h].table.push(g);
                    s.nodes[h].table.sort();
                    s.mirror_push(cfg, h);
                    s.saw |= SAW_LATE_ADMITTED | SAW_LATE_FROM_LAPSED;
                    RenewOutcome::Ok(ttl, waiting)
                } else if cfg.late_admit_unknown
                    && !s.nodes[h].table.iter().any(|g| g.id == id)
                    && s.nodes[h].floor.is_some_and(|f| now < f)
                    && !s.nodes[h]
                        .table
                        .iter()
                        .any(|g| g.until > now && g.node != from && g.mode.conflicts(mode))
                {
                    // The naive late reclaim: the grace's reclaim branch.
                    s.nodes[h].table.retain(|g| g.node != from);
                    s.nodes[h].table.push(Grant {
                        node: from,
                        mode,
                        until: now + ttl + cfg.seq_margin,
                        id,
                        recalled: false,
                        proven: cfg.marks(),
                        carried: false,
                        settled: false,
                    });
                    s.nodes[h].table.sort();
                    s.mirror_push(cfg, h);
                    s.saw |= SAW_LATE_ADMITTED | SAW_RECLAIM;
                    RenewOutcome::Ok(ttl, false)
                } else {
                    s.saw |= SAW_LATE_REFUSED;
                    RenewOutcome::Lost
                };
                if matches!(outcome, RenewOutcome::Ok(..)) && s.nodes[h].from_final {
                    s.saw |= SAW_LATE_AT_SUCCESSOR;
                }
                s.drop_expired(cfg, h);
                s.send(Msg::RenewAck {
                    to: from,
                    from: answering,
                    id,
                    sent,
                    outcome,
                });
                return;
            }
            s.drop_expired(cfg, h);
            let known = s.nodes[h]
                .table
                .iter()
                .any(|g| g.id == id && g.node == from);
            let outcome = if known {
                let mut recalled = false;
                for g in s.nodes[h].table.iter_mut() {
                    if g.id == id {
                        g.until = g.until.max(now + ttl + cfg.seq_margin);
                        recalled = g.recalled;
                        g.proven |= cfg.marks();
                    }
                }
                RenewOutcome::Ok(ttl, recalled)
            } else if s.nodes[h].floor.is_some_and(|f| now < f)
                && !s.nodes[h]
                    .table
                    .iter()
                    .any(|g| g.node != from && g.mode.conflicts(mode))
                && ttl > 0
            {
                // A reclaim during the grace period (not settled: nothing
                // proves what was granted between the old grant and now).
                s.nodes[h].table.retain(|g| g.node != from);
                s.supersede(cfg, h, from, mode);
                s.nodes[h].table.push(Grant {
                    node: from,
                    mode,
                    until: now + ttl + cfg.seq_margin,
                    id,
                    recalled: false,
                    proven: cfg.marks(),
                    carried: false,
                    settled: false,
                });
                s.nodes[h].table.sort();
                s.mirror_push(cfg, h);
                s.saw |= SAW_RECLAIM;
                RenewOutcome::Ok(ttl, false)
            } else {
                RenewOutcome::Lost
            };
            if ttl <= 0 && known {
                // Nothing to extend with: the node keeps what it has.
                return;
            }
            s.send(Msg::RenewAck {
                to: from,
                from: answering,
                id,
                sent,
                outcome,
            });
        }
        Msg::RenewAck {
            to,
            from: owner,
            id,
            sent,
            outcome,
        } => {
            let i = to as usize;
            let Some(c) = s.nodes[i].cache else {
                return;
            };
            if c.id != id {
                return;
            }
            match outcome {
                RenewOutcome::Ok(ttl, recalled) => {
                    s.nodes[i].cached = owner;
                    let lapsed = cfg.late_reclaim && s.honour(cfg, i) >= c.until;
                    s.nodes[i].cache = Some(Cache {
                        until: c.until.max(sent + ttl - cfg.node_margin),
                        renew_at: c.renew_at.max(sent + ttl / 2),
                        recalled: c.recalled || recalled,
                        late: c.late || lapsed,
                        ..c
                    });
                    if recalled && s.nodes[i].held.is_none() {
                        s.release_cache(cfg, i);
                    }
                }
                RenewOutcome::Lost => {
                    s.nodes[i].cache = None;
                    if s.nodes[i].held.is_some() {
                        s.saw |= SAW_FENCED;
                    }
                }
                RenewOutcome::NotOwner => {
                    s.nodes[i].cached = NONE;
                }
            }
        }
        Msg::Mirror {
            to,
            ver,
            epoch,
            table,
            lapsed,
            final_for,
        } => {
            let b = to as usize;
            if epoch == s.reg.epoch && ver > s.nodes[b].mirror.ver {
                s.nodes[b].mirror = Mirrored {
                    ver,
                    table,
                    lapsed,
                    final_for,
                };
            }
        }
        Msg::Handoff {
            to,
            gen,
            sent,
            first,
            table,
            grace,
            carry,
        } => {
            let d = to as usize;
            if s.nodes[d].dmine != Some(gen) {
                // Not a generation this node serves (it answered the
                // recall, or was outwaited): dropped, as the code does.
                return;
            }
            // The renewal it starts serving with carries the root's grace
            // (measured from the receipt, plus the margin).
            if s.nodes[d].dtenure.is_none() && grace > 0 {
                let f = s.wait(cfg, d) + grace + cfg.seq_margin;
                s.nodes[d].floor = Some(s.nodes[d].floor.map_or(f, |x| x.max(f)));
                s.saw |= SAW_GRACE_INHERITED;
            }
            let tenure = sent + cfg.deleg_ttl - cfg.node_margin;
            s.nodes[d].dtenure = Some(s.nodes[d].dtenure.map_or(tenure, |u| u.max(tenure)));
            for (g, saw) in s.stamp_moved(cfg, d, table, &carry) {
                if s.nodes[d].moved_seen.contains(&g.id) {
                    continue;
                }
                s.nodes[d].moved_seen.push(g.id);
                s.nodes[d].moved_seen.sort();
                if s.nodes[d].table.iter().any(|e| {
                    e.node == g.node || (cfg.copies_check_conflicts && e.mode.conflicts(g.mode))
                }) {
                    continue;
                }
                // A re-sent copy is installed unsettled (it may be older than
                // what the delegate saw); the first handoff is the move.
                let g = Grant {
                    settled: g.settled && first,
                    ..g
                };
                s.supersede(cfg, d, g.node, g.mode);
                s.nodes[d].table.push(g);
                s.nodes[d].table.sort();
                s.saw |= saw;
                if !first {
                    s.saw |= SAW_RESENT;
                }
            }
        }
        Msg::DelegRecall { to } => {
            let d = to as usize;
            let r = s.reg.holder;
            s.nodes[d].dmine = None;
            s.nodes[d].moved_seen.clear();
            s.nodes[d].dtenure = None;
            s.nodes[d].parks.clear();
            let table = std::mem::take(&mut s.nodes[d].table);
            s.nodes[d].lapsed.clear();
            let table = if cfg.move_state { table } else { Vec::new() };
            let carry = s.carry_of(cfg, d, &table);
            s.send(Msg::DelegRecalled {
                to: r,
                table,
                carry,
            });
        }
        Msg::DelegRecalled { to, table, carry } => {
            let r = to as usize;
            let Owner::Recalling(_) = s.owner else {
                return;
            };
            if !s.usable_root(cfg, r) {
                return;
            }
            s.nodes[r].dgen = None;
            s.install_moved(cfg, r, table.clone(), &carry);
            s.reinstate_handed(cfg, r, &table);
            if cfg.handoff_grace && std::mem::take(&mut s.nodes[r].handoff_sent) {
                s.nodes[r].floor = Some(s.wait(cfg, r) + cfg.lock_ttl + cfg.seq_margin);
            }
            s.owner = Owner::Root;
            s.mirror_push(cfg, r);
        }
    }
}
