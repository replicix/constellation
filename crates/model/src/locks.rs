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
//! # Plan 46 stage 3 (C4): the lock state in the log (`lock_state_in_log`)
//!
//! The owner's decisions are rows ([`Rec`]) of its journal: a grant, a
//! release, a move. They commit in order, in a segment or on every listed
//! member of the group ([`Member`]), and a successor's table is the fold of
//! what committed. Two rules carry it:
//!
//! - *No id is named before its row commits* (O2, `no_uncommitted_id_named`):
//!   the answer waits, and the node's older record lives until the new row
//!   commits.
//! - *The table and the fold never differ on an id*, but between a row and its
//!   commit (O1, `table_matches_log`). So the step that refuses a waiting
//!   answer, on any path, journals a release of the grant it names (r5).
//!
//! The log does not say that nothing else was answered: a renewal, or an
//! answer the group alone committed, may have left no trace in it. A successor
//! therefore installs its records unsettled, and admits a late renewal only
//! for the ids in the old root's final word ([`LateProof::FinalWord`]): what
//! that root can still vouch for, spoken once it answers no more under this
//! lease body, and used only by the claim that replaced exactly that body.
//! Around it, each with its naive variant:
//!
//! - The word closes every exit. A hold (a continuation epoch) does not open
//!   them again; its owner names nothing under a body it did not write, and a
//!   successor that accepted an epoch of the body ignores the word.
//! - It leaves out what the log does not place at the root: moved, being
//!   moved, and the root's own stream, which outlives it.
//! - A delegation takes the root's memory of the subtree's lapsed grants; what
//!   a generation's end, a stream's takeover or a re-sent note brings back is
//!   unsettled.
//! - A node never installs an id it has released.
//!
//! Taken as given: the grace after a hold, the lease's mark
//! (`Reg::marked`), and that a hold's proposal reaches the members it names.
//! Not modeled: positions, their barriers and floors; a fold per node (there
//! is one log, and what each member has of its tail); more than one inode, so
//! the growth of the table and the size of the word; `continues` (a rotated id
//! is a new id); an unsettled record named by a word becoming a live one; a
//! grant refused before it is minted while S3 is away; a renewal during a move
//! up to the recorded end (`split_moves` freezes the grants instead); a
//! successor serving between its takeover and a re-sent row; and r5's one
//! exception, an answer that already left once with the id, whose record and
//! row both stay.
//!
//! The searches in `tests/locks.rs` are exhaustive only within their scripts
//! and bounds, and most start in the middle of a trace (`starts_from`).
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
//! | `Rec`, `Commit`, `Append` (`lock_state_in_log`) | not built yet (plan 46 stage 3): the lock rows of the segment, the group's appends |
//! | `State::speak`, `LateProof::FinalWord` | not built yet: the final word that replaces `PeerMsg::LockMirror { final_for }`, spoken by `Core::lock_final_step` |
//! | `Node::released` | `Inner::released` (`LockTables::tombstone`), looked up first in `install_held_inner` (crates/meta/src/locks.rs); the last 512 ids, where the model keeps all |
//! | `Node::away` | `lock_route_for`: by the node's own delegation table |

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
    /// What the releaser does with its table.
    pub released_table: ReleasedTable,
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
    // ---- plan 46 stage 3 (C4): the lock state in the log ----
    /// The owner's decisions are rows of its journal, committed in order into
    /// a log every successor folds ([`LockLog`]); see "Plan 46 stage 3" above.
    /// The message machinery (`replicate`, `handoff_in_flight`,
    /// `reinstate_handed`, `resend_handoff`) is off under it: use
    /// [`LockModel::in_log`].
    pub lock_state_in_log: bool,
    /// Naive (r4): the grant row of an answer that is refused stands in the
    /// journal, and a root that gets another body (a hold's close) serves from
    /// a table its log contradicts. Else the step that refuses an answer, on
    /// any path, journals a release of the grant it names (r5).
    pub refused_rows_stand: bool,
    /// Naive: a drain (a drained release, a move) ships the rows it finds and
    /// not the release a grant writes for its predecessor as it commits.
    pub drain_in_one_pass: bool,
    /// Naive: a root deposed while the stream was out serves it from its own
    /// table once the stream has come back to its successor. The code routes by
    /// the node's own delegation table (`Core::lock_route_for`), and the
    /// segment that would end the delegation there is of the successor's epoch,
    /// which deposes a holder that applies it (`Core::apply_incoming`).
    pub deposed_root_serves_returned: bool,
    /// Naive: a node installs a grant it has released, from an answer that was
    /// on its way (it learned the id sooner, by a renewal's answer). The code's
    /// check is the first of `LockTables::install_held_inner`
    /// (`g.released.contains(&held.id)`). The model never forgets such an id
    /// while the process lives; the code keeps the last `RELEASED_KEPT` (512).
    pub installs_released_ids: bool,
    /// The search starts here, a state a few steps of this same configuration
    /// lead to: a deeper search within the same budget, blind to what else
    /// those steps could have been.
    pub starts_from: Option<Box<State>>,
    /// A ship is a step of its own (`Action::Commit`), which may come late or
    /// never (a stalled commit). `false`: a row ships in the step that writes
    /// it, if its owner still can.
    pub commit_lag: bool,
    /// S3 takes nothing: rows commit on the group alone, or not at all.
    pub s3_away: bool,
    /// Nodes the root may list as its backups (`Action::List`): the lease
    /// names them from then on, and each may seal and take over. A row then
    /// commits in a segment or on every listed member; while none is listed,
    /// in a segment only. (`backup` without `backups`: one node may claim fast
    /// and nobody is ever listed: `ack=s3`.)
    pub backups: Vec<u8>,
    /// All of them listed from the start.
    pub listed_start: bool,
    pub max_lists: u8,
    pub max_unlists: u8,
    /// A row commits on one listed member, whichever: a later version of the
    /// group may leave out a backup the lease still lists.
    pub one_ack_commit: bool,
    /// While nobody is listed the owner answers its own node at once
    /// (`Final`). `ack=s3` waits for these too.
    pub own_final: bool,
    /// Naive: it does so under a group as well.
    pub own_exempt_under_group: bool,
    /// Option B of the user decision U1, withdrawn: another node is answered
    /// from the owner's journal where only S3 commits it. A control.
    pub journal_answers: bool,
    /// Epochs in a run (`Action::EpochPropose`, `Action::EpochOpen`): the
    /// listed members and the root; no segment ships, no lease caps, and a row commits on one member.
    pub max_holds: u8,
    /// A listed member may own the hold instead of the lease's holder, which
    /// has yielded it the lease's body.
    pub hold_by_another: bool,
    /// Naive: the member that owns such a hold names grants under the body,
    /// which it did not write.
    pub transferee_names: bool,
    /// Naive: a hold lifts the block its owner's final word put on the body.
    pub hold_lifts_block: bool,
    /// Naive: a successor uses the word for a body of an epoch it accepted a
    /// proposal of.
    pub accepted_epoch_ignored: bool,
    /// Naive: the word lists grants whose move to a delegate is journaled.
    pub word_lists_moving: bool,
    /// Naive: a successor takes an entry of the word that its log does not
    /// place at the root (moved, delegated, unknown) for a lapsed grant.
    pub word_unplaced_is_memory: bool,
    /// The root may hold a stream of its own (ADR-55), which lives on when the
    /// root is replaced.
    pub own_stream: bool,
    /// Naive (the code at plan 46 stage 3's start): the final word lists that
    /// stream's grants too, and the successor keeps what it says of them.
    pub word_lists_own_stream: bool,
    /// Naive: a delegation leaves the root's lapsed memory of its subtree.
    pub delegation_keeps_lapsed: bool,
    /// A crashed holder is back inside its body: it resumes as the owner of an
    /// epoch's hold that carries it, without a CAS.
    pub resume_in_hold: bool,
    /// Naive: it names grants under that body, which an earlier process wrote
    /// (and may have spoken for).
    pub resumed_names: bool,
    /// What lets a successor admit a late renewal.
    pub late_proof: LateProof,
    /// Naive: an answer leaves before the row of the id it names commits.
    pub answer_before_commit: bool,
    /// Naive (N1): only a fresh grant waits for its commit; a renewal that
    /// names the id it rotated to leaves at once.
    pub renewal_names_uncommitted: bool,
    /// A renewal of a live grant mints a new id over it (ADR-86).
    pub rotate: bool,
    /// Naive (N2): the mint of a new id drops the node's old record at once,
    /// not at the new row's commit.
    pub swap_at_mint: bool,
    /// Naive: a rotation holds the whole renewal back, the plain part too.
    pub hold_whole_renewal: bool,
    /// A claimant's fold misses what its log had (guard 4: rows it had applied
    /// were dropped): it installs no record.
    pub fold_reset: bool,
    /// Naive: a successor without a proof refuses the late renewals of
    /// lapsed grants only, not those its fold has live.
    pub unproven_refuses_memory_only: bool,
    /// Naive: grants returned by a generation's end keep their continuity,
    /// though the stream may hold rows the log never got.
    pub end_trusts_undrained: bool,
    /// A delegate's silent stream may be taken over by a backup of its own
    /// (`Action::StreamTakeover`).
    pub stream_backup: Option<u8>,
    /// Naive: that backup keeps the continuity its fold claims.
    pub stream_takeover_settles: bool,
    /// An outwaited generation is abandoned (ADR-87): the log drops its
    /// grants, nothing returns to the root.
    pub abandon: bool,
    /// Naive: an abandon returns what the log still holds, continuity and
    /// all.
    pub abandon_returns_grants: bool,
    /// Naive: a move row of a generation the log has ended lands and installs
    /// its grants (`Action::LandStale`).
    pub late_generation_rows: bool,
    /// A delegation measures its grants (`Action::Measure`) a while before it
    /// takes them; they are frozen in between.
    pub split_moves: bool,
    /// Naive: they are renewed in between.
    pub renew_while_moving: bool,
    /// A requester asks again while its answer waits for the commit; the
    /// owner binds the waiting answer to the later request.
    pub resend_waiting: bool,
    /// Naive: without covering that request in its record.
    pub rebind_without_until: bool,
    /// A wait for a commit is bounded: past it the answer is refused and the
    /// new grant released (`Action::RefuseWait`).
    pub wait_bound: bool,
    /// Naive (r3's fold): a grant's row ends the node's older record, though
    /// its owner keeps that one until the new one commits.
    pub grant_row_ends_old: bool,
    /// A drained release names no grants: the root returns what the fold has
    /// under the generation, unsettled, with no grace.
    pub rowless_release: bool,
    /// Naive (r3): settled, since the stream was drained.
    pub drained_end_settles: bool,
    /// Naive: a waiting answer leaves though its grant has ended.
    pub leave_after_end: bool,
    /// A delegate whose release note was not acknowledged sends it again to
    /// the root's successor (`Action::ResendNote`). Without the log the note
    /// carries the grants; with it, the release's move row does, which is new
    /// to a successor whose predecessor never shipped it.
    pub resend_note_to_successor: bool,
    /// The successor installs them with the continuity they claim (the note:
    /// the code at plan 46 stage 3's start), though its tenure did not grant
    /// the generation. `false`: unsettled.
    pub resent_note_settled: bool,
    /// Crashes in a run (`Crash`), of `crash_node` only when it is set.
    pub max_crashes: u8,
    pub crash_node: Option<u8>,
    /// Naive: a restarted owner grants inside the windows its earlier process
    /// gave (no durable restart horizon).
    pub restart_ignores_horizon: bool,
    /// The initial root starts as the owner of a one-member continuation
    /// epoch: its authority has no end while it is up, nothing ships, and it
    /// is replaced only after its crash and retirement, a lease TTL after the claimant saw
    /// the fence (`ClaimRule::Observed`), or after the epoch's close.
    pub epoch_of_one: bool,
    /// Naive: the retired hold's lease is claimed at once.
    pub retire_without_wait: bool,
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
            released_table: ReleasedTable::Dropped,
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
            lock_state_in_log: false,
            refused_rows_stand: false,
            drain_in_one_pass: false,
            deposed_root_serves_returned: false,
            installs_released_ids: false,
            starts_from: None,
            commit_lag: false,
            s3_away: false,
            backups: Vec::new(),
            listed_start: false,
            max_lists: 0,
            max_unlists: 0,
            one_ack_commit: false,
            own_final: true,
            own_exempt_under_group: false,
            journal_answers: false,
            max_holds: 0,
            hold_by_another: false,
            transferee_names: false,
            hold_lifts_block: false,
            accepted_epoch_ignored: false,
            word_lists_moving: false,
            word_unplaced_is_memory: false,
            own_stream: false,
            word_lists_own_stream: false,
            delegation_keeps_lapsed: false,
            resume_in_hold: false,
            resumed_names: false,
            late_proof: LateProof::None,
            answer_before_commit: false,
            renewal_names_uncommitted: false,
            rotate: false,
            swap_at_mint: false,
            hold_whole_renewal: false,
            fold_reset: false,
            unproven_refuses_memory_only: false,
            end_trusts_undrained: false,
            stream_backup: None,
            stream_takeover_settles: false,
            abandon: false,
            abandon_returns_grants: false,
            late_generation_rows: false,
            split_moves: false,
            renew_while_moving: false,
            resend_waiting: false,
            rebind_without_until: false,
            wait_bound: false,
            grant_row_ends_old: false,
            rowless_release: false,
            drained_end_settles: false,
            leave_after_end: false,
            resend_note_to_successor: false,
            resent_note_settled: false,
            max_crashes: 0,
            crash_node: None,
            restart_ignores_horizon: false,
            epoch_of_one: false,
            retire_without_wait: false,
        }
    }

    /// The design with the lock state in the log (plan 46 stage 3): no mirror,
    /// no handoff message, no copies; a ship is a step of its own.
    pub fn in_log(scripts: Vec<Vec<Op>>) -> Self {
        LockModel {
            lock_state_in_log: true,
            commit_lag: true,
            replicate: false,
            handoff_in_flight: false,
            reinstate_handed: false,
            resend_handoff: false,
            ..LockModel::design(scripts)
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
    /// `lock_state_in_log`: the ids it released, never installed again. (Only a
    /// renewal that rotates names an id before the answer that carries it.)
    pub released: Vec<u8>,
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
    /// Its root tenure ended with the stream out: by its own table the stream
    /// is out still.
    pub away: bool,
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
    /// `released_table`: the body this node released last, with the table and
    /// the lapsed memory it had then.
    pub kept: Option<(Key, Vec<Grant>, Vec<Grant>)>,
    /// Owner side: the table was served again after a release (ghost).
    pub from_kept: bool,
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

/// What becomes of the lock table of a root that releases its lease with
/// grants live (`released_takeover`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ReleasedTable {
    /// Dropped: no late renewal is admitted after the release.
    #[default]
    Dropped,
    /// Kept, and served again if the node's next claim replaces exactly the
    /// body it released: then nobody held the lease in between.
    KeptForItsBody,
    /// Naive: served again whatever its next claim replaces.
    KeptForAny,
}

/// What proves at a successor that nothing conflicting was granted since a
/// grant, so that its late renewal is admitted (plan 46 stage 3 §3.6). A
/// takeover installs its records unsettled; only the replaced root itself can
/// vouch for them, once it answers no more.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum LateProof {
    /// Nothing: no late renewal is admitted after a takeover.
    #[default]
    None,
    /// The old root's final word (`LockFinal`): the ids it can still prove,
    /// for exactly the lease body the claim replaced.
    FinalWord,
    /// Naive (r2): the sealed tail, when it reaches the journal's tip as of
    /// the first append that named the member (`Member::tip`) and the member
    /// accepted no epoch (`Member::epoch_seen`).
    Tail,
    /// Naive: a word for any body.
    AnyBody,
    /// Naive: the word may leave while some exit still answers, and closes
    /// none.
    WordThenAnswer,
    /// Naive: a root speaks for a body that a hold has carried, from records
    /// it kept through another node's hold.
    SpeakAfterHold,
}

impl LateProof {
    fn speaks(self) -> bool {
        match self {
            LateProof::None | LateProof::Tail => false,
            LateProof::FinalWord
            | LateProof::AnyBody
            | LateProof::WordThenAnswer
            | LateProof::SpeakAfterHold => true,
        }
    }
}

/// What a claimant read (`State::claim_log`).
#[derive(Clone, Debug, PartialEq, Eq)]
enum Claim {
    Unproven,
    Tail,
    Word(Vec<Grant>),
}

/// A row of an owner's journal, and of the log once shipped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Rec {
    /// `LockGrant`: a mint, a reclaim in a grace (not settled), or a late
    /// admission from the lapsed memory (the same id again).
    Grant(Logged),
    /// `LockRelease`.
    Release(u8),
    /// `LockExpire`.
    Expire(u8),
    /// `resend_note_to_successor`: the root applied the row that returned the
    /// delegate's grants (they are in the fold already).
    Returned,
}

/// A grant's identity as the log has it: no window.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Logged {
    pub id: u8,
    pub node: u8,
    pub mode: Mode,
    pub settled: bool,
}

/// What a fold of the log's rows holds (`LoggedLocks`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Fold {
    pub live: Vec<Logged>,
    /// Settled grants that expired, not superseded since.
    pub lapsed: Vec<Logged>,
    /// Ids whose last fact is an expiry at the root.
    pub expired: Vec<u8>,
    pub returned: bool,
}

/// A node's own side of the log.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct OwnLog {
    /// Its rows not in the log (on its disk: a crash keeps them).
    pub journal: Vec<Rec>,
    /// Answers that wait for the commit of the id they name.
    pub waits: Vec<(u8, Msg)>,
    /// Crashed and not restarted.
    pub down: bool,
    /// Ghost: the last renewal of its live grant was given nothing, because
    /// the owner waited for a commit.
    pub starved: bool,
    /// A root's own view of its lease: it lists a backup.
    pub lists: bool,
    /// A lease's holder: an epoch in which another node owns the hold
    /// carries its body. It answers nothing under that body again.
    pub yielded: bool,
    /// `word_lists_moving`: what this root moved to the present generation.
    pub moved: Vec<Grant>,
}

/// A backup the lease lists. Rows are counted from the first the log lacks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Member {
    pub node: u8,
    /// Rows of the root's journal it holds.
    pub have: u8,
    /// `LateProof::Tail`: the journal's length when the first append that
    /// names it a member was built. `None`: no such append yet.
    pub tip: Option<u8>,
    /// `LateProof::Tail`: it accepted an epoch in this tenure.
    pub epoch_seen: bool,
}

/// Plan 46 stage 3: the log of `X`'s lock rows (`lock_state_in_log`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LockLog {
    /// The segments, folded.
    pub fold: Fold,
    pub nodes: Vec<OwnLog>,
    /// The backups the lease lists.
    pub listed: Vec<Member>,
    /// `LateProof::Tail`: backups the lease does not list (yet, or any more),
    /// whose candidacy stands with its tip and its tail.
    pub candidates: Vec<Member>,
    pub lists: u8,
    pub unlists: u8,
    pub holds: u8,
    /// `wait_bound`: answers refused so far, `MAX_REFUSALS` at most (a refused
    /// request may be sent again, for a new id each time).
    pub refusals: u8,
    /// `split_moves`: what was left of each grant when it was measured.
    pub measured: Option<Vec<(u8, i16)>>,
    /// `late_generation_rows`: the move row of an ended generation.
    pub stale: Vec<Logged>,
    /// An epoch's hold is open, its owner this node (alive or not).
    pub hold: Option<u8>,
    /// The listed members accepted a proposal that carries the register's
    /// present body; it is not activated yet.
    pub accepted: bool,
    pub proposed: bool,
    /// A hold carried the register's present body.
    pub body_held: bool,
    pub crashes: u8,
    /// Ghost: an answer named an id with no committed row (its commit rule's
    /// own exceptions apart), or one that has ended.
    pub leaked: bool,
    pub saw: u32,
}

/// Another node was answered from the journal (the withdrawn option B).
pub const LOG_JOURNAL_ANSWER: u32 = 1;
/// A takeover or an end lost the row of a grant that had been answered.
pub const LOG_ANSWERED_ROW_LOST: u32 = 2;
/// A deposed owner that did not know it answered from its journal.
pub const LOG_DEPOSED_ANSWER: u32 = 4;
/// An owner restarted and claimed its lease again.
pub const LOG_RESTARTED: u32 = 8;
/// A successor's log had a row whose ship its owner never learned of.
pub const LOG_TAIL_LANDED: u32 = 16;
/// A rotation was installed at its holder.
pub const LOG_ROTATED: u32 = 32;
/// An answer waited for its commit and then left.
pub const LOG_WAITED: u32 = 64;
/// A generation was abandoned while a grant was honoured.
pub const LOG_ABANDONED_HONOURED: u32 = 128;
/// The hold's lease was claimed after its owner's retirement.
pub const LOG_HOLD_CLAIMED: u32 = 256;
/// A successor used the old root's final word.
pub const LOG_WORD_USED: u32 = 512;
/// A word named a grant that conflicts with an installed record.
pub const LOG_WORD_CONFLICT: u32 = 1024;
/// An answer left on one member's word, under a hold.
pub const LOG_HOLD_ANSWER: u32 = 2048;
/// A waiting answer was bound to a later request.
pub const LOG_REBOUND: u32 = 4096;
/// The commit rule changed (a listing, a hold) while an answer waited.
pub const LOG_RULE_CHANGED_WAITING: u32 = 8192;
/// See [`LockLog::refusals`].
const MAX_REFUSALS: u8 = 2;
/// A word named a grant that the log does not place at the root.
pub const LOG_WORD_UNPLACED: u32 = 131072;
/// A wait for a commit passed its bound.
pub const LOG_REFUSED: u32 = 65536;
/// A stream was taken over by its backup.
pub const LOG_STREAM_TAKEN: u32 = 16384;
/// A hold was open under a node other than the lease's holder.
pub const LOG_HELD_BY_ANOTHER: u32 = 32768;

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
    /// A renewal of `old` answered with the id the owner's record has now
    /// (ADR-86, ADR-89).
    Rotated {
        to: u8,
        old: u8,
        id: u8,
        sent: i16,
        ttl: i16,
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
/// A late renewal admitted by a table kept over the node's own release.
pub const SAW_LATE_AFTER_RELEASE: u32 = 1 << 31;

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
    /// Plan 46 stage 3 (`None` without `lock_state_in_log`; boxed so that the
    /// other configurations' states do not grow).
    pub log: Option<Box<LockLog>>,
    /// `resend_note_to_successor`: the note the delegate keeps, and the root
    /// it sent it to.
    pub note: Option<Box<(u8, Vec<Grant>)>>,
    /// Ghost: a re-sent note installed a grant at a successor.
    pub note_installed: bool,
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
        if self.holds_epoch(i) {
            return !self.yielded(i);
        }
        let Some((epoch, expires_h, _)) = self.nodes[i].lease else {
            return false;
        };
        self.honour(cfg, i) < expires_h - cfg.lease_margin
            && !self.yielded(i)
            && self.reg.holder == i as u8
            && self.reg.epoch == epoch
    }

    /// Node `i` believes it holds a usable root lease (its own honour
    /// clock, no look at the register: a lock grant is not a log append, so
    /// nothing but the lease discipline and the probe fences a deposed
    /// root).
    fn believes_root(&self, cfg: &LockModel, i: usize) -> bool {
        if self.holds_epoch(i) {
            return !self.yielded(i);
        }
        let Some((_, expires_h, _)) = self.nodes[i].lease else {
            return false;
        };
        self.honour(cfg, i) < expires_h - cfg.lease_margin && !self.yielded(i)
    }

    /// `believes_root`, and by its own table the stream is not out.
    fn serves_as_root(&self, cfg: &LockModel, i: usize) -> bool {
        self.believes_root(cfg, i) && !self.nodes[i].away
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
                if !self.serves_as_root(cfg, i) || self.final_blocks(cfg, i) {
                    return None;
                }
                // Measured for a move: frozen until it is taken.
                if self.moving() && !(renewal && cfg.renew_while_moving) {
                    return None;
                }
                if self.holds_epoch(i) {
                    // No lease caps it (`lock_cap_ms` under `epoch_held`).
                    return Some(self.honour(cfg, i) + cfg.lock_ttl);
                }
                if self.fast_root(cfg, i)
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
            Owner::Root => self.serving_root(),
            Owner::Delegate(d) => d,
            Owner::Recalling(_) => NONE,
        }
    }

    /// Where node `i` sends lock traffic: a node that believes itself
    /// the root asks itself (it learns of a deposition only by probing);
    /// any other node reads the register (an S3 GET) and the delegation
    /// table.
    fn owner_for(&self, cfg: &LockModel, i: usize) -> u8 {
        if self.owner == Owner::Root && self.serves_as_root(cfg, i) {
            return i as u8;
        }
        self.current_owner()
    }

    /// Where node `i` renews: as `owner_for`, except that under
    /// `cached_owner` a node that is not the root renews at the owner
    /// that last answered it, while it has one.
    fn renew_target(&self, cfg: &LockModel, i: usize) -> u8 {
        if self.owner == Owner::Root && self.serves_as_root(cfg, i) {
            return i as u8;
        }
        if cfg.cached_owner && self.nodes[i].cached != NONE {
            return self.nodes[i].cached;
        }
        self.current_owner()
    }

    /// Node `i`, the register's holder, renews its lease.
    fn renew_lease(&mut self, cfg: &LockModel, i: usize) {
        // Three stamps of one instant: the register's (wall), the holder's
        // own (honour: what it honours the lease until; wait: what its beats
        // name).
        self.reg.expires = self.wall(cfg, i) + cfg.lease_ttl;
        self.reg.expires_w = self.wait(cfg, i) + cfg.lease_ttl;
        self.nodes[i].lease = Some((
            self.reg.epoch,
            self.honour(cfg, i) + cfg.lease_ttl,
            self.wait(cfg, i) + cfg.lease_ttl,
        ));
        self.nodes[i].last_probe = self.honour(cfg, i);
        // Another body, which no hold has carried.
        if let Some(l) = self.log.as_mut() {
            l.body_held = false;
            l.accepted = false;
            l.proposed = false;
            l.nodes[i].yielded = false;
        }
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

    /// ... and every exit of it refuses (`lock_final_blocks`).
    fn final_blocks(&self, cfg: &LockModel, i: usize) -> bool {
        cfg.late_proof != LateProof::WordThenAnswer
            && self.final_sent(cfg, i)
            && !(cfg.hold_lifts_block && self.holds_epoch(i))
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
        for g in dead {
            self.journal(h, Rec::Expire(g.id));
            // (Under a newer id of its node the old one is dead, not lapsed.)
            let replaced = cfg.lock_state_in_log
                && self.nodes[h]
                    .table
                    .iter()
                    .any(|e| e.node == g.node && e.id > g.id);
            if cfg.late_reclaim && g.settled && !replaced {
                self.remember(h, g);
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
        if self.owner != Owner::Root || !self.fast_root(cfg, h) || self.nodes[h].marked {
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
        // Plan 46 stage 3 §3.3: the old record goes when the new one's row
        // commits (`State::commit`, `State::leave`).
        if !cfg.lock_state_in_log {
            self.nodes[h].table.retain(|g| g.node != node);
        } else if cfg.swap_at_mint {
            self.end_older(cfg, h, node, id);
        }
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
        if cfg.lock_state_in_log {
            // Issued when its answer leaves (`State::leave`).
            let settled = cfg.late_reclaim;
            self.journal_grant(
                cfg,
                h,
                Logged {
                    id,
                    node,
                    mode,
                    settled,
                },
            );
        } else {
            self.issued.push((id, node, mode));
        }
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
            let reply = Msg::LockReply {
                to: node,
                from: if cfg.cached_owner { h as u8 } else { NONE },
                sent,
                ok: Some((id, mode, ttl)),
            };
            self.answer(cfg, h, id, reply);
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
        self.forget_released(cfg, i, c.id);
        let to = self.owner_for(cfg, i);
        if to != NONE {
            self.send(Msg::Released {
                to,
                from: i as u8,
                id: c.id,
            });
        }
    }

    /// Node `i` released `id`: no answer still on its way installs it.
    fn forget_released(&mut self, cfg: &LockModel, i: usize, id: u8) {
        let ids = &mut self.nodes[i].released;
        if cfg.lock_state_in_log && !cfg.installs_released_ids && !ids.contains(&id) {
            ids.push(id);
            ids.sort_unstable();
        }
    }

    /// The owner `h` stops being one: its table and parks are gone.
    fn depose_owner(&mut self, h: usize) {
        if matches!(self.owner, Owner::Delegate(d) | Owner::Recalling(d) if d as usize == h) {
            // Its table is its own stream's, which outlives its root tenure.
            return;
        }
        self.nodes[h].table.clear();
        self.nodes[h].lapsed.clear();
        self.nodes[h].parks.clear();
        self.nodes[h].floor = None;
        if let Some(l) = self.log.as_mut() {
            l.nodes[h] = OwnLog::default();
            if self.reg.holder as usize == h {
                l.measured = None;
            }
        }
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
        for g in &t {
            // (Whatever enters a table supersedes, `LockTables::supersede`.)
            self.supersede(cfg, h, g.node, g.mode);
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
    // ---- plan 46 stage 3 ----
    /// Owner `h` ships its journal, up to and with its first grant row.
    Commit(u8),
    /// The lease lists node `k` as a backup.
    List(u8),
    /// The lease drops it.
    Unlist(u8),
    /// Member `k` takes the next rows of the root's journal, up to and with a
    /// grant row, and says so. The first after its listing names the journal's
    /// tip, whether or not all of it comes.
    Append(u8),
    /// `LateProof::Tail`: node `k` becomes a candidate, by an append that
    /// names it a member, before the lease lists it.
    Candidate(u8),
    /// The root and its listed members accept an epoch's proposal, which the
    /// root's claim lets carry its lease's body.
    EpochPropose,
    /// It is activated, however late; node `o` owns the hold.
    EpochOpen(u8),
    /// The bound of a wait for a commit passes at owner `h`.
    RefuseWait(u8),
    /// The crashed holder is back as the owner of an open epoch's hold.
    Resume(u8),
    /// A silent delegate's stream is taken over by its backup.
    StreamTakeover(u8),
    /// A takeover by node `i` under `ack=s3`: the log has the first `k` rows
    /// of the old root's journal, which that root never learned.
    TakeoverTail(u8, u8),
    /// `RecallByTtl`, with `k` rows of the delegate's journal in the log.
    RecallByTtlTail(u8),
    /// `split_moves`: the root measures the grants it is about to move.
    Measure(u8),
    /// `late_generation_rows`: the ended generation's move row lands.
    LandStale,
    /// Node `i` dies: its grants, its tables and its lease are gone, its
    /// journal and its restart horizon are on its disk.
    Crash(u8),
    /// The crashed holder of the register is back and claims its lease again.
    Restart(u8),
    /// The epoch closes: S3 is back, its owner's register renewed.
    EpochClose(u8),
    /// The delegate sends its unacknowledged release note to the new root.
    ResendNote,
}

impl Model for LockModel {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        if let Some(s) = &self.starts_from {
            return vec![State::clone(s)];
        }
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
    fn initial_log(&self, h: usize) -> LockLog {
        let member = |&node: &u8| Member {
            node,
            have: 0,
            tip: Some(0),
            epoch_seen: false,
        };
        LockLog {
            fold: Fold::default(),
            nodes: (0..self.n())
                .map(|i| OwnLog {
                    lists: self.listed_start && i == h,
                    ..OwnLog::default()
                })
                .collect(),
            listed: if self.listed_start {
                self.backups.iter().map(member).collect()
            } else {
                Vec::new()
            },
            candidates: Vec::new(),
            lists: 0,
            unlists: 0,
            holds: 0,
            refusals: 0,
            measured: None,
            stale: Vec::new(),
            hold: self.epoch_of_one.then_some(h as u8),
            accepted: false,
            proposed: false,
            body_held: self.epoch_of_one,
            crashes: 0,
            leaked: false,
            saw: 0,
        }
    }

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
                released: Vec::new(),
                table: Vec::new(),
                parks: Vec::new(),
                floor: None,
                last_probe: 0,
                dtenure: None,
                dgen: None,
                away: false,
                dmine: None,
                handed: Vec::new(),
                handoff_sent: false,
                moved_seen: Vec::new(),
                mirror: Mirrored::default(),
                mirror_ver: 0,
                marked: false,
                dropped: 0,
                kept: None,
                from_kept: false,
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
            log: self
                .lock_state_in_log
                .then(|| Box::new(self.initial_log(h))),
            note: None,
            note_installed: false,
        };
        state.refresh_certs(self, None);
        state
    }

    fn actions_of(&self, s: &State, actions: &mut Vec<Action>) {
        self.actions_core(s, actions);
        self.actions_log(s, actions);
        if s.violation.is_none()
            && s.note.as_ref().is_some_and(|n| n.0 != s.reg.holder)
            && s.owner == Owner::Root
            && s.usable_root(self, s.reg.holder as usize)
        {
            actions.push(Action::ResendNote);
        }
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
                if s.fast_root(self, i) && now_h - node.last_probe >= self.takeover_window {
                    actions.push(Action::Probe(iu));
                }
                if self.delegate != NONE
                    && s.owner == Owner::Root
                    && s.moves < self.max_moves
                    && (self.delegate != iu || self.own_stream)
                    && !self.split_moves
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
            } else if node.lease.is_some() && s.fast_root(self, i) && s.reg.holder != iu {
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
                && if self.lock_state_in_log {
                    s.may_speak(self, i)
                } else {
                    self.replicate && self.backup_for(i) != NONE && !s.believes_root(self, i)
                }
                && node.lease.is_some()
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
                        if self.retire_without_wait && s.is_down(s.reg.holder as usize) {
                            true
                        } else {
                            s.reg.holder != NONE
                                && s.seen[i].is_some_and(|(key, since)| {
                                    key == s.reg.key() && now - since >= self.lease_ttl
                                })
                        }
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
            let fast = s.reg.holder != iu
                && (self.backup_for(s.reg.holder as usize) == iu || s.is_listed(iu));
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
                        || matches!(m, Msg::RenewAck { to, .. } | Msg::Rotated { to, .. }
                            if *to == iu)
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
                        || matches!(m, Msg::RenewAck { to, .. } | Msg::Rotated { to, .. }
                            if *to == iu)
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
                    let waits = s.answer_waits(iu);
                    let again = self.resend_waiting
                        && matches!(node.op, NodeOp::Locking { sent, .. } if now_h > sent);
                    if !in_flight && (!waits || again) && owner_ready {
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
        // What the log has of the replaced owner's rows, and whether a
        // claimant may take that for all of them.
        let mut claim = Claim::Unproven;
        let action = match action {
            Action::Takeover(i) => {
                claim = s.claim_log(self, i, 0);
                action
            }
            Action::TakeoverTail(i, k) => {
                claim = s.claim_log(self, i, k);
                Action::Takeover(i)
            }
            Action::RecallByTtlTail(k) => {
                if let Owner::Delegate(d) | Owner::Recalling(d) = s.owner {
                    s.land(d as usize, k as usize);
                    s.saw_log(LOG_TAIL_LANDED);
                }
                Action::RecallByTtl
            }
            a => a,
        };
        match action {
            // (Rewritten above.)
            Action::TakeoverTail(..) | Action::RecallByTtlTail(_) => return None,
            Action::Commit(h) => s.commit(self, h as usize, false),
            Action::List(k) => s.list(self, k),
            Action::Append(k) => s.append(self, k),
            Action::Unlist(k) => s.unlist(self, k),
            Action::Candidate(k) => s.candidate(self, k),
            Action::EpochPropose => {
                let l = s.log.as_mut()?;
                l.proposed = true;
                l.accepted = true;
                l.holds += 1;
            }
            Action::EpochOpen(o) => s.epoch_open(self, o as usize),
            Action::RefuseWait(h) => s.refuse_wait(h as usize),
            Action::Resume(h) => s.resume(self, h as usize),
            Action::StreamTakeover(k) => s.stream_takeover(self, k as usize),
            Action::ResendNote => s.resend_note(self),
            Action::Measure(_) => {
                let r = s.reg.holder as usize;
                let now = s.wait(self, r);
                let left = s.nodes[r].table.iter().map(|g| (g.id, g.until - now));
                let left = left.collect();
                s.log.as_mut()?.measured = Some(left);
            }
            Action::LandStale => s.land_stale(self),
            Action::Crash(i) => s.crash(self, i as usize),
            Action::Restart(i) => s.restart(self, i as usize),
            Action::EpochClose(h) => {
                s.epoch_close(self, h as usize);
            }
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
                s.renew_lease(self, i as usize);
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
                let permitted = prev.holder != i as u8
                    && (self.backup_for(prev.holder as usize) == i as u8 || s.is_listed(i as u8));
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
                // A claimant that is the stream's delegate serves on from its
                // own records, beside what it installs
                // (`Core::lock_install_mirror` adds to the table).
                let own =
                    matches!(s.owner, Owner::Delegate(d) | Owner::Recalling(d) if d as usize == i)
                        .then(|| {
                            let n = &mut s.nodes[i];
                            (
                                std::mem::take(&mut n.table),
                                n.lapsed.clone(),
                                n.parks.clone(),
                                n.floor,
                            )
                        });
                s.nodes[i].parks.clear();
                s.nodes[i].lapsed.clear();
                s.nodes[i].from_final = false;
                s.nodes[i].from_kept = false;
                s.nodes[i].floor = None;
                // The delegation, if any, is inherited as is (M11): the
                // delegate keeps owning `X` under the new root.
                s.nodes[i].dgen = s.nodes[prev.holder as usize].dgen;
                s.nodes[prev.holder as usize].dgen = None;
                s.nodes[prev.holder as usize].away =
                    s.owner != Owner::Root && !self.deposed_root_serves_returned;
                s.nodes[i].away = false;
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
                // (The grace on what was dropped runs as without this.)
                if let Some((body, table, lapsed)) = s.nodes[i].kept.take() {
                    let same = (prev.holder, prev.epoch, prev.expires_w) == body;
                    if same || self.released_table == ReleasedTable::KeptForAny {
                        s.nodes[i].table = table;
                        s.nodes[i].lapsed = lapsed;
                        s.nodes[i].from_kept = true;
                    }
                }
                s.log_takeover(self, i, prev, fast, claim);
                if let Some((table, lapsed, parks, floor)) = own {
                    let n = &mut s.nodes[i];
                    let known = |g: &Grant| !table.iter().chain(&lapsed).any(|e| e.id == g.id);
                    n.table.retain(known);
                    n.lapsed.retain(known);
                    n.table.extend(table);
                    n.table.sort();
                    n.lapsed.extend(lapsed);
                    n.lapsed.sort();
                    n.parks = parks;
                    n.floor = n.floor.max(floor);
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
                if self.lock_state_in_log {
                    s.speak(self, h, key);
                    return Some(s);
                }
                let to = self.backup_for(h);
                let now = s.wait(self, h);
                s.nodes[h].final_for = Some(key);
                s.nodes[h].mirror_ver = s.nodes[h].mirror_ver.wrapping_add(1);
                let ver = s.nodes[h].mirror_ver;
                let mut table = Vec::new();
                let mut lapsed = s.nodes[h].lapsed.clone();
                if s.unlisted_stream(self, h) {
                    lapsed.clear();
                    let live = s.nodes[h].table.iter().filter(|g| g.until > now);
                    table.extend(live.map(|g| Grant {
                        settled: false,
                        ..*g
                    }));
                }
                let listed = !s.unlisted_stream(self, h);
                for g in s.nodes[h].table.iter().filter(|_| listed) {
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
                    if self.lock_state_in_log {
                        // All of them at once, each a row: a park served after
                        // the first may be granted over the others.
                        s.drop_expired(self, h);
                    } else if self.late_reclaim && g.settled {
                        s.remember(h, g);
                    }
                    s.grant_done(self, h, g.id);
                }
            }
            Action::Delegate(d) => {
                let d = d as usize;
                let r = s.reg.holder as usize;
                // Plan 46 stage 3: the `LockMove` row in the root's
                // `DelegateNode` transaction, behind every earlier row; the
                // delegate serves from the applied row. One step here: nobody
                // serves between the append and the apply.
                s.commit(self, r, true);
                s.fold_moved();
                s.moves += 1;
                s.saw |= SAW_MOVE;
                let table = std::mem::take(&mut s.nodes[r].table);
                if self.word_lists_moving {
                    s.log.as_mut()?.nodes[r].moved = table.clone();
                }
                if !self.delegation_keeps_lapsed {
                    s.nodes[r].lapsed.clear();
                }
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
                        let measured = s.log.as_mut().and_then(|l| l.measured.take());
                        let carry = match measured {
                            Some(left) => left,
                            None => s.carry_of(self, r, &table),
                        };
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
                s.log_generation_end(self, d as usize);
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
                s.install_from_fold(self, r);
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
                // (A release drains the journal first.)
                s.commit(self, i, true);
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
                if self.released_table != ReleasedTable::Dropped {
                    let body = (s.reg.holder, s.reg.epoch, s.reg.expires_w);
                    let n = &s.nodes[i];
                    s.nodes[i].kept = Some((body, n.table.clone(), n.lapsed.clone()));
                }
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
        if self.lock_state_in_log && !self.commit_lag {
            for h in 0..s.nodes.len() {
                if s.can_commit(h) {
                    s.commit(self, h, true);
                }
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
            // Plan 46 stage 3 (O2): every id an answer names is committed and
            // has not ended. What an owner without a group answers at once is
            // excepted by class and witnessed below.
            Property::always("no_uncommitted_id_named", |_, s: &State| {
                s.log.as_ref().is_none_or(|l| !l.leaked)
            }),
            // Plan 46 stage 3 (O1): the owner's records are the fold of the
            // log plus its journal.
            Property::always("table_matches_log", |_, s: &State| s.table_matches_log()),
            // N2: a healthy holder's window ended because its owner waited for
            // a commit.
            Property::sometimes("lapsed_by_a_stalled_commit", |m: &LockModel, s: &State| {
                s.log.as_ref().is_some_and(|l| {
                    (0..s.nodes.len()).any(|i| {
                        l.nodes[i].starved
                            && s.nodes[i].held.is_some()
                            && s.nodes[i].cache.is_some_and(|c| !c.recalled)
                            && s.honoured(m, i).is_none()
                    })
                })
            }),
            Property::sometimes("note_resent", |_, s: &State| s.note_installed),
            Property::sometimes("crashed", |_, s: &State| {
                s.log.as_ref().is_some_and(|l| l.crashes > 0)
            }),
            Property::sometimes("journal_answer", |_, s: &State| {
                s.log_saw(LOG_JOURNAL_ANSWER)
            }),
            Property::sometimes("answered_row_lost", |_, s: &State| {
                s.log_saw(LOG_ANSWERED_ROW_LOST)
            }),
            Property::sometimes("deposed_journal_answer", |_, s: &State| {
                s.log_saw(LOG_DEPOSED_ANSWER)
            }),
            Property::sometimes("owner_restarted", |_, s: &State| s.log_saw(LOG_RESTARTED)),
            Property::sometimes("tail_landed", |_, s: &State| s.log_saw(LOG_TAIL_LANDED)),
            Property::sometimes("rotated", |_, s: &State| s.log_saw(LOG_ROTATED)),
            Property::sometimes("waited_for_commit", |_, s: &State| s.log_saw(LOG_WAITED)),
            Property::sometimes("abandoned_honoured", |_, s: &State| {
                s.log_saw(LOG_ABANDONED_HONOURED)
            }),
            Property::sometimes("hold_claimed", |_, s: &State| s.log_saw(LOG_HOLD_CLAIMED)),
            Property::sometimes("word_used", |_, s: &State| s.log_saw(LOG_WORD_USED)),
            Property::sometimes("word_unplaced", |_, s: &State| s.log_saw(LOG_WORD_UNPLACED)),
            Property::sometimes("word_conflict", |_, s: &State| s.log_saw(LOG_WORD_CONFLICT)),
            Property::sometimes("wait_refused", |_, s: &State| s.log_saw(LOG_REFUSED)),
            Property::sometimes("stream_taken", |_, s: &State| s.log_saw(LOG_STREAM_TAKEN)),
            Property::sometimes("held_by_another", |_, s: &State| {
                s.log_saw(LOG_HELD_BY_ANOTHER)
            }),
            Property::sometimes("hold_answer", |_, s: &State| s.log_saw(LOG_HOLD_ANSWER)),
            Property::sometimes("rebound", |_, s: &State| s.log_saw(LOG_REBOUND)),
            Property::sometimes("rule_changed_waiting", |_, s: &State| {
                s.log_saw(LOG_RULE_CHANGED_WAITING)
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
            Property::sometimes("late_after_release", |_, s: &State| {
                s.saw & SAW_LATE_AFTER_RELEASE != 0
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
        | Msg::Rotated { to, .. }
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
        let fast = self.fast_root(cfg, i);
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
    if s.is_down(msg_to(&m) as usize) {
        return;
    }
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
            if s.rebind(cfg, h, from, mode, sent) {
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
            if s.nodes[i].released.contains(&id) {
                // `SendLock` asks again.
                return;
            }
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
                        s.forget_released(cfg, i, id);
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
            let node = &s.nodes[h];
            if node.table.iter().chain(&node.lapsed).any(|g| g.id == id) {
                s.journal(h, Rec::Release(id));
            }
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
                    s.journal(h, Rec::Grant(logged(&g)));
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
                if matches!(outcome, RenewOutcome::Ok(..)) && s.nodes[h].from_kept {
                    s.saw |= SAW_LATE_AFTER_RELEASE;
                }
                s.drop_expired(cfg, h);
                let ack = Msg::RenewAck {
                    to: from,
                    from: answering,
                    id,
                    sent,
                    outcome,
                };
                s.answer(cfg, h, id, ack);
                return;
            }
            s.drop_expired(cfg, h);
            if s.renew_rotated(cfg, h, from, id, mode, sent, ttl) {
                return;
            }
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
                let others = s.nodes[h].table.iter().filter(|g| g.node == from);
                for other in others.map(|g| g.id).collect::<Vec<u8>>() {
                    s.journal(h, Rec::Release(other));
                }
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
                s.journal(
                    h,
                    Rec::Grant(Logged {
                        id,
                        node: from,
                        mode,
                        settled: false,
                    }),
                );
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
            let ack = Msg::RenewAck {
                to: from,
                from: answering,
                id,
                sent,
                outcome,
            };
            s.answer(cfg, h, id, ack);
        }
        Msg::Rotated {
            to,
            old,
            id,
            sent,
            ttl,
        } => {
            let i = to as usize;
            let Some(c) = s.nodes[i].cache.filter(|c| c.id == old) else {
                // Released or lost meanwhile: never installed, outwaited.
                return;
            };
            let recalled = s.nodes[i].pending_recalls.contains(&id);
            s.nodes[i].pending_recalls.clear();
            s.nodes[i].cache = Some(Cache {
                id,
                until: c.until.max(sent + ttl - cfg.node_margin),
                renew_at: c.renew_at.max(sent + ttl / 2),
                recalled: c.recalled || recalled,
                ..c
            });
            if let Some(l) = s.log.as_mut() {
                l.nodes[i].starved = false;
                l.saw |= LOG_ROTATED;
            }
            if recalled && s.nodes[i].held.is_none() {
                s.release_cache(cfg, i);
            }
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
                    if let Some(l) = s.log.as_mut() {
                        l.nodes[i].starved = false;
                    }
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
            // Plan 46 stage 3: the `LockMove` row in the release's own
            // transaction, behind every row of the stream (drained).
            s.commit(cfg, d, true);
            s.nodes[d].dmine = None;
            s.nodes[d].moved_seen.clear();
            s.nodes[d].dtenure = None;
            s.nodes[d].parks.clear();
            let table = std::mem::take(&mut s.nodes[d].table);
            s.nodes[d].lapsed.clear();
            let table = if cfg.move_state { table } else { Vec::new() };
            let carry = s.carry_of(cfg, d, &table);
            if cfg.resend_note_to_successor && !table.is_empty() {
                s.note = Some(Box::new((r, table.clone())));
            }
            if cfg.rowless_release {
                s.end_drained(cfg, r as usize);
                return;
            }
            if cfg.lock_state_in_log {
                s.returned_by_row(cfg, r as usize, table, &carry);
                return;
            }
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

// ------------------------------- plan 46 stage 3: the lock state in the log

fn logged(g: &Grant) -> Logged {
    Logged {
        id: g.id,
        node: g.node,
        mode: g.mode,
        settled: g.settled,
    }
}

impl Fold {
    fn apply(&mut self, r: Rec) {
        match r {
            Rec::Grant(g) => {
                self.lapsed
                    .retain(|e| e.node != g.node && !e.mode.conflicts(g.mode));
                self.live.retain(|e| e.id != g.id);
                self.expired.retain(|e| *e != g.id);
                self.live.push(g);
                self.live.sort();
            }
            Rec::Returned => self.returned = true,
            Rec::Release(id) => {
                self.live.retain(|e| e.id != id);
                self.lapsed.retain(|e| e.id != id);
                self.expired.retain(|e| *e != id);
            }
            Rec::Expire(id) => {
                if let Some(at) = self.live.iter().position(|e| e.id == id) {
                    let g = self.live.remove(at);
                    self.expired.push(id);
                    self.expired.sort_unstable();
                    if g.settled {
                        self.lapsed.push(g);
                        self.lapsed.sort();
                    }
                }
            }
        }
    }

    /// Nothing proves this fold holds every answer: identities only, no
    /// continuity, so no late renewal of a live or a lapsed grant.
    fn unsettle(&mut self) {
        self.lapsed.clear();
        for g in self.live.iter_mut() {
            g.settled = false;
        }
    }
}

impl LockModel {
    fn actions_log(&self, s: &State, actions: &mut Vec<Action>) {
        let Some(l) = s.log.as_deref() else {
            return;
        };
        if s.violation.is_some() {
            return;
        }
        let holder = s.reg.holder as usize;
        let serving = s.serving_root() as usize;
        let open_hold = l.hold.is_some_and(|o| !l.nodes[o as usize].down);
        // A dead node claims nothing; a hold is not replaced while its owner
        // lives, and then by one of its members, not by the holder that
        // yielded its lease to it.
        actions.retain(|a| match a {
            Action::Takeover(i) | Action::Observe(i) => {
                !l.nodes[*i as usize].down
                    && !open_hold
                    && (l.hold.is_none()
                        || l.listed.is_empty()
                        || (s.is_listed(*i) && *i as usize != holder))
            }
            Action::RenewLease(i) | Action::Probe(i) | Action::Release(i) => {
                !s.holds_epoch(*i as usize)
            }
            _ => true,
        });
        let rows = |h: usize| l.nodes[h].journal.len() as u8;
        let mut more = Vec::new();
        for a in actions.iter() {
            match a {
                Action::Takeover(i) if s.owner == Owner::Root && *i as usize != holder => {
                    if !s.is_listed(*i) && !s.reg.released && self.backup_for(holder) == *i {
                        more.extend((1..=rows(holder)).map(|k| Action::TakeoverTail(*i, k)));
                    }
                }
                Action::RecallByTtl => {
                    if let Owner::Delegate(d) | Owner::Recalling(d) = s.owner {
                        more.extend((1..=rows(d as usize)).map(Action::RecallByTtlTail));
                    }
                }
                _ => {}
            }
        }
        actions.extend(more);
        if !l.stale.is_empty() && s.owner == Owner::Root && !l.nodes[holder].down {
            actions.push(Action::LandStale);
        }
        let root_live = s.usable_root(self, serving) && !s.reg.released;
        if root_live && s.owner == Owner::Root {
            for m in l.listed.iter().filter(|m| m.node as usize != serving) {
                if !l.nodes[m.node as usize].down
                    && (m.have < rows(serving) || (m.tip.is_none() && self.judges_tails()))
                {
                    actions.push(Action::Append(m.node));
                }
                if !open_hold && l.unlists < self.max_unlists {
                    actions.push(Action::Unlist(m.node));
                }
            }
            for &k in &self.backups {
                if !s.is_listed(k)
                    && !l.nodes[k as usize].down
                    && l.lists < self.max_lists
                    && k as usize != holder
                    && serving == holder
                {
                    actions.push(Action::List(k));
                    if self.judges_tails() && !l.candidates.iter().any(|m| m.node == k) {
                        actions.push(Action::Candidate(k));
                    }
                }
            }
        }
        if matches!(s.owner, Owner::Root | Owner::Delegate(_))
            && l.hold.is_none()
            && !s.reg.released
            && !l.listed.is_empty()
            && !l.nodes[holder].down
            && l.listed.iter().all(|m| !l.nodes[m.node as usize].down)
        {
            if l.proposed {
                actions.push(Action::EpochOpen(s.reg.holder));
                if self.hold_by_another && s.owner == Owner::Root {
                    actions.extend(l.listed.iter().map(|m| Action::EpochOpen(m.node)));
                }
            } else if l.holds < self.max_holds && s.claims_body(self, holder) {
                actions.push(Action::EpochPropose);
            }
        }
        if let (Owner::Delegate(d), Some(k)) = (s.owner, self.stream_backup) {
            let silent = l.nodes[d as usize].down || s.owner_until(self, d as usize).is_none();
            if silent && k != d && s.moves < self.max_moves {
                actions.push(Action::StreamTakeover(k));
            }
        }
        if root_live && s.owner == Owner::Root && self.split_moves && s.moves < self.max_moves {
            actions.push(if l.measured.is_some() {
                Action::Delegate(self.delegate)
            } else {
                Action::Measure(self.delegate)
            });
        }
        for i in 0..self.n() {
            let iu = i as u8;
            if self.commit_lag && !self.s3_away && !l.nodes[i].journal.is_empty() && s.can_commit(i)
            {
                actions.push(Action::Commit(iu));
            }
            if self.wait_bound
                && l.refusals < MAX_REFUSALS
                && l.nodes[i].waits.iter().any(|(_, m)| names_a_mint(m))
            {
                actions.push(Action::RefuseWait(iu));
            }
            if l.crashes < self.max_crashes
                && !l.nodes[i].down
                && self.crash_node.is_none_or(|c| c == iu)
            {
                actions.push(Action::Crash(iu));
            }
        }
        for m in l.listed.iter().filter(|m| m.node as usize != holder) {
            if l.nodes[m.node as usize].down && l.hold != Some(m.node) {
                actions.push(Action::Restart(m.node));
            }
        }
        if l.nodes[holder].down
            && l.hold.is_none_or(|o| o as usize == holder)
            && !s.reg.released
            && s.reg.epoch <= self.max_epoch
        {
            actions.push(Action::Restart(s.reg.holder));
        }
        if self.resume_in_hold
            && l.nodes[holder].down
            && l.holds < self.max_holds
            && l.hold.is_none()
            && !s.reg.released
            && s.owner == Owner::Root
        {
            actions.push(Action::Resume(s.reg.holder));
        }
        if let Some(o) = l.hold.filter(|_| open_hold) {
            actions.push(Action::EpochClose(o));
        }
    }

    fn judges_tails(&self) -> bool {
        self.late_proof == LateProof::Tail
    }
}

impl State {
    fn log_saw(&self, bit: u32) -> bool {
        self.log.as_ref().is_some_and(|l| l.saw & bit != 0)
    }

    fn saw_log(&mut self, bit: u32) {
        if let Some(l) = self.log.as_mut() {
            l.saw |= bit;
        }
    }

    fn is_down(&self, i: usize) -> bool {
        self.log.as_ref().is_some_and(|l| l.nodes[i].down)
    }

    /// Node `i` is the live owner of an epoch's hold.
    fn holds_epoch(&self, i: usize) -> bool {
        self.log
            .as_ref()
            .is_some_and(|l| l.hold == Some(i as u8) && !l.nodes[i].down)
    }

    /// Who serves the root's table: the owner of an epoch's hold, else the
    /// lease's holder.
    fn serving_root(&self) -> u8 {
        self.log
            .as_ref()
            .and_then(|l| l.hold)
            .unwrap_or(self.reg.holder)
    }

    fn yielded(&self, i: usize) -> bool {
        self.log.as_ref().is_some_and(|l| l.nodes[i].yielded)
    }

    /// The lease's holder lets an epoch carry its body: it holds it usably,
    /// and has not spoken for it.
    fn claims_body(&self, cfg: &LockModel, h: usize) -> bool {
        self.lease_key(h) == Some((self.reg.holder, self.reg.epoch, self.reg.expires_w))
            && !self.yielded(h)
            && self.believes_root(cfg, h)
            && !self.final_sent(cfg, h)
    }

    /// Whether root `i` may say its final word for the body it holds: its
    /// lease is no longer usable, and no hold ever carried the body.
    fn may_speak(&self, cfg: &LockModel, i: usize) -> bool {
        let Some(l) = self.log.as_deref() else {
            return false;
        };
        let closed = !self.believes_root(cfg, i) || cfg.late_proof == LateProof::WordThenAnswer;
        cfg.late_proof.speaks()
            && closed
            && (self.owner == Owner::Root
                || !l.nodes[i].moved.is_empty()
                || (cfg.word_lists_own_stream && self.owner == Owner::Delegate(i as u8)))
            && !self.holds_epoch(i)
            && !l.nodes[i].down
            && l.listed.iter().any(|m| m.node as usize != i)
            && (!l.body_held || cfg.late_proof == LateProof::SpeakAfterHold)
    }

    /// Generation 0 only: what `h` has is its own stream's, which it may serve
    /// again under the next root.
    fn unlisted_stream(&self, cfg: &LockModel, h: usize) -> bool {
        self.owner == Owner::Delegate(h as u8) && !cfg.word_lists_own_stream
    }

    /// Owner `h` refuses every answer that waits and drops the grants they name,
    /// each with a row: table and fold differ on an id only between a row and
    /// its commit.
    fn refuse_waits(&mut self, cfg: &LockModel, h: usize) {
        let Some(l) = self.log.as_mut() else {
            return;
        };
        for (id, _) in std::mem::take(&mut l.nodes[h].waits) {
            let table = &mut self.nodes[h].table;
            let Some(at) = table.iter().position(|g| g.id == id) else {
                continue;
            };
            table.remove(at);
            if !cfg.refused_rows_stand {
                l.nodes[h].journal.push(Rec::Release(id));
            }
        }
    }

    /// The final word of root `h` for body `key` (`lock_final_step`), one
    /// step: the exits close, the waiting answers are refused and their grants
    /// dropped, and what is settled is listed, expired or not.
    fn speak(&mut self, cfg: &LockModel, h: usize, key: Key) {
        self.nodes[h].final_for = Some(key);
        self.saw |= SAW_FINAL_SENT;
        self.nodes[h].mirror_ver = self.nodes[h].mirror_ver.wrapping_add(1);
        let ver = self.nodes[h].mirror_ver;
        if cfg.late_proof != LateProof::WordThenAnswer {
            self.refuse_waits(cfg, h);
        }
        let Some(l) = self.log.as_ref() else {
            return;
        };
        let to: Vec<u8> = l
            .listed
            .iter()
            .map(|m| m.node)
            .filter(|n| *n as usize != h)
            .collect();
        let node = &self.nodes[h];
        // Ids only: what the receiver makes of them is in its own table.
        let mut proven: Vec<Grant> = node
            .table
            .iter()
            .chain(&node.lapsed)
            .chain(&l.nodes[h].moved)
            .filter(|g| g.settled)
            .map(|g| stamped(&logged(g), 0))
            .collect();
        proven.sort();
        proven.dedup();
        for to in to {
            self.send(Msg::Mirror {
                to,
                ver,
                epoch: key.1,
                table: proven.clone(),
                lapsed: Vec::new(),
                final_for: Some(key),
            });
        }
    }

    fn is_listed(&self, i: u8) -> bool {
        self.log
            .as_ref()
            .is_some_and(|l| l.listed.iter().any(|m| m.node == i))
    }

    fn moving(&self) -> bool {
        self.log.as_ref().is_some_and(|l| l.measured.is_some())
    }

    /// Whether root `h` may be replaced before its lease ends, as it knows:
    /// it then answers within a window of a probe, its lease marked.
    fn fast_root(&self, cfg: &LockModel, h: usize) -> bool {
        cfg.fast_root(h) || self.log.as_ref().is_some_and(|l| l.nodes[h].lists)
    }

    /// An answer to node `i` waits at the present owner.
    fn answer_waits(&self, i: u8) -> bool {
        let o = self.current_owner();
        o != NONE
            && self.log.as_ref().is_some_and(|l| {
                l.nodes[o as usize]
                    .waits
                    .iter()
                    .any(|(_, m)| matches!(m, Msg::LockReply { to, .. } if *to == i))
            })
    }

    fn waits_for(&self, h: usize, id: u8) -> bool {
        self.log
            .as_ref()
            .is_some_and(|l| l.nodes[h].waits.iter().any(|(w, _)| *w == id))
    }

    /// Owner `h` journals grant `g`. The node's older record is ended by a row
    /// of its own, when the owner drops it.
    fn journal_grant(&mut self, cfg: &LockModel, h: usize, g: Logged) {
        if cfg.grant_row_ends_old {
            for id in self.older(h, g.node, g.id) {
                self.journal(h, Rec::Release(id));
            }
        }
        self.journal(h, Rec::Grant(g));
    }

    fn older(&self, h: usize, node: u8, id: u8) -> Vec<u8> {
        let table = self.nodes[h].table.iter();
        table
            .filter(|e| e.node == node && e.id < id)
            .map(|e| e.id)
            .collect()
    }

    /// Owner `h` drops the records of `node` that `id` replaces.
    fn end_older(&mut self, cfg: &LockModel, h: usize, node: u8, id: u8) {
        for old in self.older(h, node, id) {
            self.nodes[h].table.retain(|e| e.id != old);
            if !cfg.grant_row_ends_old {
                self.journal(h, Rec::Release(old));
            }
        }
    }

    /// Owner `h` writes a row into its journal.
    fn journal(&mut self, h: usize, r: Rec) {
        if let Some(l) = self.log.as_mut() {
            l.nodes[h].journal.push(r);
        }
    }

    /// Owner `h` can still ship: the claim of a newer epoch fences a deposed
    /// root's segment, an ended generation's rows lie past its end, and
    /// nothing reaches S3 while a hold is open.
    fn can_commit(&self, h: usize) -> bool {
        let Some(l) = self.log.as_deref() else {
            return false;
        };
        if l.nodes[h].down || l.hold.is_some() {
            return false;
        }
        match self.owner {
            Owner::Root => self.holds_register(h),
            Owner::Delegate(d) | Owner::Recalling(d) => d as usize == h,
        }
    }

    /// Root `h` would win a CAS on the register now.
    fn holds_register(&self, h: usize) -> bool {
        self.reg.holder as usize == h
            && !self.reg.released
            && self.nodes[h]
                .lease
                .is_some_and(|(e, ..)| e == self.reg.epoch)
    }

    /// The first `k` rows of `h`'s journal are in the log.
    fn land(&mut self, h: usize, k: usize) {
        let of_root = self.serving_root() as usize == h && self.owner == Owner::Root;
        let Some(l) = self.log.as_mut() else {
            return;
        };
        for r in l.nodes[h].journal.drain(..k) {
            l.fold.apply(r);
        }
        if of_root {
            for m in l.listed.iter_mut().chain(l.candidates.iter_mut()) {
                m.have = m.have.saturating_sub(k as u8);
                m.tip = m.tip.map(|t| t.saturating_sub(k as u8));
            }
        }
    }

    /// Owner `h` ships its journal, up to and with its first grant row (`all`:
    /// whole), and learns it. (A slow acknowledgement is an answer slow in
    /// transit; one never learned is `TakeoverTail`.)
    fn commit(&mut self, cfg: &LockModel, h: usize, all: bool) {
        let Some(l) = self.log.as_ref() else {
            return;
        };
        let rows = &l.nodes[h].journal;
        let n = if all {
            rows.len()
        } else {
            rows.iter()
                .position(|r| matches!(r, Rec::Grant(_)))
                .map_or(rows.len(), |at| at + 1)
        };
        // A shipped grant replaces the node's older record.
        let grants: Vec<Logged> = rows[..n]
            .iter()
            .filter_map(|r| match r {
                Rec::Grant(g) => Some(*g),
                Rec::Release(_) | Rec::Expire(_) | Rec::Returned => None,
            })
            .collect();
        for g in grants {
            if self.nodes[h].table.iter().any(|e| e.id == g.id) {
                self.end_older(cfg, h, g.node, g.id);
            }
        }
        self.land(h, n);
        if all && !cfg.drain_in_one_pass {
            // The releases those grants wrote behind themselves.
            let rest = self.log.as_ref().map_or(0, |l| l.nodes[h].journal.len());
            self.land(h, rest);
        }
        self.flush(cfg, h);
    }

    /// The lease names node `k` a backup.
    fn list(&mut self, cfg: &LockModel, k: u8) {
        let h = self.reg.holder as usize;
        // The write that makes the tenure sealable says what it stands on
        // (`mark_at_sealable`, L3).
        let duty = !self.nodes[h].table.is_empty() || self.nodes[h].floor.is_some();
        if cfg.mark_at_sealable && duty {
            self.reg.marked = true;
            self.nodes[h].marked = true;
        }
        if let Some(l) = self.log.as_mut() {
            // (A candidacy keeps its tip and its tail across a delisting.)
            let known = l.candidates.iter().position(|m| m.node == k);
            let member = known.map(|at| l.candidates.remove(at));
            l.listed.push(member.unwrap_or(Member {
                node: k,
                have: 0,
                tip: None,
                epoch_seen: false,
            }));
            l.lists += 1;
            l.nodes[h].lists = true;
        }
        // The CAS is a fresh proof of the tenure.
        self.nodes[h].last_probe = self.honour(cfg, h);
        self.rule_changed(cfg, h);
    }

    fn unlist(&mut self, cfg: &LockModel, k: u8) {
        let h = self.reg.holder as usize;
        if let Some(l) = self.log.as_mut() {
            let at = l.listed.iter().position(|m| m.node == k);
            if let Some(m) = at.map(|at| l.listed.remove(at)) {
                if cfg.judges_tails() {
                    l.candidates.push(m);
                }
            }
            l.unlists += 1;
            l.nodes[h].lists = !l.listed.is_empty();
        }
        self.nodes[h].last_probe = self.honour(cfg, h);
        self.rule_changed(cfg, h);
    }

    /// The first append that names node `k` a member, built before the lease
    /// lists it.
    fn candidate(&mut self, cfg: &LockModel, k: u8) {
        let h = self.reg.holder as usize;
        if let Some(l) = self.log.as_mut() {
            l.candidates.push(Member {
                node: k,
                have: 0,
                tip: None,
                epoch_seen: false,
            });
            let rows = &l.nodes[h].journal;
            if let Some(m) = l.candidates.last_mut() {
                m.take_rows(cfg, rows);
            }
        }
    }

    /// An epoch of the holder and every listed member opens; `o` owns its
    /// hold. When that is not the holder: the holder has yielded, `o` serves
    /// from the members' journals, nothing proven, behind a grace. (That an
    /// epoch's owner and whoever replaces it take that grace is the epoch
    /// protocol's, taken as given here: the register is marked.)
    fn epoch_open(&mut self, cfg: &LockModel, o: usize) {
        let h = self.reg.holder as usize;
        self.reg.marked = true;
        self.nodes[o].marked = true;
        let Some(l) = self.log.as_mut() else {
            return;
        };
        l.hold = Some(o as u8);
        l.proposed = false;
        l.body_held = true;
        if cfg.judges_tails() {
            for m in l.listed.iter_mut() {
                m.epoch_seen = true;
            }
        }
        if o == h {
            self.rule_changed(cfg, h);
            return;
        }
        l.saw |= LOG_HELD_BY_ANOTHER;
        self.refuse_waits(cfg, h);
        let Some(l) = self.log.as_mut() else {
            return;
        };
        for r in std::mem::take(&mut l.nodes[h].journal) {
            l.fold.apply(r);
        }
        l.fold.unsettle();
        l.nodes[h].yielded = true;
        l.nodes[o] = OwnLog {
            // One process names grants under a body: the one that wrote it.
            yielded: !cfg.transferee_names,
            ..OwnLog::default()
        };
        for m in l.listed.iter_mut() {
            m.have = 0;
        }
        l.listed.push(Member {
            node: h as u8,
            have: 0,
            tip: None,
            epoch_seen: false,
        });
        self.nodes[h].parks.clear();
        if cfg.late_proof != LateProof::SpeakAfterHold {
            // What it kept proves nothing once another node has granted.
            self.nodes[h].lapsed.clear();
            for g in self.nodes[h].table.iter_mut() {
                g.settled = false;
            }
        }
        self.install_from_fold(cfg, o);
        let bound = cfg.takeover_window + cfg.lock_ttl + 2 * cfg.seq_margin;
        self.nodes[o].floor = Some(self.wait(cfg, o) + bound);
        self.nodes[o].parks.clear();
    }

    /// The hold ends with S3 back: its owner has a new body, in a tenure of
    /// its own when it was not the lease's holder.
    fn epoch_close(&mut self, cfg: &LockModel, o: usize) {
        let h = self.reg.holder as usize;
        if let Some(l) = self.log.as_mut() {
            l.hold = None;
            if o != h {
                l.listed.clear();
                l.candidates.clear();
                l.nodes[h].lists = false;
            }
        }
        if o != h {
            self.nodes[h].lease = None;
            self.nodes[h].table.clear();
            self.reg.holder = o as u8;
            self.reg.epoch += 1;
            self.reg.marked = true;
        }
        self.renew_lease(cfg, o);
        self.flush(cfg, o);
    }

    fn rule_changed(&mut self, cfg: &LockModel, h: usize) {
        if let Some(l) = self.log.as_mut() {
            if !l.nodes[h].waits.is_empty() {
                l.saw |= LOG_RULE_CHANGED_WAITING;
            }
        }
        self.flush(cfg, h);
    }

    /// Member `k` takes the next rows and acknowledges them.
    fn append(&mut self, cfg: &LockModel, k: u8) {
        let h = self.serving_root() as usize;
        if let Some(l) = self.log.as_mut() {
            let rows = &l.nodes[h].journal;
            for m in l.listed.iter_mut().filter(|m| m.node == k) {
                m.take_rows(cfg, rows);
            }
        }
        self.flush(cfg, h);
    }

    /// Whether the row that made `id` is not committed under `h`'s present
    /// rule: neither in the log, nor on every listed member (under a hold, or
    /// `one_ack_commit`: on one).
    fn uncommitted(&self, cfg: &LockModel, h: usize, id: u8) -> bool {
        let Some(l) = self.log.as_deref() else {
            return false;
        };
        let Some(at) = l.nodes[h]
            .journal
            .iter()
            .rposition(|r| matches!(r, Rec::Grant(g) if g.id == id))
        else {
            return false;
        };
        let mut has = l
            .listed
            .iter()
            .filter(|m| m.node as usize != h)
            .map(|m| m.have as usize > at)
            .peekable();
        let on_group = self.owner == Owner::Root
            && self.serving_root() as usize == h
            && has.peek().is_some()
            && if l.hold.is_some() || cfg.one_ack_commit {
                has.any(|b| b)
            } else {
                has.all(|b| b)
            };
        !on_group
    }

    /// Under `h`'s present rule an answer to `to` rests on the journal alone.
    fn answers_from_journal(&self, cfg: &LockModel, h: usize, to: usize) -> bool {
        if to != h {
            return cfg.journal_answers;
        }
        let lists = self
            .log
            .as_ref()
            .is_some_and(|l| l.nodes[h].lists || (l.hold == Some(h as u8) && !l.listed.is_empty()));
        cfg.own_final && (!lists || cfg.own_exempt_under_group)
    }

    /// Owner `h` answers with `m`, which names grant `id`: at once when the
    /// id's row is committed or its rule needs no commit, else when it is.
    fn answer(&mut self, cfg: &LockModel, h: usize, id: u8, m: Msg) {
        let grants = !matches!(
            m,
            Msg::RenewAck {
                outcome: RenewOutcome::Lost | RenewOutcome::NotOwner,
                ..
            }
        );
        if !grants || !self.uncommitted(cfg, h, id) {
            self.leave(cfg, h, id, m, grants);
            return;
        }
        if self.answers_from_journal(cfg, h, msg_to(&m) as usize) {
            self.leave_from_journal(cfg, h, id, m);
            return;
        }
        let naive = cfg.answer_before_commit
            || (cfg.renewal_names_uncommitted && !matches!(m, Msg::LockReply { .. }));
        if let Some(l) = self.log.as_mut() {
            if naive {
                l.leaked = true;
            } else {
                l.nodes[h].waits.push((id, m));
                return;
            }
        }
        self.leave(cfg, h, id, m, true);
    }

    fn leave_from_journal(&mut self, cfg: &LockModel, h: usize, id: u8, m: Msg) {
        if msg_to(&m) as usize != h {
            self.saw_log(LOG_JOURNAL_ANSWER);
            if self.owner == Owner::Root && self.reg.holder as usize != h {
                self.saw_log(LOG_DEPOSED_ANSWER);
            }
        }
        self.leave(cfg, h, id, m, true);
    }

    /// Something committed at `h`, or its rule changed: the answers that need
    /// wait no longer leave; those whose grant has ended are dropped.
    fn flush(&mut self, cfg: &LockModel, h: usize) {
        let Some(l) = self.log.as_mut() else {
            return;
        };
        for (id, m) in std::mem::take(&mut l.nodes[h].waits) {
            let ended = !self.nodes[h].table.iter().any(|g| g.id == id);
            if ended && !cfg.leave_after_end {
                continue;
            }
            if !self.uncommitted(cfg, h, id) {
                self.saw_log(LOG_WAITED);
                if self.log.as_ref().is_some_and(|l| l.hold.is_some()) {
                    self.saw_log(LOG_HOLD_ANSWER);
                }
                self.leave(cfg, h, id, m, true);
            } else if self.answers_from_journal(cfg, h, msg_to(&m) as usize) {
                self.leave_from_journal(cfg, h, id, m);
            } else if let Some(l) = self.log.as_mut() {
                l.nodes[h].waits.push((id, m));
            }
        }
    }

    /// The answer leaves (`grants`: it opens or extends a window): from here on
    /// its node may act under the grant.
    fn leave(&mut self, cfg: &LockModel, h: usize, id: u8, m: Msg, grants: bool) {
        let node = msg_to(&m);
        if grants && self.log.is_some() {
            let record = self.nodes[h].table.iter().find(|g| g.id == id).copied();
            match record {
                Some(g) => {
                    // The holder is told of this id: an older one goes.
                    self.end_older(cfg, h, node, id);
                    if !matches!(m, Msg::RenewAck { .. })
                        && !self.issued.iter().any(|(e, ..)| *e == id)
                    {
                        self.issued.push((id, node, g.mode));
                        self.issued.sort_by_key(|e| e.0);
                    }
                }
                // It ended while the answer waited.
                None => {
                    if let Some(l) = self.log.as_mut() {
                        l.leaked = true;
                    }
                }
            }
        }
        self.send(m);
    }

    /// A request of `from` whose answer waits already: that answer is bound to
    /// it, and the record covers it.
    fn rebind(&mut self, cfg: &LockModel, h: usize, from: u8, mode: Mode, sent: i16) -> bool {
        if self.log.is_none() {
            return false;
        }
        let Some(until) = self.owner_until(cfg, h) else {
            return false;
        };
        let ttl = self.ttl_at(cfg, h, until);
        let covered = self.wait(cfg, h) + ttl + cfg.seq_margin;
        let Some(l) = self.log.as_mut().filter(|_| ttl > 0) else {
            return false;
        };
        for (id, m) in l.nodes[h].waits.iter_mut() {
            let Msg::LockReply {
                to,
                sent: bound,
                ok: Some((_, granted, window)),
                ..
            } = m
            else {
                continue;
            };
            let Some(g) = self.nodes[h].table.iter_mut().find(|g| g.id == *id) else {
                continue;
            };
            if *to != from || *granted != mode {
                continue;
            }
            *bound = sent;
            *window = ttl;
            if !cfg.rebind_without_until {
                g.until = g.until.max(covered);
            }
            l.saw |= LOG_REBOUND;
            return true;
        }
        false
    }

    /// A renewal of `id` where the owner's record of the node is, or becomes,
    /// another id (ADR-86, ADR-89). `false`: a plain renewal.
    #[allow(clippy::too_many_arguments)] // The renewal's fields, as delivered.
    fn renew_rotated(
        &mut self,
        cfg: &LockModel,
        h: usize,
        from: u8,
        id: u8,
        mode: Mode,
        sent: i16,
        ttl: i16,
    ) -> bool {
        if !cfg.lock_state_in_log || ttl <= 0 {
            return false;
        }
        let now = self.wait(cfg, h);
        let until = now + ttl + cfg.seq_margin;
        let rotated = |id_now: u8| Msg::Rotated {
            to: from,
            old: id,
            id: id_now,
            sent,
            ttl,
        };
        let known = self.nodes[h]
            .table
            .iter()
            .position(|g| g.id == id && g.node == from);
        let Some(at) = known else {
            // The record goes by a newer id: that one is named.
            let Some(g) = self.nodes[h]
                .table
                .iter_mut()
                .filter(|g| g.node == from && g.id > id && g.mode.covers(mode))
                .max_by_key(|g| g.id)
            else {
                return false;
            };
            g.until = g.until.max(until);
            let id_now = g.id;
            self.answer(cfg, h, id_now, rotated(id_now));
            if self.waits_for(h, id_now) {
                self.starve(from);
            }
            return true;
        };
        let g = self.nodes[h].table[at];
        let newer = self.nodes[h]
            .table
            .iter()
            .any(|e| e.node == from && e.id > id);
        if !cfg.rotate || g.recalled || newer || self.nodes[h].floor.is_some_and(|f| now < f) {
            return false;
        }
        let until = g.until.max(until);
        self.nodes[h].table[at].until = until;
        let new = self.grant(cfg, h, from, g.mode, ttl, now);
        // (Never sooner than the old record.)
        for e in self.nodes[h].table.iter_mut().filter(|e| e.id == new) {
            e.until = until;
        }
        self.answer(cfg, h, new, rotated(new));
        if self.waits_for(h, new) {
            if cfg.swap_at_mint || cfg.hold_whole_renewal {
                self.starve(from);
            } else {
                // Part 1 of the answer names the id whose row is committed.
                let from_owner = if cfg.cached_owner { h as u8 } else { NONE };
                self.answer(
                    cfg,
                    h,
                    id,
                    Msg::RenewAck {
                        to: from,
                        from: from_owner,
                        id,
                        sent,
                        outcome: RenewOutcome::Ok(ttl, false),
                    },
                );
            }
        }
        true
    }

    fn starve(&mut self, node: u8) {
        if let Some(l) = self.log.as_mut() {
            l.nodes[node as usize].starved = true;
        }
    }

    /// A `LockMove`: the live grants go to the receiver, the lapsed memory
    /// ends.
    fn fold_moved(&mut self) {
        if let Some(l) = self.log.as_mut() {
            l.fold.lapsed.clear();
            l.fold.expired.clear();
        }
    }

    /// The root applies the row that returned a drained stream's grants.
    fn returned_by_row(
        &mut self,
        cfg: &LockModel,
        r: usize,
        table: Vec<Grant>,
        carry: &[(u8, i16)],
    ) {
        self.fold_moved();
        if cfg.resend_note_to_successor {
            self.journal(r, Rec::Returned);
        }
        self.nodes[r].dgen = None;
        self.owner = Owner::Root;
        if self.is_down(r) {
            // Applied at its restart, restamped then: a wait at least this
            // long.
            if !table.is_empty() {
                let end = self.wait(cfg, r) + cfg.lock_ttl + cfg.seq_margin;
                self.nodes[r].dropped = self.nodes[r].dropped.max(end);
            }
            return;
        }
        self.install_moved(cfg, r, table, carry);
    }

    /// The generation's end, its stream drained and released without a row:
    /// what the fold has under it returns.
    fn end_drained(&mut self, cfg: &LockModel, r: usize) {
        self.fold_moved();
        if let Some(l) = self.log.as_mut() {
            l.fold.unsettle();
        }
        self.nodes[r].dgen = None;
        self.owner = Owner::Root;
        self.install_from_fold(cfg, r);
        if cfg.drained_end_settles {
            for g in self.nodes[r].table.iter_mut() {
                g.settled = true;
            }
        }
    }

    /// The bound of the first waiting answer of `h` that names a new grant
    /// passes: refused, and that grant released.
    fn refuse_wait(&mut self, h: usize) {
        let Some(l) = self.log.as_mut() else {
            return;
        };
        let waits = &mut l.nodes[h].waits;
        let Some(at) = waits.iter().position(|(_, m)| names_a_mint(m)) else {
            return;
        };
        let (id, _) = waits.remove(at);
        l.saw |= LOG_REFUSED;
        l.refusals += 1;
        if self.nodes[h].table.iter().any(|g| g.id == id) {
            self.nodes[h].table.retain(|g| g.id != id);
            self.journal(h, Rec::Release(id));
        }
    }

    /// The crashed holder resumes under the body its earlier process wrote,
    /// the owner of a hold that carries it: it names nothing until a CAS of
    /// its own (the final word it may have sent was in memory only).
    fn resume(&mut self, cfg: &LockModel, h: usize) {
        self.nodes[h].lease = Some((self.reg.epoch, self.reg.expires, self.reg.expires_w));
        self.nodes[h].final_for = None;
        let now = self.wait(cfg, h);
        let end = self.nodes[h].dropped;
        self.nodes[h].floor = (end > now).then_some(end);
        self.nodes[h].marked = true;
        self.reg.marked = true;
        if let Some(l) = self.log.as_mut() {
            l.nodes[h].down = false;
            l.nodes[h].yielded = !cfg.resumed_names;
            l.accepted = true;
            l.nodes[h].lists = !l.listed.is_empty();
            l.hold = Some(h as u8);
            l.holds += 1;
            l.body_held = true;
            l.saw |= LOG_RESTARTED;
        }
        // Unproven, from its own journal and the log.
        self.install_from_fold_and_journal(cfg, h);
    }

    /// Generation `d` ends without its holder: its rows that are not in the
    /// log lie past its end.
    fn log_generation_end(&mut self, cfg: &LockModel, d: usize) {
        self.note_lost_rows(d);
        let honoured = (0..self.nodes.len()).any(|i| self.honoured(cfg, i).is_some());
        let down = self.is_down(d);
        let Some(l) = self.log.as_mut() else {
            return;
        };
        l.nodes[d] = OwnLog {
            down,
            ..OwnLog::default()
        };
        if cfg.late_generation_rows {
            l.stale = self.nodes[d].table.iter().map(logged).collect();
        }
        if cfg.abandon {
            if honoured {
                l.saw |= LOG_ABANDONED_HONOURED;
            }
            if !cfg.abandon_returns_grants {
                l.fold = Fold::default();
            }
        } else if !cfg.end_trusts_undrained {
            // The stream may have answered from rows the log never got.
            l.fold.unsettle();
        }
        if let Some(l) = self.log.as_mut() {
            l.fold.expired.clear();
        }
    }

    /// The backup of delegate `d`'s silent stream serves on from what the log
    /// has of it, behind a grace; the stream's own answers may lie past that.
    fn stream_takeover(&mut self, cfg: &LockModel, k: usize) {
        let Owner::Delegate(d) = self.owner else {
            return;
        };
        let d = d as usize;
        self.note_lost_rows(d);
        let down = self.is_down(d);
        if let Some(l) = self.log.as_mut() {
            l.saw |= LOG_STREAM_TAKEN;
            l.nodes[d] = OwnLog {
                down,
                ..OwnLog::default()
            };
            if !cfg.stream_takeover_settles {
                l.fold.unsettle();
            }
        }
        self.moves += 1;
        self.gen += 1;
        for i in [d, k] {
            self.nodes[i].dtenure = None;
            self.nodes[i].dmine = None;
            self.nodes[i].table.clear();
            self.nodes[i].lapsed.clear();
            self.nodes[i].parks.clear();
        }
        self.owner = Owner::Delegate(k as u8);
        self.install_from_fold(cfg, k);
        self.nodes[k].dtenure = Some(self.honour(cfg, k) + cfg.deleg_ttl - cfg.node_margin);
        if cfg.grace {
            self.nodes[k].floor = Some(self.wait(cfg, k) + cfg.lock_ttl + cfg.seq_margin);
        }
        let r = self.reg.holder as usize;
        self.nodes[r].dgen = Some(self.wait(cfg, r) + cfg.deleg_ttl + cfg.seq_margin);
    }

    /// `late_generation_rows`: the ended generation's move row is applied as
    /// if the generation still ran.
    fn land_stale(&mut self, cfg: &LockModel) {
        let r = self.reg.holder as usize;
        let until = self.wait(cfg, r) + cfg.lock_ttl + cfg.seq_margin;
        let Some(l) = self.log.as_mut() else {
            return;
        };
        for g in std::mem::take(&mut l.stale) {
            l.fold.live.retain(|e| e.id != g.id);
            l.fold.live.push(g);
            l.fold.live.sort();
            self.nodes[r].table.retain(|e| e.id != g.id);
            self.nodes[r].table.push(stamped(&g, until));
            self.nodes[r].table.sort();
        }
    }

    /// A successor gets the release note its predecessor never acknowledged.
    fn resend_note(&mut self, cfg: &LockModel) {
        let r = self.reg.holder as usize;
        let until = self.wait(cfg, r) + cfg.lock_ttl + cfg.seq_margin;
        let Some(note) = self.note.take() else {
            return;
        };
        if let Some(l) = self.log.as_deref() {
            if l.fold.returned {
                // At or below its cursor: nothing.
                return;
            }
            // New to it: its fold has the grants under the generation (or
            // has seen them end), and they come with the row's word.
            for g in self.nodes[r].table.iter_mut() {
                if note.1.iter().any(|n| n.id == g.id && n.settled) {
                    g.settled |= cfg.resent_note_settled;
                    self.note_installed = true;
                }
            }
            return;
        }
        for g in note.1 {
            // `install_if_consistent`: never beside a live grant.
            if self.nodes[r]
                .table
                .iter()
                .any(|e| e.node == g.node || e.mode.conflicts(g.mode))
            {
                continue;
            }
            self.supersede(cfg, r, g.node, g.mode);
            self.nodes[r].table.push(Grant {
                until,
                settled: g.settled && cfg.resent_note_settled,
                ..g
            });
            self.nodes[r].table.sort();
            self.note_installed = true;
        }
    }

    /// Ghost: the journal of an owner that is replaced holds a grant its
    /// holder was told of.
    fn note_lost_rows(&mut self, h: usize) {
        let lost = self.log.as_ref().is_some_and(|l| {
            l.nodes[h].journal.iter().any(
                |r| matches!(r, Rec::Grant(g) if self.issued.iter().any(|(id, ..)| *id == g.id)),
            )
        });
        if lost {
            self.saw_log(LOG_ANSWERED_ROW_LOST);
        }
    }

    /// Owner `h`'s table is what its log says, restamped on its clock.
    fn install_from_fold(&mut self, cfg: &LockModel, h: usize) {
        let until = self.wait(cfg, h) + cfg.lock_ttl + cfg.seq_margin;
        let Some(l) = self.log.as_deref() else {
            return;
        };
        let mut table: Vec<Grant> = l.fold.live.iter().map(|g| stamped(g, until)).collect();
        table.sort();
        let mut lapsed: Vec<Grant> = l.fold.lapsed.iter().map(|g| stamped(g, until)).collect();
        lapsed.sort();
        self.nodes[h].table = table;
        self.nodes[h].lapsed = lapsed;
    }

    /// A process back on its disk: its table is the log's and its own rows',
    /// which are no more shipped than they were.
    fn install_from_fold_and_journal(&mut self, cfg: &LockModel, h: usize) {
        let Some(l) = self.log.as_mut() else {
            return;
        };
        l.fold.unsettle();
        let shipped = l.fold.clone();
        for at in 0..l.nodes[h].journal.len() {
            let row = l.nodes[h].journal[at];
            l.fold.apply(row);
        }
        l.fold.unsettle();
        self.install_from_fold(cfg, h);
        if let Some(l) = self.log.as_mut() {
            l.fold = shipped;
        }
    }

    /// Node `i` is about to claim the register: the log it reads is the
    /// segments' tip and, for a listed member, the tail it sealed. Returns
    /// what proves the late renewals it may admit (`LateProof`).
    fn claim_log(&mut self, cfg: &LockModel, i: u8, k: u8) -> Claim {
        let holder = self.reg.holder;
        let body = Some((holder, self.reg.epoch, self.reg.expires_w));
        if self.owner != Owner::Root {
            let word = &self.nodes[i as usize].mirror;
            if word.final_for == body && cfg.late_proof.speaks() {
                return Claim::Word(word.table.clone());
            }
        }
        if self.owner != Owner::Root || holder == i || self.reg.released {
            return Claim::Unproven;
        }
        let serving = self.serving_root() as usize;
        let Some(l) = self.log.as_mut() else {
            return Claim::Unproven;
        };
        let member = l.listed.iter().find(|m| m.node == i).copied();
        if k > 0 {
            l.saw |= LOG_TAIL_LANDED;
        }
        self.land(serving, member.map_or(k, |m| m.have) as usize);
        if let Some(l) = self.log.as_mut().filter(|_| cfg.fold_reset) {
            l.fold = Fold::default();
        }
        let Some(m) = member else {
            return Claim::Unproven;
        };
        let accepted = self.log.as_ref().is_some_and(|l| l.accepted);
        let word = &self.nodes[i as usize].mirror;
        match cfg.late_proof {
            LateProof::Tail if m.tip.is_some_and(|t| m.have >= t) && !m.epoch_seen => Claim::Tail,
            LateProof::None | LateProof::Tail => Claim::Unproven,
            LateProof::AnyBody if word.final_for.is_some() => Claim::Word(word.table.clone()),
            LateProof::AnyBody
            | LateProof::FinalWord
            | LateProof::WordThenAnswer
            | LateProof::SpeakAfterHold => {
                // (The hold of an epoch it accepted may have granted since.)
                let refused = accepted
                    && !cfg.accepted_epoch_ignored
                    && cfg.late_proof != LateProof::SpeakAfterHold;
                if word.final_for == body && !refused {
                    Claim::Word(word.table.clone())
                } else {
                    Claim::Unproven
                }
            }
        }
    }

    /// Node `i` took the register over from `prev` (after `Takeover`'s own
    /// work: the lease, the floor, the mark) with the log of `claim_log`.
    fn log_takeover(&mut self, cfg: &LockModel, i: usize, prev: Reg, fast: bool, claim: Claim) {
        let at_root = self.owner == Owner::Root;
        let served = self
            .log
            .as_ref()
            .and_then(|l| l.hold)
            .unwrap_or(prev.holder);
        if self.log.is_some() && at_root {
            self.note_lost_rows(served as usize);
        }
        let Some(l) = self.log.as_mut() else {
            return;
        };
        if l.hold.take().is_some() {
            l.saw |= LOG_HOLD_CLAIMED;
        }
        l.body_held = false;
        l.accepted = false;
        l.proposed = false;
        l.listed.clear();
        l.candidates.clear();
        l.measured = None;
        if !at_root {
            // The delegate serves on, from its stream.
            if let Claim::Word(proven) = claim {
                self.use_word(cfg, i, proven);
                self.nodes[i].from_final = true;
            }
            return;
        }
        // (Rows of an older tenure of its own never commit.)
        l.nodes[i] = OwnLog {
            starved: l.nodes[i].starved,
            ..OwnLog::default()
        };
        if !fast || prev.released {
            // The old windows were capped by the lease (or are waited out
            // under the release's grace): nothing to install.
            l.fold = Fold::default();
        } else if claim != Claim::Tail {
            if cfg.unproven_refuses_memory_only {
                l.fold.lapsed.clear();
            } else {
                l.fold.unsettle();
            }
        }
        self.install_from_fold(cfg, i);
        self.nodes[i].from_final = claim != Claim::Unproven;
        if let Claim::Word(proven) = claim {
            self.use_word(cfg, i, proven);
        }
    }

    /// The old root vouches for these: an installed record is settled; one the
    /// log ends by an expiry at the root becomes a lapsed memory, which is no
    /// grant and blocks nobody; any other is refused.
    fn use_word(&mut self, cfg: &LockModel, i: usize, proven: Vec<Grant>) {
        self.saw |= SAW_FINAL_INSTALLED;
        self.saw_log(LOG_WORD_USED);
        let until = self.wait(cfg, i);
        let at_root = self.owner == Owner::Root;
        for p in proven {
            // By the last fact of the id in the log.
            let expired = at_root
                && self
                    .log
                    .as_ref()
                    .is_some_and(|l| l.fold.expired.contains(&p.id));
            let table = &mut self.nodes[i].table;
            let live = table
                .iter_mut()
                .find(|g| g.id == p.id && g.node == p.node && g.mode == p.mode);
            if let Some(g) = live.filter(|_| at_root) {
                g.settled = true;
            } else if table
                .iter()
                .any(|g| g.node != p.node && g.mode.conflicts(p.mode))
            {
                self.saw_log(LOG_WORD_CONFLICT);
            } else if expired || cfg.word_unplaced_is_memory {
                self.remember(i, Grant { until, ..p });
            } else {
                self.saw_log(LOG_WORD_UNPLACED);
            }
        }
    }

    fn crash(&mut self, cfg: &LockModel, i: usize) {
        let node = &mut self.nodes[i];
        // The horizon is durable before an answer leaves: it covers every
        // record, and the floor the node itself stood on.
        let records = node.table.iter().map(|g| g.until).max().unwrap_or(0);
        node.dropped = node.dropped.max(records).max(node.floor.unwrap_or(0));
        // (What it installed of a note is forgotten with the process.)
        if let Some(n) = self.note.as_mut().filter(|n| n.0 as usize == i) {
            n.0 = NONE;
        }
        node.lease = None;
        node.pc = cfg.scripts[i].len() as u8;
        node.op = NodeOp::Idle;
        node.cache = None;
        node.held = None;
        node.pending_recalls.clear();
        node.released.clear();
        node.table.clear();
        node.parks.clear();
        node.lapsed.clear();
        node.floor = None;
        node.dtenure = None;
        node.dmine = None;
        node.marked = false;
        if let Some(l) = self.log.as_mut() {
            l.crashes += 1;
            l.nodes[i] = OwnLog {
                journal: std::mem::take(&mut l.nodes[i].journal),
                down: true,
                ..OwnLog::default()
            };
            if self.reg.holder as usize == i {
                l.measured = None;
            }
        }
    }

    /// The register's holder (else a listed member) is back: it claims its
    /// lease again under a new epoch (the node lease makes every restart one), ships what its journal
    /// holds, and waits out its horizon. Its fold is empty: it admits no late
    /// renewal of the earlier process's grants.
    fn restart(&mut self, cfg: &LockModel, i: usize) {
        if self.reg.holder as usize != i {
            // A listed member: its tail is on its disk.
            if let Some(l) = self.log.as_mut() {
                l.nodes[i].down = false;
            }
            return;
        }
        let at_root = self.owner == Owner::Root;
        if at_root {
            let rows = self.log.as_ref().map_or(0, |l| l.nodes[i].journal.len());
            self.land(i, rows);
        }
        self.reg.epoch += 1;
        self.renew_lease(cfg, i);
        let now = self.wait(cfg, i);
        let end = self.nodes[i].dropped;
        self.nodes[i].floor = (end > now && !cfg.restart_ignores_horizon).then_some(end);
        self.reg.marked = self.nodes[i].floor.is_some();
        self.nodes[i].marked = self.reg.marked;
        if let Some(l) = self.log.as_mut() {
            l.nodes[i] = OwnLog::default();
            l.hold = None;
            l.listed.clear();
            l.candidates.clear();
            l.saw |= LOG_RESTARTED;
            if at_root {
                l.fold = Fold::default();
            }
        }
    }

    /// O1: the present owner's records are the fold of its log plus its
    /// journal. (Not judged while nobody serves: an owner that is down, a
    /// released register, a root without its lease or past its final word.)
    fn table_matches_log(&self) -> bool {
        let Some(l) = self.log.as_deref() else {
            return true;
        };
        let o = self.current_owner();
        if o == NONE || self.is_down(o as usize) || self.reg.released {
            return true;
        }
        let o = o as usize;
        if self.owner == Owner::Root
            && l.hold.is_none()
            && (self.nodes[o].lease.is_none()
                || self.nodes[o].final_for.is_some()
                    && self.nodes[o].final_for == self.lease_key(o))
        {
            return true;
        }
        let mut fold = l.fold.clone();
        for r in &l.nodes[o].journal {
            fold.apply(*r);
        }
        let mut ids: Vec<u8> = self.nodes[o].table.iter().map(|g| g.id).collect();
        ids.sort_unstable();
        let mut logged: Vec<u8> = fold.live.iter().map(|g| g.id).collect();
        logged.sort_unstable();
        ids == logged
    }
}

impl Member {
    /// It takes the next rows of `journal`, up to and with a grant row.
    fn take_rows(&mut self, cfg: &LockModel, journal: &[Rec]) {
        if self.tip.is_none() && cfg.judges_tails() {
            self.tip = Some(journal.len() as u8);
        }
        let from = self.have as usize;
        self.have = journal[from..]
            .iter()
            .position(|r| matches!(r, Rec::Grant(_)))
            .map_or(journal.len(), |at| from + at + 1) as u8;
    }
}

/// The answer names a grant its node does not have yet.
fn names_a_mint(m: &Msg) -> bool {
    matches!(m, Msg::LockReply { .. } | Msg::Rotated { .. })
}

/// A logged grant as a record of the owner that installs it.
fn stamped(g: &Logged, until: i16) -> Grant {
    Grant {
        node: g.node,
        mode: g.mode,
        until,
        id: g.id,
        recalled: false,
        proven: false,
        carried: false,
        settled: g.settled,
    }
}
