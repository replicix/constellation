//! `constellation umount`: ask the daemon to unmount one view, or (bare name)
//! every view, and wait until they have ended. The daemon exits on its own once
//! its last view has ended, after its clean-unmount drain; unless `--no-wait`,
//! this waits for that exit too, and fails if the drain could not ship
//! everything (it is left in the state dir for the next mount).
//!
//! What `umount` says and its exit code go by what the daemon says, never by
//! how long something takes. For a view that is (at the unmount)
//!
//! - *mounted*: the kernel or `fusermount` refused the unmount (busy, no
//!   permission), the daemon did because writes would be lost (`--force`
//!   unmounts all the same), or it did not get to it;
//! - *closing*: its mount is gone, but files on it are open, or its last writes
//!   are being published ([`api::ViewInfo::closing`]);
//! - *ended*;
//!
//! and a daemon that goes on *answering*, is *silent* for
//! `CONSTELLATION_SHUTDOWN_STALL_S` from its last answer on, is *replaced* by
//! another one or *upgraded* in place (its [`api::ViewListing::incarnation`]
//! differs: the ids of its views say nothing about ours; while it hands them
//! over they are missing from its listing, and `umount` waits), or is *gone*:
//!
//! | view    | daemon             | `umount`                         | `umount --no-wait`       | `umount` again          |
//! |---------|--------------------|----------------------------------|--------------------------|-------------------------|
//! | mounted | answers            | 1: refused, and why              | as `umount`              | tries again             |
//! | closing | answers            | waits, saying for what; as ended | 0                        | waits, too              |
//! | ended   | answers            | 0; 1 with the files it lost      | as `umount`              | 1: no such view (a)     |
//! | mounted | silent             | 1: may still be mounted          | as `umount`              | 1: no answer            |
//! | closing | silent             | 1: may still be mounted          | 0 if it answered (b)     | 1: no answer            |
//! | ended   | silent             | 1: may still be mounted          | 0 if it answered (b)     | 1: no answer            |
//! | mounted | replaced, upgraded | 1: unknown, see the log          | as `umount`              | asks the new daemon     |
//! | closing | replaced, upgraded | 1: unknown, see the log          | 0 if it answered (b)     | asks the new daemon     |
//! | ended   | replaced, upgraded | 1: unknown, see the log          | 0 if it answered (b)     | asks the new daemon     |
//! | mounted | being upgraded     | 1: upgraded, retry               | as `umount`              | 1: upgraded, retry      |
//! | closing | being upgraded     | waits; then as upgraded          | 0 if it answered (b)     | 1: upgraded, retry      |
//! | any     | gone               | as its shutdown record says (c)  | 0 if it answered (b)     | 1: no daemon            |
//!
//! (a) Of a daemon that drains for its exit: waits for that. If another one
//! replaces it meanwhile, how the drain ended is unknown: 1. (b) The unmount
//! itself, that is: a lost answer makes it 1, as `umount`, or (c). (c) 0 for a
//! clean shutdown; 1 with what it left behind, or if it left no record.
//!
//! Views are told apart by their id: one that is closing can have been followed
//! by another at the same place.

use crate::*;

/// `constellation umount` (see the module docs). A daemon already draining, its
/// views gone (an earlier `umount --no-wait`, or one stopped waiting), is
/// waited for the same way. Ctrl-C stops the wait, not the drain.
pub(crate) async fn cmd_umount(
    target: FsPath,
    state_dir: Option<PathBuf>,
    no_wait: bool,
    force: bool,
) -> Result<()> {
    let resolved = resolve(&target)?;
    let patience = constellation_engine::shutdown_stall_limit();
    umount_resolved(target.raw(), resolved, state_dir, no_wait, force, patience).await
}

/// [`cmd_umount`] of `target`, already resolved against the registry. However
/// it ends, it fails with what the views lost. `patience`: how long the daemon
/// may stay silent before the views have ended.
async fn umount_resolved(
    target: &str,
    resolved: target::Target,
    state_dir: Option<PathBuf>,
    no_wait: bool,
    force: bool,
    patience: std::time::Duration,
) -> Result<()> {
    let mut lost = std::collections::BTreeMap::new();
    let ended = umount_views(
        target, resolved, state_dir, no_wait, force, patience, &mut lost,
    )
    .await;
    if lost.is_empty() {
        return ended;
    }
    let lost = lost.into_values().collect::<Vec<_>>().join("; ");
    match ended {
        Ok(()) => bail!(lost),
        Err(error) => bail!("{lost}. Also, {error:#}"),
    }
}

/// [`umount_resolved`]; `lost_files` gets what the views lost as they were
/// unmounted, by view.
async fn umount_views(
    target: &str,
    resolved: target::Target,
    state_dir: Option<PathBuf>,
    no_wait: bool,
    force: bool,
    patience: std::time::Duration,
    lost_files: &mut std::collections::BTreeMap<u64, String>,
) -> Result<()> {
    let dir = target::state_dir(state_dir, &resolved)?;
    let list = || async {
        control::call_bounded::<cm::ViewList>(
            &dir,
            Default::default(),
            daemon_lock::control_timeout(),
        )
        .await
    };
    let listing = list().await?;
    if listing.upgrading {
        bail!("{}", node_runtime::UPGRADING);
    }
    let mut last_answer = std::time::Instant::now();
    let gone = || async {
        !control::socket_exists(&dir)
            || matches!(
                control::ping(&dir, daemon_lock::control_timeout()).await,
                Ok(false)
            )
    };
    // Only a bare name is every view.
    let subtree = target::subtree(&resolved);
    let mut targets: Vec<api::ViewInfo> = listing
        .views
        .iter()
        .filter(|view| subtree.as_ref().is_none_or(|want| view.subtree == *want))
        .cloned()
        .collect();
    // The newest first: it may be mounted over an older one.
    targets.sort_by_key(|view| std::cmp::Reverse(view.id));
    // Who serves the views, to wait for its exit; and from when on an
    // outcome it records is this shutdown's.
    let daemon_pid = match daemon_lock::holder(&dir) {
        daemon_lock::Holder::Live { pid, .. } => Some(pid),
        _ => None,
    };
    let since = std::time::SystemTime::now();
    if targets.is_empty() {
        if !(listing.views.is_empty() && listing.exits_when_empty) || no_wait {
            bail!("no matching mounted view for {target:?}");
        }
        eprintln!("no view is mounted: the daemon is draining for its exit");
    }
    let mut unanswered = false;
    let mut refusals = Vec::new();
    for view in &targets {
        let mountpoint = PathBuf::from(&view.mountpoint);
        let answer = control::try_call::<cm::ViewUnmount>(
            &dir,
            api::ViewUnmountParams {
                mountpoint: mountpoint.clone(),
                id: Some(view.id),
                force,
                check: false,
            },
            Some(patience.saturating_sub(last_answer.elapsed())),
        )
        .await;
        // The answer can be lost when the daemon, its last view gone and
        // its drain over at once (nothing to drain, or a drain that fails
        // at once), exits right after: the daemon's own record says how it
        // ended. The call then fails on the connection, not with a
        // refusal: the daemon closed it (it exited) or cancelled the call
        // as it shut its control server down — which one, and whether the
        // answer got out first, is up to the scheduler.
        if answer.is_ok() {
            last_answer = std::time::Instant::now();
        }
        let lost = match answer {
            Ok(Ok(ack)) => {
                println!("{}", ack.detail);
                continue;
            }
            Ok(Err(error)) if control::went_away(&error) => error.to_string(),
            Ok(Err(error)) if error.is_unmounted_with_loss() => {
                lost_files.insert(view.id, error.message);
                continue;
            }
            // It ended since it was listed. What it lost, the listing says.
            Ok(Err(error)) if error.kind == constellation_control::ErrorKind::NotFound => {
                error.to_string()
            }
            Ok(Err(refused)) => {
                refusals.push(refused.message);
                continue;
            }
            Err(error) => format!("{error:#}"),
        };
        eprintln!(
            "unmounting {} was not confirmed ({lost}); asking the daemon's records instead",
            mountpoint.display()
        );
        unanswered = true;
    }
    if !refusals.is_empty() {
        bail!(refusals.join("; "));
    }
    let mine = |v: &&api::ViewInfo| targets.iter().any(|t| t.id == v.id);
    let mountpoints = |views: &[&api::ViewInfo]| {
        let mountpoints: Vec<&str> = views.iter().map(|v| v.mountpoint.as_str()).collect();
        mountpoints.join(", ")
    };
    let same_daemon = |now: &api::ViewListing| now.incarnation == listing.incarnation;
    // The daemon's answer: which of the views have not ended yet. (Another
    // daemon knows nothing of them, nor of what they lost.)
    let mut remaining = |now: &api::ViewListing| {
        if targets.is_empty() && !same_daemon(now) {
            bail!(
                "whether the daemon that was draining shipped everything is unknown: another one \
                 has taken its place; see its log"
            );
        }
        for view in &targets {
            let mountpoint = &view.mountpoint;
            let lost = match now.lost.get(&view.id) {
                _ if !same_daemon(now) => format!(
                    "whether {mountpoint} ended without losing writes is unknown: the daemon that \
                     served it has ended or was upgraded; see its log, and run `umount` again: \
                     the daemon that is there now may still serve it"
                ),
                Some(lost) => format!("unmounted {mountpoint}, but {lost}"),
                None => continue,
            };
            lost_files.entry(view.id).or_insert(lost);
        }
        let ours = |v: &&api::ViewInfo| same_daemon(now) && mine(v);
        let mut left: Vec<&api::ViewInfo> = now.views.iter().filter(ours).collect();
        let served: Vec<&api::ViewInfo> = left.iter().copied().filter(|v| !v.closing).collect();
        if !served.is_empty() {
            bail!(
                "{} may still be mounted: the daemon lists it as served, not as closing",
                mountpoints(&served)
            );
        }
        // (A handover takes views that have not ended.)
        if same_daemon(now) && now.upgrading {
            left = targets.iter().collect();
        }
        Ok(mountpoints(&left))
    };
    let silent = |since: std::time::Instant, error: anyhow::Error| {
        anyhow::anyhow!(
            "{} may still be mounted: the daemon has not answered for {}s ({error:#})",
            match targets.is_empty() {
                true => target.to_string(),
                false => mountpoints(&targets.iter().collect::<Vec<_>>()),
            },
            since.elapsed().as_secs()
        )
    };
    if no_wait {
        let now = list().await;
        let others = matches!(&now, Ok(l) if l.views.iter().any(|v| !mine(&v)));
        let ended = match now {
            // (Each view's own answer has said how it went.)
            _ if !unanswered => true,
            Ok(now) => {
                remaining(&now)?;
                if now.upgrading {
                    bail!("{}", node_runtime::UPGRADING);
                }
                true
            }
            Err(error) if !gone().await => return Err(silent(last_answer, error)),
            // The record it left says how it ended: that is read below.
            Err(_) => false,
        };
        if ended {
            if !others && listing.exits_when_empty {
                eprintln!(
                    "not waiting: a view still in use ends when its last file is closed; the \
                     daemon, its last view ended, drains its pending uploads and journal in the \
                     background and then exits (`constellation status` shows how far it got; a \
                     `mount` meanwhile waits for it)"
                );
            }
            return Ok(());
        }
    }
    // Removing a view does not by itself mean the daemon is going away: it
    // only runs its clean-shutdown sequence (and removes its socket) once
    // its *last* view is gone (`NodeRuntime::detach_view`), and a
    // persistent one (`serve`) never does. A `NAME:/sub` umount that
    // leaves sibling views mounted must not wait for an exit — it would
    // never come while the daemon keeps serving them, which is how `umount
    // myfs:/sub` used to hang forever. `view.unmount` answers once the
    // view is gone from the daemon's list, or says it is still in use (it
    // stays listed until it ends): wait for that, then look at what is
    // left. It used to answer as soon as the unmount was requested, when
    // the view was usually still listed, and `umount` then took the
    // daemon for one serving other views and returned while the last
    // view's drain had not even started.
    let views_ended = async {
        let started = std::time::Instant::now();
        let mut last_report: Option<std::time::Instant> = None;
        loop {
            let waits_for = match list().await {
                Ok(now) => {
                    last_answer = std::time::Instant::now();
                    let busy = remaining(&now)?;
                    if busy.is_empty() {
                        return Ok((!now.views.is_empty(), now.exits_when_empty));
                    }
                    match now.upgrading {
                        true => format!("the daemon to be upgraded in place: it serves {busy}"),
                        false => format!(
                            "{busy} to end: still in use (files open on it or a working directory \
                             in it), or its last writes are being published"
                        ),
                    }
                }
                // Gone (its drain was quick), or going: no view is left.
                Err(_) if gone().await => return Ok((false, true)),
                Err(error) if last_answer.elapsed() >= patience => {
                    return Err(silent(last_answer, error))
                }
                // Mute (a loaded host): it may still serve other views.
                Err(error) => {
                    format!("the daemon to answer which views it still serves: {error:#}")
                }
            };
            if last_report.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(60)) {
                last_report = Some(std::time::Instant::now());
                eprintln!(
                    "waiting for {waits_for} ({}s)…",
                    started.elapsed().as_secs()
                );
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    };
    let (other_views_remain, exits_when_empty) = tokio::select! {
        ended = views_ended => ended?,
        _ = tokio::signal::ctrl_c() => bail!(
            "stopped waiting: the detached view(s) end when their last file is closed, and \
             the daemon then drains in the background if they were its last"
        ),
    };
    if other_views_remain {
        return Ok(());
    }
    if !exits_when_empty {
        if !unanswered {
            eprintln!("the daemon keeps running without views (it serves until it is stopped)");
        }
        return Ok(());
    }
    // The daemon removes its socket only at the very end of its clean
    // shutdown (drain uploads + ship journal), and its process exits right
    // after. Rather than a fixed cap — which silently returned "done"
    // while a large drain was still in flight, tempting a remount that
    // orphaned a mount — poll the live status, report the drain's
    // progress, and wait for as long as it takes (the daemon's own drain
    // gives up when it stops making progress,
    // `CONSTELLATION_SHUTDOWN_STALL_S`).
    let mut report = |line: String| eprintln!("{line}");
    let wait = wait_for_daemon_exit(
        &dir,
        daemon_pid,
        since,
        std::time::Duration::from_secs(5),
        None,
        &mut report,
    );
    let exit = tokio::select! {
        exit = wait => exit?,
        _ = tokio::signal::ctrl_c() => {
            bail!(
                "stopped waiting: the daemon{} keeps draining in the background and exits when \
                 it is done (`constellation status` shows how far it got; `umount` again waits \
                 for it, and a `mount` meanwhile waits too)",
                daemon_pid.map(|p| format!(" (pid {p})")).unwrap_or_default()
            );
        }
    };
    match exit {
        Some(node_runtime::ShutdownResult::Clean { warning }) => {
            eprintln!("{}", drained_text(warning.as_deref()));
            Ok(())
        }
        Some(node_runtime::ShutdownResult::Unshipped(why)) => {
            bail!("the daemon exited without shipping everything: {why}")
        }
        None => bail!(
            "the daemon exited without finishing its drain (killed?; see daemon.log in {}); \
             whatever it did not ship stays in the state dir and ships at the next mount",
            dir.display()
        ),
    }
}

/// What `umount` prints of a daemon that exited with everything shipped.
/// `warning`: why its last step failed, if it did.
fn drained_text(warning: Option<&str>) -> String {
    let mut text = "drain complete: every pending upload is in the backend and the journal is \
                    shipped; the daemon has exited"
        .to_string();
    if let Some(why) = warning {
        text.push_str(&format!(
            "\neverything is uploaded, but the final step failed: {why}; before an update, \
             mount this node once more and unmount it again"
        ));
    }
    text
}

/// Regression for plan 29 M3b: `constellation umount myfs:/sub` used to
/// hang forever on a shared daemon that still had sibling views mounted.
/// `cmd_umount` unconditionally waited for `control.sock` to disappear,
/// but `NodeRuntime::remove_mount` only ever deletes it when the removed
/// view was the *last* one (`NodeRuntime::shutdown`) — a daemon that keeps
/// serving another view never deletes it, so the wait never ended even
/// though the view being unmounted had cleanly detached
/// (the view's session thread logs "FUSE detached" and moves on).
#[cfg(test)]
mod tests {
    use super::*;
    use constellation_control::ControlError;
    use constellation_store_s3::{ChunkStore, FsMeta};

    #[test]
    fn a_failed_last_step_is_said_and_a_clean_unmount_says_nothing_more() {
        let clean = drained_text(None);
        assert_eq!(clean.lines().count(), 1, "{clean}");
        assert!(!clean.contains("failed"), "{clean}");
        let warned = drained_text(Some("the lease release failed"));
        assert!(warned.starts_with(&clean), "{warned}");
        assert!(
            warned.ends_with(
                "everything is uploaded, but the final step failed: the lease release failed; \
                 before an update, mount this node once more and unmount it again"
            ),
            "{warned}"
        );
    }

    /// How long a stand-in daemon may be silent.
    const SILENCE: std::time::Duration = std::time::Duration::from_secs(1);

    /// One `NodeRuntime` with two real FUSE views (root + `/sub`), driven
    /// through the shared registry/control-socket path exactly like the
    /// `named-shared-daemon` harness scenario, but in-process so it runs
    /// under `cargo test`. Removing the non-last view must return quickly
    /// (well under the harness's minutes-long hang) and must leave the
    /// daemon and the sibling view alive.
    #[test]
    fn umount_of_a_non_last_view_returns_and_leaves_the_daemon_serving_the_rest() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        {
            let store = ChunkStore::new(
                rt.block_on(backend::open_backend(&backend))
                    .expect("open backend"),
            );
            let meta = FsMeta::new(1024 * 1024, "raw");
            rt.block_on(store.create_fs(&meta)).expect("create_fs");
        }

        let root_mnt = root.path().join("root-mnt");
        let sub_mnt = root.path().join("sub-mnt");
        std::fs::create_dir_all(&root_mnt).unwrap();
        std::fs::create_dir_all(&sub_mnt).unwrap();
        let state_dir = root.path().join("state");

        let node = node_runtime::NodeRuntime::start(
            node_runtime::NodeConfig {
                fs_id: constellation_engine::FsId::new("myfs"),
                engine: constellation_engine::EngineConfig {
                    state_dir: Some(state_dir.clone()),
                    cache_size: 16 * 1024 * 1024,
                    ..constellation_engine::EngineConfig::new(backend.clone())
                },
                web_ui: 0,
                log_buffer: log_buffer::LogBuffer::default(),
                resumed: None,
                fuse_transport: Default::default(),
                control_socket: None,
                persistent: false,
                signals: None,
                profile: Some(node_runtime::tests::no_p2p()),
            },
            rt.handle().clone(),
        )
        .expect("NodeRuntime::start");
        node.add_mount(node_runtime::ViewConfig {
            inner_path: "/".to_string(),
            mountpoint: root_mnt.clone(),
            allow_other: false,
            fs_name: "constellation-test".to_string(),
            fuse_threads: 1,
            rw_snapshot: false,
            clone_name: None,
            ephemeral: false,
            confine_links: false,
            labels: Default::default(),
            qos: Default::default(),
        })
        .expect("mount root");
        std::fs::create_dir(root_mnt.join("sub")).expect("mkdir sub via root view");
        node.add_mount(node_runtime::ViewConfig {
            inner_path: "/sub".to_string(),
            mountpoint: sub_mnt.clone(),
            allow_other: false,
            fs_name: "constellation-test".to_string(),
            fuse_threads: 1,
            rw_snapshot: false,
            clone_name: None,
            ephemeral: false,
            confine_links: false,
            labels: Default::default(),
            qos: Default::default(),
        })
        .expect("mount sub");
        // As in the daemon (`cmd_mount_body`), the main thread joins the
        // session threads: `view.unmount` cannot join them itself.
        let waiter = {
            let node = node.clone();
            std::thread::spawn(move || node.wait_all())
        };

        // Register the name so `target::resolve("myfs:/sub", ..)` finds it
        // (only its *presence*, and this test's explicit `--state-dir`
        // equivalent, matter — `cmd_umount` never consults the registry's
        // own stored state dir once one is passed explicitly). The
        // registry is this test's own, resolved through a manager of it:
        // pointing `CONSTELLATION_REGISTRY` at it would change the
        // environment under the other tests (`node_runtime::tests::no_p2p`).
        let registry_path = root.path().join("registry.toml");
        let resolve = |raw: &str| {
            manager::Manager::at(
                registry_path.clone(),
                constellation_platform::native().clone(),
            )
            .resolve(raw)
            .unwrap()
        };
        let mut reg = registry::Registry::load_locked_at(registry_path.clone()).unwrap();
        reg.merge_and_save(
            "myfs",
            registry::FsOverrides {
                s3: Some(backend.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        drop(reg);

        let list = |rt: &tokio::runtime::Runtime| {
            rt.block_on(control::call::<cm::ViewList>(
                &state_dir,
                Default::default(),
            ))
            .map(|l| l.views)
        };
        let before = list(&rt).unwrap();
        assert_eq!(
            before.len(),
            2,
            "expected both views mounted before umount: {before:?}"
        );

        // The actual regression check: this must return promptly. The
        // pre-fix code waited on `control.sock` disappearing, which never
        // happens while the root view is still mounted — the harness
        // caught this at minutes-long hangs, so a generous-but-bounded 10s
        // here is already 10x-plus the margin needed once fixed.
        let start = std::time::Instant::now();
        rt.block_on(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                umount_resolved(
                    "myfs:/sub",
                    resolve("myfs:/sub"),
                    Some(state_dir.clone()),
                    false,
                    false,
                    SILENCE * 100,
                ),
            )
            .await
            .expect("umount of myfs:/sub hung")
            .expect("umount of myfs:/sub failed");
        });
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "umount of a non-last view took {:?}, should return almost immediately",
            start.elapsed()
        );

        // The daemon must still be up, still serving the root view, and no
        // longer serving `/sub`.
        let mounts = list(&rt).expect("daemon should still be reachable (root view still mounted)");
        assert_eq!(
            mounts.len(),
            1,
            "expected exactly the root view left: {mounts:?}"
        );
        assert_eq!(mounts[0].subtree, "/");
        assert!(
            std::fs::metadata(root_mnt.join("sub")).is_ok(),
            "root view must still be serving reads after the sub view was unmounted"
        );

        // While the daemon hands its views over, what it lists is not all there
        // is.
        assert!(node.handover.begin());
        let last = || {
            rt.block_on(umount_resolved(
                "myfs",
                resolve("myfs"),
                Some(state_dir.clone()),
                false,
                false,
                SILENCE * 100,
            ))
        };
        let refused = last().expect_err("a success during a handover");
        assert_eq!(refused.to_string(), node_runtime::UPGRADING);
        let listing = control::call::<cm::ViewList>(&state_dir, Default::default());
        assert!(rt.block_on(listing).unwrap().upgrading, "not listed");
        node.handover.finish(None);

        // Unmount the remaining root view: the daemon drains and exits, and
        // `umount` returns only then, with the drain's clean outcome.
        last().expect("final umount");
        assert!(
            !control::socket_exists(&state_dir),
            "the last view's umount returned before the daemon's shutdown"
        );
        waiter.join().unwrap();
    }

    /// `umount` ends the views it names and no other, whether the registry knows
    /// the name or not: `pool:/sub` of an unknown `pool` ended every view of the
    /// daemon.
    #[test]
    fn umount_ends_only_the_views_that_were_named() {
        use constellation_control::transport::{
            ensure_socket_dir, record_socket, UnixSocketListener,
        };
        let root = tempfile::tempdir().unwrap();
        let state_dir = root.path().join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let run = root.path().join("run");
        ensure_socket_dir(&run).unwrap();
        let socket = run.join("control.sock");
        let registry = root.path().join("registry.toml");
        let mut reg = registry::Registry::load_locked_at(registry.clone()).unwrap();
        let known = registry::FsOverrides {
            s3: Some("file:///nowhere".into()),
            ..Default::default()
        };
        reg.merge_and_save("myfs", known).unwrap();
        drop(reg);
        let manager = manager::Manager::at(registry, constellation_platform::native().clone());

        // A daemon that stays, serving `views` (mounted at `/mnt` + the subtree).
        const ALL: [&str; 3] = ["/", "/sub", "/sub2"];
        let views = std::sync::Arc::new(std::sync::Mutex::new(Vec::<&str>::new()));
        let mut router = constellation_control::Router::new();
        let listed = views.clone();
        router.register::<cm::ViewList, _, _>(move |_, _| {
            let views = listed.lock().unwrap().clone();
            async move {
                let view = |subtree: &str| api::ViewInfo {
                    id: ALL.iter().position(|s| *s == subtree).unwrap() as u64,
                    mountpoint: format!("/mnt{subtree}"),
                    subtree: subtree.into(),
                    ..Default::default()
                };
                Ok(api::ViewListing {
                    views: views.into_iter().map(view).collect(),
                    ..Default::default()
                })
            }
        });
        let served = views.clone();
        router.register::<cm::ViewUnmount, _, _>(move |_, p| {
            let gone = p.mountpoint.display().to_string();
            served
                .lock()
                .unwrap()
                .retain(|subtree| format!("/mnt{subtree}") != gone);
            async { Ok(api::Ack::new("unmounted")) }
        });
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let server = {
            let _guard = rt.enter();
            let listener = UnixSocketListener::bind(&socket).unwrap();
            record_socket(&state_dir, &socket).unwrap();
            constellation_control::server::serve_router(listener, std::sync::Arc::new(router))
                .unwrap()
        };

        for (target, left) in [
            // (`myfs` is registered, `pool` is not.)
            ("myfs:/sub", Some(vec!["/", "/sub2"])),
            ("pool:/sub", Some(vec!["/", "/sub2"])),
            ("/sub", Some(vec!["/", "/sub2"])),
            ("pool:/", Some(vec!["/sub", "/sub2"])),
            ("myfs:/su", None),
            ("pool:/su", None),
            ("/su", None),
            ("pool:/sub/", None),
            ("pool:/mnt/sub", None),
            ("myfs", Some(vec![])),
            ("pool", Some(vec![])),
        ] {
            *views.lock().unwrap() = ALL.to_vec();
            let resolved = manager.resolve(target).unwrap();
            let answer = rt.block_on(async {
                let umount = umount_resolved(
                    target,
                    resolved,
                    Some(state_dir.clone()),
                    false,
                    false,
                    SILENCE * 60,
                );
                tokio::time::timeout(std::time::Duration::from_secs(60), umount).await
            });
            let answer = answer.expect("umount hung");
            assert_eq!(answer.is_ok(), left.is_some(), "{target}: {answer:?}");
            let left = left.unwrap_or(ALL.to_vec());
            assert_eq!(*views.lock().unwrap(), left, "{target}");
        }
        rt.block_on(server.shutdown());
    }

    /// How the stand-in daemon of
    /// [`umount_goes_by_the_daemons_record_when_it_exits_before_answering`]
    /// ends the `view.unmount` call it never answers.
    #[derive(Debug, Clone, Copy)]
    enum DaemonExit {
        /// The process exits: the connection closes under the call.
        Exits,
        /// It shuts its control server down first: the call is cancelled.
        CancelsCalls,
    }

    /// What the stand-in daemon waits for.
    #[derive(Debug, PartialEq, Eq)]
    enum StandIn {
        /// Its `view.unmount` handler ran: time to exit.
        Unmounted,
        /// `umount` returned.
        UmountReturned,
    }

    /// A daemon whose last view's drain is over at once (nothing to drain,
    /// or a drain that fails at once: a queued chunk lost from the node's
    /// disk) records the outcome and exits, and can do so before its
    /// `view.unmount` answer is out. `umount` must then go by that record
    /// — here a drain that could not ship everything — instead of failing
    /// with the lost connection as if the daemon had refused the unmount:
    /// it said "the daemon closed the connection" in about 1 run in 30 of
    /// `umount_drain`'s `umount_fails_when_the_drain_cannot_ship_everything`
    /// on an idle host, 1 in 9 on a loaded one. The stand-in daemon serves
    /// one view; unmounting it records an unshipped drain, removes the
    /// socket, and ends the call unanswered either way the daemon can.
    #[test]
    fn umount_goes_by_the_daemons_record_when_it_exits_before_answering() {
        let exits = [DaemonExit::Exits, DaemonExit::CancelsCalls];
        for (exit, no_wait) in exits.iter().flat_map(|e| [(*e, false), (*e, true)]) {
            let error = umount_of_a_daemon_that_exits_before_answering(exit, no_wait)
                .expect_err("umount succeeded after an unshipped drain");
            let error = format!("{error:#}");
            assert!(
                error.contains("without shipping everything") && error.contains("1 pending chunk"),
                "{exit:?}: umount did not report the daemon's recorded outcome: {error}"
            );
        }
    }

    /// A daemon that answers what it is told to; `None`: never.
    struct StandInDaemon {
        rt: tokio::runtime::Runtime,
        root: tempfile::TempDir,
        _server: constellation_control::server::ServerHandle,
    }

    impl StandInDaemon {
        fn new(
            list: impl Fn() -> Option<Result<api::ViewListing, ControlError>> + Send + Sync + 'static,
            unmount: impl Fn(api::ViewUnmountParams) -> Option<Result<api::Ack, ControlError>>
                + Send
                + Sync
                + 'static,
        ) -> StandInDaemon {
            use constellation_control::transport::{
                ensure_socket_dir, record_socket, UnixSocketListener,
            };
            async fn answer<T>(answer: Option<T>) -> T {
                match answer {
                    Some(answer) => answer,
                    None => std::future::pending().await,
                }
            }
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let root = tempfile::tempdir().unwrap();
            let state_dir = root.path().join("state");
            std::fs::create_dir_all(&state_dir).unwrap();
            let run = root.path().join("run");
            ensure_socket_dir(&run).unwrap();
            let socket = run.join("control.sock");
            let mut router = constellation_control::Router::new();
            router.register::<cm::ViewList, _, _>(move |_, _| answer(list()));
            router.register::<cm::ViewUnmount, _, _>(move |_, p: api::ViewUnmountParams| {
                answer(unmount(p))
            });
            let server = {
                let _guard = rt.enter();
                let listener = UnixSocketListener::bind(&socket).unwrap();
                record_socket(&state_dir, &socket).unwrap();
                let router = std::sync::Arc::new(router);
                constellation_control::server::serve_router(listener, router).unwrap()
            };
            StandInDaemon {
                rt,
                root,
                _server: server,
            }
        }

        /// What `umount /` says as it fails.
        fn umount(&self, no_wait: bool) -> Option<String> {
            self.umount_with(no_wait, false)
        }

        fn umount_with(&self, no_wait: bool, force: bool) -> Option<String> {
            let resolved = manager::Manager::at(
                self.root.path().join("registry.toml"),
                constellation_platform::native().clone(),
            )
            .resolve("/")
            .unwrap();
            let state_dir = Some(self.root.path().join("state"));
            let umount = umount_resolved("/", resolved, state_dir, no_wait, force, SILENCE);
            let limit = std::time::Duration::from_secs(90);
            let ended = self
                .rt
                .block_on(async { tokio::time::timeout(limit, umount).await });
            let error = ended.expect("umount hung").err()?;
            Some(error.to_string())
        }
    }

    fn view(id: u64) -> api::ViewInfo {
        api::ViewInfo {
            id,
            mountpoint: format!("/stand-in{id}"),
            subtree: "/".into(),
            ..Default::default()
        }
    }

    /// A view that lost writes as it was unmounted: `umount` fails with the
    /// daemon's words, whatever goes on being served, once the other views it
    /// was asked for are unmounted too. Of a view that was still in use, the
    /// listing says it.
    #[test]
    fn umount_fails_when_a_view_lost_writes() {
        /// How `umount` learns it.
        #[derive(Debug, Clone, Copy, PartialEq)]
        enum Told {
            Answered,
            Listed,
            /// The unmount finds no such view: it ended since it was listed.
            Ended,
            /// Answered, and the next view is refused.
            ThenRefused,
        }
        for (others, no_wait, told) in [
            (true, false, Told::Answered),
            (false, false, Told::Answered),
            (false, true, Told::Answered),
            (true, false, Told::Listed),
            (false, false, Told::Listed),
            (true, false, Told::Ended),
            (true, true, Told::Ended),
            (false, false, Told::ThenRefused),
        ] {
            let case = format!("others: {others}, no_wait: {no_wait}, {told:?}");
            let views = std::sync::Arc::new(std::sync::Mutex::new(vec![view(1), view(2)]));
            let listed = views.clone();
            let list = move || {
                // (View 9 ended earlier: none of this `umount`'s.)
                let lost = [(1, "lost /f".to_string()), (9, "lost /old".to_string())];
                Some(Ok(api::ViewListing {
                    views: listed.lock().unwrap().clone(),
                    lost: lost.into(),
                    ..Default::default()
                }))
            };
            let mounted = views.clone();
            let unmount = move |asked: api::ViewUnmountParams| {
                let mut views = mounted.lock().unwrap();
                views.retain(|v| Some(v.id) != asked.id);
                if views.is_empty() && others {
                    views.push(view(3));
                }
                Some(if asked.id == Some(1) && told == Told::Ended {
                    Err(ControlError::not_found("no view mounted"))
                } else if asked.id == Some(1) && told != Told::Listed {
                    Err(ControlError::unmounted_with_loss("lost /f"))
                } else if told == Told::ThenRefused {
                    Err(ControlError::failed("refused"))
                } else {
                    Ok(api::Ack::new("unmounted"))
                })
            };
            let error = StandInDaemon::new(list, unmount).umount(no_wait);
            let said = match told {
                Told::Answered => "lost /f",
                Told::ThenRefused => "lost /f. Also, refused",
                Told::Listed | Told::Ended => "unmounted /stand-in1, but lost /f",
            };
            assert_eq!(error.as_deref(), Some(said), "{case}");
            let left: Vec<u64> = views.lock().unwrap().iter().map(|v| v.id).collect();
            assert_eq!(left, if others { vec![3] } else { vec![] }, "{case}");
        }
    }

    /// Two views at one place, one mounted over the other or since the other was
    /// detached: the newest is unmounted first, by its id, and a refusal does
    /// not keep the other mounted.
    #[test]
    fn umount_names_its_views_by_their_ids_newest_first() {
        let views = [1, 2].map(|id| api::ViewInfo {
            mountpoint: "/m".into(),
            ..view(id)
        });
        let list = move || {
            Some(Ok(api::ViewListing {
                views: views.to_vec(),
                ..Default::default()
            }))
        };
        let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let asks = asked.clone();
        let unmount = move |view: api::ViewUnmountParams| {
            asks.lock().unwrap().push(view.id);
            Some(Err(ControlError::failed(format!("busy {:?}", view.id))))
        };
        let error = StandInDaemon::new(list, unmount).umount(false);
        assert_eq!(error.as_deref(), Some("busy Some(2); busy Some(1)"));
        assert_eq!(*asked.lock().unwrap(), [Some(2), Some(1)]);
    }

    /// The daemon keeps a view mounted that would lose writes; `umount` says why,
    /// and that is no reason not to unmount the other. `--force` is passed on.
    #[test]
    fn umount_loses_writes_only_if_forced() {
        for force in [false, true] {
            let views = std::sync::Arc::new(std::sync::Mutex::new(vec![view(1), view(2)]));
            let listed = views.clone();
            let list = move || {
                Some(Ok(api::ViewListing {
                    views: listed.lock().unwrap().clone(),
                    ..Default::default()
                }))
            };
            let mounted = views.clone();
            let unmount = move |asked: api::ViewUnmountParams| {
                assert!(!asked.check, "it would unmount nothing");
                if asked.id == Some(2) && !asked.force {
                    let kind = constellation_control::ErrorKind::Conflict;
                    return Some(Err(ControlError::new(kind, "2 would lose /f")));
                }
                mounted.lock().unwrap().retain(|v| Some(v.id) != asked.id);
                Some(match asked.id {
                    Some(2) => Err(ControlError::unmounted_with_loss("2 lost /f")),
                    _ => Ok(api::Ack::new("unmounted")),
                })
            };
            let error = StandInDaemon::new(list, unmount).umount_with(false, force);
            let said = if force {
                "2 lost /f"
            } else {
                "2 would lose /f"
            };
            assert_eq!(error.as_deref(), Some(said));
            let left: Vec<u64> = views.lock().unwrap().iter().map(|v| v.id).collect();
            assert_eq!(left, if force { vec![] } else { vec![2] });
        }
    }

    /// A daemon that drains for its exit is followed by another one: how the
    /// drain ended is not known.
    #[test]
    fn umount_of_a_draining_daemon_that_is_replaced_fails() {
        for successor in [vec![], vec![view(1)]] {
            let calls = std::sync::atomic::AtomicU32::new(0);
            let views = successor.clone();
            let list = move || {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Some(Ok(api::ViewListing {
                    views: if call == 0 { vec![] } else { views.clone() },
                    exits_when_empty: true,
                    incarnation: call.min(1),
                    ..Default::default()
                }))
            };
            let error = StandInDaemon::new(list, |_| None).umount(false);
            let error = error.expect("a success");
            let said = "whether the daemon that was draining shipped everything is unknown";
            assert!(error.contains(said), "{successor:?}: {error}");
        }
    }

    /// What the unmount of the one view leads to.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Becomes {
        /// It stays mounted: refused if the daemon answers, else unanswered.
        Mounted,
        Closing,
        Ended,
    }

    /// The daemon, once it was asked for the unmount.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Daemon {
        Answers,
        /// All but the unmount.
        ForgetsTheUnmount,
        Silent,
        /// The next one has mounted a view at the same place.
        Replaced,
        Upgraded,
        /// Being upgraded for a while, in which it doesn't list the view.
        HandsOver,
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Command {
        Umount,
        NoWait,
        /// After a `umount --no-wait`.
        Again,
    }

    /// The daemon of one row of the table in the module docs.
    struct Row {
        becomes: Becomes,
        daemon: Daemon,
        views: Vec<api::ViewInfo>,
        incarnation: u32,
        /// When the last unmount was asked for, and the listings since.
        asked: Option<std::time::Instant>,
        listed: u32,
    }

    impl Row {
        fn list(&mut self) -> Option<Result<api::ViewListing, ControlError>> {
            let since = self.asked.map(|asked| asked.elapsed());
            if self.daemon == Daemon::Silent && since.is_some() {
                return None;
            }
            // A view in use takes longer to end than a daemon may be silent. One
            // answer in between fails.
            if self.becomes == Becomes::Closing && since.is_some_and(|since| since > SILENCE * 3) {
                self.views.clear();
            }
            self.listed += 1;
            if self.listed > 2 && since.is_some_and(|since| since > SILENCE) {
                self.listed = 0;
                self.asked = self.asked.map(|asked| asked - SILENCE * 3);
                return Some(Err(ControlError::failed("busy")));
            }
            let upgrading = self.daemon == Daemon::HandsOver
                && since.is_some_and(|since| since < SILENCE.mul_f32(1.7));
            if self.daemon == Daemon::HandsOver && since.is_some() && !upgrading {
                self.incarnation = 1;
            }
            Some(Ok(api::ViewListing {
                views: match upgrading {
                    true => Vec::new(),
                    false => self.views.clone(),
                },
                incarnation: self.incarnation,
                upgrading,
                ..Default::default()
            }))
        }

        fn unmount(&mut self) -> Option<Result<api::Ack, ControlError>> {
            let unmounted = Some(Ok(api::Ack::new("unmounted")));
            self.asked = Some(std::time::Instant::now());
            self.listed = 0;
            if self.incarnation > 0 {
                self.views.clear();
                return unmounted;
            }
            match self.becomes {
                Becomes::Mounted => {}
                Becomes::Closing => self.views[0].closing = true,
                Becomes::Ended => self.views.clear(),
            }
            match self.daemon {
                // (Every daemon counts its views from 1.)
                Daemon::Replaced => (self.incarnation, self.views) = (1, vec![view(1)]),
                Daemon::Upgraded => {
                    self.incarnation = 1;
                    self.views.iter_mut().for_each(|view| view.id += 1);
                }
                _ => {}
            }
            match (self.becomes, self.daemon) {
                (Becomes::Mounted, Daemon::Answers) => {
                    Some(Err(ControlError::failed("busy, stays")))
                }
                (Becomes::Mounted, Daemon::HandsOver) => {
                    Some(Err(ControlError::failed(node_runtime::UPGRADING)))
                }
                (Becomes::Mounted, _) | (Becomes::Ended, Daemon::HandsOver) => None,
                _ => unmounted,
            }
        }
    }

    /// The table in the module docs, row by row; `None`: exit code 0.
    #[test]
    fn umount_answers_as_the_table_says() {
        use {self::Command::*, Becomes::*, Daemon::*};
        let refused = Some("busy, stays");
        let served = Some("/stand-in1 may still be mounted: the daemon lists it as served");
        let silent = Some("/stand-in1 may still be mounted: the daemon has not answered for");
        let unknown = Some("whether /stand-in1 ended without losing writes is unknown");
        let no_answer = Some("did not answer within");
        let no_view = Some("no matching mounted view");
        let upgrading = Some(node_runtime::UPGRADING);
        #[rustfmt::skip]
        let table = [
            (Mounted, Answers,           [refused, refused, refused]),
            (Mounted, ForgetsTheUnmount, [served, served, served]),
            (Closing, Answers,           [None, None, None]),
            (Ended,   Answers,           [None, None, no_view]),
            (Mounted, Silent,            [silent, silent, no_answer]),
            (Closing, Silent,            [silent, None, no_answer]),
            (Ended,   Silent,            [silent, None, no_answer]),
            (Mounted, Replaced,          [unknown, unknown, None]),
            (Closing, Replaced,          [unknown, None, None]),
            (Ended,   Replaced,          [unknown, None, None]),
            (Mounted, Upgraded,          [unknown, unknown, None]),
            (Closing, Upgraded,          [unknown, None, None]),
            (Ended,   Upgraded,          [unknown, None, no_view]),
            (Mounted, HandsOver,         [upgrading, upgrading, upgrading]),
            (Closing, HandsOver,         [unknown, None, upgrading]),
            (Ended,   HandsOver,         [unknown, upgrading, upgrading]),
        ];
        let answers_as = |becomes, daemon, command, said: Option<&str>| {
            let row = std::sync::Arc::new(std::sync::Mutex::new(Row {
                becomes,
                daemon,
                views: vec![view(1)],
                incarnation: 0,
                asked: None,
                listed: 0,
            }));
            let listed = row.clone();
            let stand_in = StandInDaemon::new(
                move || listed.lock().unwrap().list(),
                move |_| row.lock().unwrap().unmount(),
            );
            if command == Again {
                stand_in.umount(true);
            }
            let error = stand_in.umount(command == NoWait);
            let as_said = match (&error, said) {
                (Some(error), Some(said)) => error.contains(said),
                (error, said) => error.is_none() && said.is_none(),
            };
            assert!(as_said, "{becomes:?}, {daemon:?}, {command:?}: {error:?}");
        };
        // (A silent daemon takes `umount` its bound for one answer.)
        std::thread::scope(|scope| {
            for (becomes, daemon, answers) in table {
                for (command, said) in [Umount, NoWait, Again].into_iter().zip(answers) {
                    scope.spawn(move || answers_as(becomes, daemon, command, said));
                }
            }
        });
    }

    fn umount_of_a_daemon_that_exits_before_answering(
        exit: DaemonExit,
        no_wait: bool,
    ) -> Result<()> {
        use constellation_control::transport::{
            ensure_socket_dir, forget_socket, record_socket, UnixSocketListener,
        };
        let root = tempfile::tempdir().unwrap();
        let state_dir = root.path().join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let run = root.path().join("run");
        ensure_socket_dir(&run).unwrap();
        let socket = run.join("control.sock");

        let daemon = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (events, stand_in_events) = std::sync::mpsc::channel::<StandIn>();
        let mut router = constellation_control::Router::new();
        router.register::<cm::ViewList, _, _>(|_, _| async {
            Ok(api::ViewListing {
                views: vec![api::ViewInfo {
                    id: 1,
                    mountpoint: "/stand-in".to_string(),
                    subtree: "/".into(),
                    ..Default::default()
                }],
                exits_when_empty: true,
                ..Default::default()
            })
        });
        let dir = state_dir.clone();
        let unmounted = events.clone();
        router.register::<cm::ViewUnmount, _, _>(move |_, _| {
            let (dir, unmounted) = (dir.clone(), unmounted.clone());
            async move {
                node_runtime::record_shutdown_result(
                    &dir,
                    &Err(anyhow::anyhow!(
                        "final flush failed: 1 pending chunk upload(s) left on disk"
                    )),
                    None,
                );
                forget_socket(&dir);
                let _ = unmounted.send(StandIn::Unmounted);
                std::future::pending::<Result<api::Ack, constellation_control::ControlError>>()
                    .await
            }
        });
        let server = {
            let _guard = daemon.enter();
            let listener = UnixSocketListener::bind(&socket).unwrap();
            record_socket(&state_dir, &socket).unwrap();
            constellation_control::server::serve_router(listener, std::sync::Arc::new(router))
                .unwrap()
        };
        // A `umount` that fails before it asks lets the stand-in go too.
        let stand_in = std::thread::spawn(move || {
            if stand_in_events.recv() != Ok(StandIn::Unmounted) {
                return;
            }
            match exit {
                DaemonExit::Exits => daemon.shutdown_background(),
                DaemonExit::CancelsCalls => {
                    daemon.block_on(server.shutdown());
                    // Alive until the cancelled call has been answered.
                    let _ = stand_in_events.recv();
                }
            }
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // Resolved against a registry of the test's own (there is none:
        // "/" needs no entry), not the one `CONSTELLATION_REGISTRY` names.
        let resolved = manager::Manager::at(
            root.path().join("registry.toml"),
            constellation_platform::native().clone(),
        )
        .resolve("/")
        .unwrap();
        let umount = || {
            let state_dir = Some(state_dir.clone());
            let umount = umount_resolved(
                "/",
                resolved.clone(),
                state_dir,
                no_wait,
                false,
                SILENCE * 100,
            );
            let limit = std::time::Duration::from_secs(120);
            let ended = rt.block_on(async { tokio::time::timeout(limit, umount).await });
            ended.expect("umount hung")
        };
        let result = umount();
        let _ = events.send(StandIn::UmountReturned);
        stand_in.join().unwrap();
        umount().expect_err("an `umount` with no daemon succeeded");
        result
    }
}
