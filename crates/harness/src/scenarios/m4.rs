//! Plan 30 §M4 scenarios: poison-record isolation, the holder-only
//! publish measurement, and the whole-cluster checks the chaos scenarios
//! run after their history checkers (convergence at quiescence including a
//! fresh replica, and exactly-once in the log).

use super::{eventually, journal_drained, raw_key, setup, ts, wait_for_p2p};
use crate::client::Client;
use crate::s3env::{S3Env, BUCKET};
use anyhow::{Context, Result};
use std::io::Read;
use std::time::{Duration, Instant};

// ------------------------------------------------------------ bucket reads

/// Every key under `prefix` (ListObjectsV2, all pages), unproxied.
fn list_keys(endpoint: &str, prefix: &str) -> Result<Vec<String>> {
    let mut keys = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let mut url = format!("{endpoint}/{BUCKET}?list-type=2&prefix={prefix}");
        if let Some(t) = &token {
            url.push_str("&continuation-token=");
            url.push_str(&urlencode(t));
        }
        let mut body = String::new();
        get_retrying(&url)
            .with_context(|| format!("listing {prefix}"))?
            .into_reader()
            .read_to_string(&mut body)?;
        let mut rest = body.as_str();
        while let Some(start) = rest.find("<Key>") {
            let after = &rest[start + 5..];
            let Some(end) = after.find("</Key>") else {
                break;
            };
            keys.push(after[..end].to_string());
            rest = &after[end..];
        }
        let truncated = body.contains("<IsTruncated>true</IsTruncated>");
        token = body.find("<NextContinuationToken>").and_then(|s| {
            let after = &body[s + "<NextContinuationToken>".len()..];
            after
                .find("</NextContinuationToken>")
                .map(|e| after[..e].to_string())
        });
        if !truncated || token.is_none() {
            return Ok(keys);
        }
    }
}

/// A GET that retries what a busy S3 emulator does now and then (a reset
/// connection, a refused one): three tries, 1 s apart. A status is an
/// answer and is not retried.
fn get_retrying(url: &str) -> std::result::Result<ureq::Response, Box<ureq::Error>> {
    let mut tries = 0;
    loop {
        match crate::s3auth::get(url).call() {
            Err(ureq::Error::Transport(_)) if tries < 2 => {
                tries += 1;
                std::thread::sleep(Duration::from_secs(1));
            }
            other => return other.map_err(Box::new),
        }
    }
}

fn urlencode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// Every `Completed { rid }` in the filesystem's log, in log order: the
/// input of the log-level exactly-once check. A non-E2E segment is a zstd
/// postcard `(v, node, epoch, records)` (`cli::shipper::SegmentEnvelope`).
pub(crate) fn logged_completions(
    endpoint: &str,
    prefix: &str,
) -> Result<Vec<constellation_chaos::LoggedCompletion>> {
    let mut out = Vec::new();
    let mut keys = list_keys(endpoint, &format!("{prefix}/log/p0/"))?;
    keys.sort();
    for key in keys {
        let Some(seq) = key
            .rsplit('/')
            .next()
            .and_then(|n| n.strip_suffix(".zst"))
            .and_then(|n| u64::from_str_radix(n, 16).ok())
        else {
            continue;
        };
        let mut compressed = Vec::new();
        match get_retrying(&raw_key(endpoint, &key)) {
            Ok(resp) => {
                resp.into_reader().read_to_end(&mut compressed)?;
            }
            // Retention GC may delete a segment between the LIST and the
            // GET; its completions are older than anything in doubt.
            Err(e) if matches!(*e, ureq::Error::Status(404, _)) => continue,
            Err(e) => return Err(e).with_context(|| format!("fetching {key}")),
        }
        let payload =
            zstd::decode_all(&compressed[..]).with_context(|| format!("decompressing {key}"))?;
        let (v, node, epoch, records): (u32, u64, u64, Vec<constellation_meta::LogRecord>) =
            postcard::from_bytes(&payload).with_context(|| format!("decoding {key}"))?;
        // Plan 30 §M7 bumped the wire envelope to v3 (`through`) and §M9
        // added `rows`; both are appended fields this prefix decode never
        // reads, so only the version constant itself needed updating.
        anyhow::ensure!(v == 3, "{key}: unexpected segment envelope version {v}");
        for (index, rec) in records.iter().enumerate() {
            // Plan 30 §M13: a `Refused` (an inbox refusal the holder
            // shipped) is an outcome too.
            let (rid, refused) = match rec {
                constellation_meta::LogRecord::Completed { rid } => (rid, false),
                constellation_meta::LogRecord::Refused { rid, .. } => (rid, true),
                _ => continue,
            };
            out.push(constellation_chaos::LoggedCompletion {
                segment: seq,
                index,
                node,
                epoch,
                rid: (rid.node, rid.incarnation, rid.seq),
                refused,
            });
        }
    }
    Ok(out)
}

/// One log segment's `(seq, node, epoch)`.
pub(crate) type Tenure = (u64, u64, u64);

/// Every log segment's tenure, in log order: `(seq, node, epoch)` from
/// its envelope (`crate::verify::s3_log_check`), and how many segments
/// were listed. A segment that does not decode as a plain one (an E2E
/// filesystem's) is skipped: the caller compares the two counts.
pub(crate) fn segment_tenures(endpoint: &str, prefix: &str) -> Result<(usize, Vec<Tenure>)> {
    let mut out = Vec::new();
    let mut keys = list_keys(endpoint, &format!("{prefix}/log/p0/"))?;
    keys.sort();
    let listed = keys.len();
    for key in keys {
        let Some(seq) = key
            .rsplit('/')
            .next()
            .and_then(|n| n.strip_suffix(".zst"))
            .and_then(|n| u64::from_str_radix(n, 16).ok())
        else {
            continue;
        };
        let mut compressed = Vec::new();
        match get_retrying(&raw_key(endpoint, &key)) {
            Ok(resp) => {
                resp.into_reader().read_to_end(&mut compressed)?;
            }
            Err(e) if matches!(*e, ureq::Error::Status(404, _)) => continue,
            Err(e) => return Err(e).with_context(|| format!("fetching {key}")),
        }
        let Ok(payload) = zstd::decode_all(&compressed[..]) else {
            continue;
        };
        let Ok(((_v, node, epoch), _)) = postcard::take_from_bytes::<(u32, u64, u64)>(&payload)
        else {
            continue;
        };
        out.push((seq, node, epoch));
    }
    Ok((listed, out))
}

/// `s3://bucket/prefix` → `prefix`.
fn prefix_of(backend: &str) -> Result<&str> {
    backend
        .strip_prefix(&format!("s3://{BUCKET}/"))
        .context("backend is not under the harness bucket")
}

// --------------------------------------------------- chaos post-run checks

/// Plan 30 §M4 item 5's whole-cluster checks, run after a chaos run's
/// history checkers passed:
///
/// 1. every node drains (journal, pending uploads, speculation);
/// 2. a fresh node bootstraps from the bucket (head commit plus the log);
/// 3. **convergence at quiescence**: every node's tree under `work_root`,
///    the fresh node's included, is identical
///    (`constellation_chaos::check_convergence`);
/// 4. **exactly-once in the log**: no rid completes twice
///    (`constellation_chaos::check_log_completions`).
pub(super) fn after_chaos(
    env: &S3Env,
    root: &std::path::Path,
    backend: &str,
    clients: &[&Client],
    work_root: &str,
) -> Result<()> {
    for c in clients {
        eventually(
            &format!("{} drains after the chaos run", c.name),
            Duration::from_secs(120),
            || {
                journal_drained(c)?;
                let spec = c.control_status()?["speculation"].clone();
                anyhow::ensure!(
                    spec["outstanding"].as_u64() == Some(0)
                        && spec["pending_replay"].as_u64() == Some(0),
                    "speculation still outstanding: {spec}"
                );
                Ok(())
            },
        )?;
    }
    let mut fresh = Client::new(root, "fresh", &env.endpoint, backend)?.with_own_node_key();
    fresh
        .mount()
        .context("bootstrapping a fresh replica after the chaos run")?;
    let result = (|| -> Result<()> {
        let mut named: Vec<(&str, &Client)> =
            clients.iter().map(|c| (c.name.as_str(), *c)).collect();
        named.push(("fresh", &fresh));
        let mut last = None;
        let converged = eventually(
            "every replica, a fresh one included, shows the same tree",
            Duration::from_secs(120),
            || {
                let mut snaps = Vec::new();
                for (name, c) in &named {
                    let tree = constellation_chaos::snapshot_tree(&c.mnt.join(work_root))
                        .with_context(|| format!("walking {name}'s tree"))?;
                    snaps.push((name.to_string(), tree));
                }
                let verdict = constellation_chaos::check_convergence(&snaps);
                last = verdict.as_ref().err().cloned();
                verdict.map_err(|e| anyhow::anyhow!("{e}"))
            },
        );
        if let Err(e) = converged {
            if let Some(failure) = last {
                eprintln!("    convergence_at_quiescence: {failure}");
            }
            return Err(e);
        }
        let completions = logged_completions(&env.direct_endpoint, prefix_of(backend)?)?;
        eprintln!(
            "    exactly_once_log: {} outcomes (completions and refusals) across the log, each \
             rid once",
            completions.len()
        );
        constellation_chaos::check_log_completions(&completions)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(())
    })();
    let _ = fresh.unmount();
    result
}

// ---------------------------------------------- holder-only publishing

/// Plan 30 §M4 item 3's measurement: S3 requests per node, by bucket area,
/// on an idle and on a busy 3-node cluster, with only the lease holder
/// publishing commits. Each node talks to S3 through its own counting
/// relay. The idle publish interval is shortened to 2 s so that both the
/// holder's idle publish and the followers' head checks
/// (`TreePublisher::follow_head`) fall inside each window.
///
/// Asserted: a node that did not hold the lease during a window PUTs no
/// commit (the publish-only write). A condemned-list read is *not*
/// holder-exclusive — `ChunkStore::put_chunk_mode` consults it after
/// every dedup hit (an upload that found its chunk already in S3), from
/// any writer, as the anti-resurrection guard (`gc::CondemnedView`,
/// unrelated to plan 30 §M4; a unique chunk no longer reads it) — so it
/// is reported per node for the measurement record but not asserted to
/// be zero for a non-holder. The per-area
/// breakdown is printed for the milestone's measurement record.
pub(super) fn publish_only_holder(seed: u64) -> Result<()> {
    const WINDOW_S: u64 = 20;
    let (env, root) = setup("publish-only-holder")?;
    let _proxy = env.s3_proxy()?;
    let prefix = format!("pub-holder-{}", ts());
    let backend = format!("s3://{BUCKET}/{prefix}");
    let counters = [
        env.counting_proxy()?,
        env.counting_proxy()?,
        env.counting_proxy()?,
    ];
    let mk = |name: &str, endpoint: &str| -> Result<Client> {
        Ok(Client::new(root.path(), name, endpoint, &backend)?
            .with_own_node_key()
            .with_env("CONSTELLATION_PUBLISH_IDLE_S", "2")
            .with_env("CONSTELLATION_SYNC_IDLE_MAX_MS", "2000")
            // Keep the lease where it starts: the assertion is per holder.
            .with_env("CONSTELLATION_LEASE_PLACEMENT", "off")
            .with_env("CONSTELLATION_LEASE_IDLE_RELEASE_MS", "600000"))
    };
    let mut a = mk("pub-a", &counters[0].endpoint())?;
    let mut b = mk("pub-b", &counters[1].endpoint())?;
    let mut c = mk("pub-c", &counters[2].endpoint())?;
    a.fs_create()?;
    a.mount()?;
    b.mount()?;
    c.mount()?;
    wait_for_p2p(&[&a, &b, &c])?;
    std::fs::write(a.mnt.join("marker"), b"holder")?;
    for f in [&b, &c] {
        eventually(
            &format!("marker reaches {}", f.name),
            Duration::from_secs(60),
            || {
                anyhow::ensure!(std::fs::read(f.mnt.join("marker"))? == b"holder");
                Ok(())
            },
        )?;
    }
    eventually("the writer drains", Duration::from_secs(60), || {
        journal_drained(&a)
    })?;
    let clients = [&a, &b, &c];
    let held = |c: &Client| -> bool {
        c.control_status()
            .map(|s| s["lease"]["held"] == true)
            .unwrap_or(false)
    };

    let mut windows = Vec::new();
    for busy in [false, true] {
        let holders_before: Vec<bool> = clients.iter().map(|c| held(c)).collect();
        for counter in &counters {
            counter.reset();
        }
        if busy {
            let deadline = std::time::Instant::now() + Duration::from_secs(WINDOW_S);
            let handles: Vec<_> = clients
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    let dir = c.mnt.clone();
                    std::thread::spawn(move || -> Result<u64> {
                        let mut n = 0u64;
                        while std::time::Instant::now() < deadline {
                            let data = super::pattern(seed ^ (i as u64) << 32 ^ n, 512);
                            std::fs::write(dir.join(format!("busy-{i}-{n}")), &data)?;
                            n += 1;
                            std::thread::sleep(Duration::from_millis(20));
                        }
                        Ok(n)
                    })
                })
                .collect();
            for h in handles {
                h.join()
                    .map_err(|_| anyhow::anyhow!("writer thread panicked"))??;
            }
            for c in clients {
                eventually("busy window drains", Duration::from_secs(60), || {
                    journal_drained(c)
                })?;
            }
            // One idle-publish interval after the burst.
            std::thread::sleep(Duration::from_secs(4));
        } else {
            std::thread::sleep(Duration::from_secs(WINDOW_S));
        }
        let holders_after: Vec<bool> = clients.iter().map(|c| held(c)).collect();
        let label = if busy { "busy" } else { "idle" };
        for ((i, client), counter) in clients.iter().enumerate().zip(&counters) {
            counter.ensure_sane()?;
            let requests = counter.requests();
            let tally = crate::reqlog::tally(&requests);
            let commit_puts = requests
                .iter()
                .filter(|r| r.method == "PUT" && r.touches("/commits/"))
                .count();
            let condemned_reads = requests
                .iter()
                .filter(|r| r.method == "GET" && r.touches("gc/condemned"))
                .count();
            let was_holder = holders_before[i] || holders_after[i];
            eprintln!(
                "    publish-only-holder: {label} {WINDOW_S}s {:>6} holder={was_holder} {tally} \
                 commit PUTs={commit_puts} condemned GETs={condemned_reads}\n        by area: {}",
                client.name,
                crate::reqlog::breakdown(&requests)
            );
            if !was_holder {
                // Condemned-list reads are not part of this assertion: see
                // the function doc — any writer's dedup hits read it,
                // holder or not.
                anyhow::ensure!(
                    commit_puts == 0,
                    "{} never held the lease during the {label} window but published \
                     {commit_puts} commit PUT(s)",
                    client.name
                );
            }
            windows.push((label, client.name.clone(), was_holder, commit_puts));
        }
    }
    anyhow::ensure!(
        windows
            .iter()
            .any(|(label, _, holder, puts)| *label == "busy" && *holder && *puts > 0),
        "no commit was published by the holder during the busy window: {windows:?}"
    );
    a.unmount()?;
    b.unmount()?;
    c.unmount()?;
    Ok(())
}

// -------------------------------------------------- poison isolation

/// Plan 30 §M4 item 2: one unrecoverable pending chunk holds back only the
/// records that need it.
///
/// Deterministic by construction (round 2; round 1 cut A's S3 path and
/// deleted the cache file by hand, racing an upload round that could
/// already hold the bytes). Two test-only fault points on A
/// (`cli::fault`): `CONSTELLATION_FAULT_LOSE_CHUNKS` makes the upload pass
/// drop `broken`'s one chunk from the cache right before reading it, and
/// `CONSTELLATION_FAULT_HOLD_SYNC_FILE` holds A's sync rounds while a file
/// exists (A acknowledges with `<file>.held`, so no round is in flight when
/// the writes happen). With the rounds held, A (the holder, write-back)
/// writes `broken`, `chmod`s it (a record that depends on the held
/// manifest) and writes an unrelated `after`; then the hold is lifted, and
/// the very first round's upload pass finds `broken`'s chunk gone.
///
/// Checked:
/// - **other inodes ship**: B sees `after` and `broken`'s create (empty,
///   mode unchanged) — everything but the held manifest and the chmod;
/// - **status**: A's `status.held` lists the inode with its lost chunk;
/// - **other inodes publish**: A publishes a new commit while the records
///   are held, and a fresh node D bootstrapped from the bucket (head
///   commit plus log) sees exactly what B sees;
/// - **`repair drop-held`** replays the chmod (B sees mode 0600),
///   materializes `/.constellation-conflict/broken@…` (full length, the lost
///   chunk a hole of zeros), and leaves A's held set and journal empty.
pub(super) fn poison_record_isolation(seed: u64) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let (env, root) = setup("poison-record-isolation")?;
    let _proxy = env.s3_proxy()?;
    let prefix = format!("poison-{}", ts());
    let backend = format!("s3://{BUCKET}/{prefix}");
    let lost = super::pattern(seed, 64 * 1024);
    let lost_hex = blake3::hash(&lost).to_hex().to_string();
    let hold = root.path().join("hold-sync");
    let held_marker = root.path().join("hold-sync.held");
    let mut a = Client::new(root.path(), "poison-a", &env.endpoint, &backend)?
        .with_own_node_key()
        .with_write_mode("back")
        .with_env("CONSTELLATION_LEASE_PLACEMENT", "off")
        .with_env("CONSTELLATION_PUBLISH_IDLE_S", "1")
        .with_env("CONSTELLATION_SYNC_IDLE_MAX_MS", "1000")
        .with_env("CONSTELLATION_FAULT_LOSE_CHUNKS", &lost_hex)
        .with_env(
            "CONSTELLATION_FAULT_HOLD_SYNC_FILE",
            &hold.display().to_string(),
        );
    let mut b = Client::new(root.path(), "poison-b", &env.endpoint, &backend)?.with_own_node_key();
    a.fs_create()?;
    a.mount()?;
    b.mount()?;
    wait_for_p2p(&[&a, &b])?;
    std::fs::write(a.mnt.join("before"), b"shipped before the hold")?;
    eventually("A drains", Duration::from_secs(60), || journal_drained(&a))?;
    let a_node = a.control_status()?["node_id"]
        .as_u64()
        .context("A reports no node_id")?;
    let b_id = b.control_status()?["node_id"]
        .as_u64()
        .context("B reports no node_id")?;
    // Since ADR-40 and ADR-50 A, with B mounted, answers a write only once
    // the archive or a backup holds it. The hold below stops the rounds
    // that would bring a backup in, so B is A's backup before it starts:
    // the held records are then acknowledged on B's copy, as the premise
    // (acknowledged locally, unshipped) needs.
    eventually("A lists B as its backup", Duration::from_secs(30), || {
        let ack = a.control_status()?["ack"].clone();
        let backups: Vec<u64> = ack["backups"]
            .as_array()
            .map(|v| v.iter().filter_map(|x| x.as_u64()).collect())
            .unwrap_or_default();
        anyhow::ensure!(
            ack["policy"] == "backup" && backups == [b_id],
            "A's backup set is not [B]: {ack}"
        );
        Ok(())
    })?;

    // Hold A's rounds; wait until one has seen the hold.
    std::fs::write(&hold, b"hold")?;
    eventually("A's sync rounds are held", Duration::from_secs(30), || {
        anyhow::ensure!(held_marker.exists(), "no round has seen the hold yet");
        Ok(())
    })?;
    std::fs::write(a.mnt.join("broken"), &lost)?;
    std::fs::set_permissions(a.mnt.join("broken"), std::fs::Permissions::from_mode(0o600))?;
    std::fs::write(a.mnt.join("after"), b"written after the broken file")?;
    let commits_before = super::commit_keys(&env.direct_endpoint, &prefix)?.len();
    std::fs::remove_file(&hold)?;

    // Everything that does not need the lost chunk ships.
    eventually("B sees the unrelated file", Duration::from_secs(60), || {
        anyhow::ensure!(std::fs::read(b.mnt.join("after"))? == b"written after the broken file");
        Ok(())
    })?;
    let ino = {
        let mut found = None;
        eventually("A reports the held set", Duration::from_secs(60), || {
            let held = a.control_status()?["held"].clone();
            let inodes = held["inodes"].as_array().cloned().unwrap_or_default();
            anyhow::ensure!(
                held["transactions"].as_u64().unwrap_or(0) >= 2 && inodes.len() == 1,
                "the manifest and the chmod are not both held: {held}"
            );
            anyhow::ensure!(
                inodes[0]["missing_chunks"]
                    .as_array()
                    .is_some_and(|m| m.len() == 1 && m[0] == lost_hex.as_str()),
                "the lost chunk is not listed: {held}"
            );
            found = inodes[0]["ino"].as_u64();
            Ok(())
        })?;
        found.context("held inode has no ino")?
    };
    let on_b = std::fs::metadata(b.mnt.join("broken"))
        .context("the broken file's create (it names no chunk) ships")?;
    anyhow::ensure!(
        on_b.len() == 0 && on_b.permissions().mode() & 0o777 != 0o600,
        "B must see neither the held manifest nor the chmod that depends on it: size {} mode {:o}",
        on_b.len(),
        on_b.permissions().mode() & 0o777
    );

    // The holder keeps publishing while the records are held, and what it
    // publishes is the log prefix: a fresh node sees what B sees.
    eventually(
        "A publishes a commit while records are held",
        Duration::from_secs(60),
        || {
            let keys = super::commit_keys(&env.direct_endpoint, &prefix)?;
            anyhow::ensure!(keys.len() > commits_before, "no new commit yet");
            let head = super::read_commit(&env.direct_endpoint, keys.last().unwrap())?;
            anyhow::ensure!(
                head["author"].as_u64() == Some(a_node),
                "head commit not A's: {head}"
            );
            anyhow::ensure!(
                a.control_status()?["held"]["transactions"]
                    .as_u64()
                    .unwrap_or(0)
                    >= 2,
                "the held records went away before the commit"
            );
            Ok(())
        },
    )?;
    let mut d = super::fresh_node(
        &env,
        root.path(),
        &backend,
        b"written after the broken file",
    )?;
    let on_d = (|| -> Result<()> {
        let m = std::fs::metadata(d.mnt.join("broken"))?;
        anyhow::ensure!(
            m.len() == 0 && m.permissions().mode() & 0o777 == on_b.permissions().mode() & 0o777,
            "a fresh node must see what B sees: size {} mode {:o}",
            m.len(),
            m.permissions().mode() & 0o777
        );
        Ok(())
    })();
    d.unmount()?;
    on_d?;

    // Drop it.
    let copies = super::drop_held_as_shown(&a, &[ino], &[])?;
    eventually(
        "the chmod replays and reaches B",
        Duration::from_secs(60),
        || {
            let m = std::fs::metadata(b.mnt.join("broken"))?;
            anyhow::ensure!(
                m.permissions().mode() & 0o777 == 0o600,
                "mode not yet replayed"
            );
            Ok(())
        },
    )?;
    eventually(
        "the conflict copy reaches B",
        Duration::from_secs(60),
        || {
            let dir = b.mnt.join(".constellation-conflict");
            let names: Vec<String> = std::fs::read_dir(&dir)?
                .filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect();
            let copy = names
                .iter()
                .find(|n| n.starts_with("broken@"))
                .with_context(|| format!("no broken@ copy yet: {names:?}"))?;
            let data = std::fs::read(dir.join(copy))?;
            anyhow::ensure!(
                data.len() == lost.len() && data.iter().all(|b| *b == 0),
                "the conflict copy must keep the length with the lost chunk as a hole"
            );
            Ok(())
        },
    )?;
    eventually(
        "A's held set and journal drain",
        Duration::from_secs(60),
        || {
            let status = a.control_status()?;
            anyhow::ensure!(
                status["held"]["transactions"].as_u64() == Some(0)
                    && status["held"]["inodes"]
                        .as_array()
                        .is_some_and(|i| i.is_empty())
                    && status["speculation"]["copies_pending"].as_u64() == Some(0),
                "still held: {} / {}",
                status["held"],
                status["speculation"]
            );
            super::copies_are_as_shown(&a, &copies)?;
            journal_drained(&a)
        },
    )?;
    // B is A's backup, so the held manifest and the chmod also sat in its
    // copy of A's tail. Kill A and let B seal and take over: nothing that
    // names the lost chunk may come back from that copy.
    a.kill9()?;
    eventually(
        "B takes the lease over from the dead A",
        Duration::from_secs(90),
        || {
            std::fs::write(b.mnt.join("after-kill"), b"b")?;
            Ok(())
        },
    )?;
    let m = std::fs::metadata(b.mnt.join("broken"))?;
    anyhow::ensure!(
        m.len() == 0 && m.permissions().mode() & 0o777 == 0o600,
        "after B's takeover `broken` is not the replayed create plus chmod: size {} mode {:o}",
        m.len(),
        m.permissions().mode() & 0o777
    );
    let copies = std::fs::read_dir(b.mnt.join(".constellation-conflict"))?
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("broken@"))
        .count();
    anyhow::ensure!(
        copies == 1,
        "{copies} broken@ conflict copies after the takeover"
    );
    let held = b.control_status()?["held"].clone();
    anyhow::ensure!(
        held["transactions"].as_u64() == Some(0)
            && held["inodes"].as_array().is_some_and(|i| i.is_empty()),
        "B holds records after its takeover from A's tail: {held}"
    );
    b.unmount()?;
    Ok(())
}

/// A node may leave only when nothing is left that would be gone with it. A's
/// upload pass loses the one chunk of `broken` (the fault knob of
/// [`poison_record_isolation`]), so its manifest is held for good.
///
/// Checked: A's leave is refused and names the chunk; A stays enrolled, still
/// holds the record, and a writer that ran through the refusal lost no write
/// and got no error; after `repair drop-held` the leave succeeds, B has every
/// file and the conflict copy, and A's directory does not mount again.
pub(super) fn leave_with_work_left(seed: u64) -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (env, root) = setup("leave-with-work-left")?;
    let _proxy = env.s3_proxy()?;
    let backend = format!("s3://{BUCKET}/leaveleft-{}", ts());
    let lost = super::pattern(seed, 64 * 1024);
    let lost_hex = blake3::hash(&lost).to_hex().to_string();
    let mut a = Client::new(root.path(), "leaveleft-a", &env.endpoint, &backend)?
        .with_own_node_key()
        .with_write_mode("back")
        .with_env("CONSTELLATION_LEASE_PLACEMENT", "off")
        .with_env("CONSTELLATION_FAULT_LOSE_CHUNKS", &lost_hex);
    let mut b =
        Client::new(root.path(), "leaveleft-b", &env.endpoint, &backend)?.with_own_node_key();
    a.fs_create()?;
    a.mount()?;
    b.mount()?;
    wait_for_p2p(&[&a, &b])?;
    // (Without a backup the write below is answered by the log only, which
    // never has it: see `poison_record_isolation`.)
    std::fs::write(a.mnt.join("before"), b"shipped")?;
    let b_id = b.control_status()?["node_id"].as_u64();
    eventually("A lists B as its backup", Duration::from_secs(30), || {
        let ack = a.control_status()?["ack"].clone();
        anyhow::ensure!(
            b_id.is_some() && ack["backups"][0].as_u64() == b_id,
            "A's backup is not B: {ack}"
        );
        Ok(())
    })?;
    std::fs::write(a.mnt.join("broken"), &lost)?;
    let held_inode = |a: &Client| -> Result<u64> {
        let held = a.control_status()?["held"].clone();
        held["inodes"]
            .as_array()
            .and_then(|i| i.first())
            .and_then(|i| i["ino"].as_u64())
            .with_context(|| format!("no inode is held: {held}"))
    };
    eventually("A holds the record", Duration::from_secs(60), || {
        held_inode(&a).map(|_| ())
    })?;
    let ino = held_inode(&a)?;

    let stop = AtomicBool::new(false);
    let dir = a.mnt.clone();
    let (refused, took, written) = std::thread::scope(|scope| {
        let writer = scope.spawn(|| -> Result<u32> {
            let mut n = 0;
            while !stop.load(Ordering::Relaxed) {
                let name = format!("during-{n}");
                std::fs::write(dir.join(&name), &name).with_context(|| name.clone())?;
                n += 1;
                std::thread::sleep(Duration::from_millis(100));
            }
            Ok(n)
        });
        std::thread::sleep(Duration::from_secs(1));
        let asked = std::time::Instant::now();
        let refused = a.leave(None, false);
        let took = asked.elapsed();
        std::thread::sleep(Duration::from_secs(1));
        stop.store(true, Ordering::Relaxed);
        (refused, took, writer.join().expect("the writer"))
    });
    let Err(refused) = refused else {
        anyhow::bail!("A left with a record that nobody else has");
    };
    let refused = format!("{refused:#}");
    eprintln!("    leave-with-work-left: {refused}");
    anyhow::ensure!(refused.contains("1 chunks not uploaded"), "{refused}");
    // (The lost chunk is known before the flush that could never end.)
    anyhow::ensure!(took < Duration::from_secs(60), "refused after {took:?}");
    let written = written.context("a write during the refused leave")?;
    anyhow::ensure!(written > 0, "the writer never ran");
    let status = a.control_status()?;
    anyhow::ensure!(
        status["enrolled"] == true && status["leave"].is_null(),
        "A is not simply a member again: {} / {}",
        status["enrolled"],
        status["leave"]
    );
    anyhow::ensure!(held_inode(&a)? == ino, "the held record is gone");
    std::fs::write(a.mnt.join("afterwards"), b"still a member")?;

    super::drop_held_as_shown(&a, &[ino], &[])?;
    // (The conflict copy still has to be made: until then the leave says so.)
    let deadline = std::time::Instant::now() + Duration::from_secs(180);
    while let Err(e) = a.leave(None, false) {
        let e = format!("{e:#}");
        anyhow::ensure!(
            e.contains("would be lost") || e.contains("wait to run again"),
            "refused for another reason: {e}"
        );
        anyhow::ensure!(std::time::Instant::now() < deadline, "never left: {e}");
        std::thread::sleep(Duration::from_secs(1));
    }
    eventually("B has everything", Duration::from_secs(60), || {
        for n in 0..written {
            let name = format!("during-{n}");
            anyhow::ensure!(
                std::fs::read(b.mnt.join(&name))? == name.as_bytes(),
                "{name}"
            );
        }
        anyhow::ensure!(std::fs::read(b.mnt.join("afterwards"))? == b"still a member");
        let copies = std::fs::read_dir(b.mnt.join(".constellation-conflict"))?
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with("broken@"))
            .count();
        anyhow::ensure!(copies == 1, "{copies} conflict copies of broken");
        Ok(())
    })?;
    anyhow::ensure!(
        a.mount().is_err(),
        "the directory of a node that left mounted"
    );
    b.unmount()?;
    Ok(())
}

/// Plan 46 M0.2 (C2g′): `repair drop-held` and another node's rows.
///
/// The `poison-record-isolation` fault on a lone holder A (no backups, so
/// its answers to another node wait for the log; write-back), plus a
/// second node B that writes into the directory the dropped file's rename
/// touched. With A's rounds held, A writes `d/broken` (the seed) and
/// renames it to `d/renamed` (a dependent that touches `d`), and B —
/// whose ops A forwards — makes `d/sub` and writes `d/sub/f` into it. A's
/// journal now holds B's `mkdir` (and, once it is answered, the create
/// inside it) behind the seed by key, unanswered: their answers wait for a
/// log the held rows block. The hold is lifted, the round finds the chunk
/// gone, and `repair drop-held` rolls the lot back.
///
/// Before option B A queued B's rows again beside B's own retries (two
/// live copies of B's `mkdir`), replayed the create inside `d/sub` with no
/// `d/sub`, and B's write failed or landed twice. Now B's rows are
/// placeholders, their dependents wait behind them, and B's retries
/// execute in their place.
///
/// A also makes `d/sub/inner` and writes `d/sub/inner/g` into B's
/// directory, once it has executed B's `mkdir`: A's own acknowledged
/// writes, dependents of B's row. They replay behind B's placeholder, on the
/// state B's retry leaves; replayed ahead of the retry the `mkdir` is
/// refused (no `d/sub`) and becomes a second conflict copy.
///
/// Checked:
/// - **B's writes succeed**: `mkdir d/sub` and `write d/sub/f` return `Ok`
///   (a refusal or an `EIO` would be a lost write), once the drop is run;
/// - **byte-exact convergence**: A, B and a fresh node D see the same tree,
///   every file's bytes included, `d/sub/f` is B's payload and
///   `d/sub/inner/g` A's;
/// - **exactly one conflict copy**: the seed's, the full length of the lost
///   file with zeros for the lost chunk;
/// - **no late landing**: nothing changes on A or B in the seconds after the
///   writes returned, A's placeholders are gone and none was settled.
pub(super) fn drop_held_remote_dependents(seed: u64) -> Result<()> {
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    const NAME: &str = "drop-held-remote-dependents";

    /// Every path under `root` (the conflict directories included) with the
    /// file's bytes (`None`: a directory).
    fn tree(root: &Path) -> Result<BTreeMap<String, Option<Vec<u8>>>> {
        fn walk(
            root: &Path,
            dir: &Path,
            out: &mut BTreeMap<String, Option<Vec<u8>>>,
        ) -> Result<()> {
            for e in std::fs::read_dir(dir)? {
                let e = e?;
                let path = e.path();
                let rel = path.strip_prefix(root)?.display().to_string();
                if e.file_type()?.is_dir() {
                    out.insert(rel, None);
                    walk(root, &path, out)?;
                } else {
                    out.insert(rel, Some(std::fs::read(&path)?));
                }
            }
            Ok(())
        }
        let mut out = BTreeMap::new();
        walk(root, root, &mut out)?;
        Ok(out)
    }

    let (env, root) = setup(NAME)?;
    let _proxy = env.s3_proxy()?;
    let prefix = format!("dhrd-{}", ts());
    let backend = format!("s3://{BUCKET}/{prefix}");
    let lost = super::pattern(seed, 64 * 1024);
    let lost_hex = blake3::hash(&lost).to_hex().to_string();
    let payload = super::pattern(seed ^ 0x5eed, 96 * 1024);
    let own = super::pattern(seed ^ 0xa11ce, 8 * 1024);
    let hold = root.path().join("hold-sync");
    let held_marker = root.path().join("hold-sync.held");
    let mut a = Client::new(root.path(), "dhrd-a", &env.endpoint, &backend)?
        .with_own_node_key()
        .with_write_mode("back")
        .with_env("CONSTELLATION_LEASE_PLACEMENT", "off")
        .with_env("CONSTELLATION_PUBLISH_IDLE_S", "1")
        .with_env("CONSTELLATION_SYNC_IDLE_MAX_MS", "1000")
        .with_env("CONSTELLATION_FAULT_LOSE_CHUNKS", &lost_hex)
        .with_env(
            "CONSTELLATION_FAULT_HOLD_SYNC_FILE",
            &hold.display().to_string(),
        );
    let mut b = Client::new(root.path(), "dhrd-b", &env.endpoint, &backend)?.with_own_node_key();
    let mut c = Client::new(root.path(), "dhrd-c", &env.endpoint, &backend)?.with_own_node_key();
    // Since ADR-40 and ADR-50 a holder with mounted peers answers its own
    // writes only once the archive or a backup holds them, and the hold
    // below stops the archive: the first rig (no backups) left A's own
    // create blocked until EIO. C is A's backup, so A's rows are
    // acknowledged on C's copy, unshipped. B is not the backup: it is the
    // requester. B's forwarded rows stay unanswered because they depend by
    // key on A's unshipped rename and manifest (they wait in `AwaitingLog`
    // behind that work), not because the log is held.
    a.fs_create()?;
    a.mount()?;
    c.mount()?;
    wait_for_p2p(&[&a, &c])?;
    std::fs::write(a.mnt.join("f0"), b"zero")?;
    let c_id = c.control_status()?["node_id"]
        .as_u64()
        .context("C reports no node_id")?;
    eventually("A lists C as its backup", Duration::from_secs(30), || {
        let ack = a.control_status()?["ack"].clone();
        let backups: Vec<u64> = ack["backups"]
            .as_array()
            .map(|v| v.iter().filter_map(|x| x.as_u64()).collect())
            .unwrap_or_default();
        anyhow::ensure!(
            ack["policy"] == "backup" && backups == [c_id],
            "A's backup set is not [C]: {ack}"
        );
        Ok(())
    })?;
    b.mount()?;
    wait_for_p2p(&[&a, &b, &c])?;
    std::fs::create_dir(a.mnt.join("d"))?;
    std::fs::write(a.mnt.join("d/before"), b"shipped before the hold")?;
    eventually("A drains", Duration::from_secs(60), || journal_drained(&a))?;
    eventually("B sees d", Duration::from_secs(60), || {
        anyhow::ensure!(std::fs::read(b.mnt.join("d/before"))? == b"shipped before the hold");
        Ok(())
    })?;

    // Hold A's rounds; the seed and its dependent rename on A.
    std::fs::write(&hold, b"hold")?;
    eventually("A's sync rounds are held", Duration::from_secs(30), || {
        anyhow::ensure!(held_marker.exists(), "no round has seen the hold yet");
        Ok(())
    })?;
    std::fs::write(a.mnt.join("d/broken"), &lost)?;
    std::fs::rename(a.mnt.join("d/broken"), a.mnt.join("d/renamed"))?;
    // ADR-59 part A: a directory's times and link count are merged, so B's
    // `mkdir` beside the rename would ship past the held rows and be
    // answered. An explicit `chmod` of `d` writes its inode exclusively and
    // so waits behind the held rename (which merged it); B's `mkdir`,
    // which merges `d` too, then waits behind the chmod: a row of another
    // node held by key, as this scenario needs.
    std::fs::set_permissions(a.mnt.join("d"), std::fs::Permissions::from_mode(0o750))?;

    // B writes into the directory the chmod touched. A forwards-executes
    // it and cannot answer (the log is held): B's ops wait, off this thread.
    let (bmnt, payload_b) = (b.mnt.clone(), payload.clone());
    let writer = std::thread::spawn(move || -> Result<()> {
        std::fs::create_dir(bmnt.join("d/sub")).context("B's mkdir d/sub")?;
        std::fs::write(bmnt.join("d/sub/f"), &payload_b).context("B's write d/sub/f")?;
        Ok(())
    });
    // A's own write into B's directory, once A has executed B's mkdir: a
    // dependent of B's row by key, acknowledged to A's application.
    eventually("A executes B's mkdir", Duration::from_secs(30), || {
        anyhow::ensure!(a.mnt.join("d/sub").is_dir(), "d/sub is not on A yet");
        Ok(())
    })?;
    std::fs::create_dir(a.mnt.join("d/sub/inner"))?;
    std::fs::write(a.mnt.join("d/sub/inner/g"), &own)?;
    std::fs::write(a.mnt.join("after"), b"written after the broken file")?;
    std::fs::remove_file(&hold)?;

    // The round finds the chunk gone: the seed, the rename, the chmod and
    // B's mkdir are held.
    let ino = {
        let mut found = None;
        eventually("A reports the held set", Duration::from_secs(60), || {
            let held = a.control_status()?["held"].clone();
            let inodes = held["inodes"].as_array().cloned().unwrap_or_default();
            anyhow::ensure!(
                held["transactions"].as_u64().unwrap_or(0) >= 4 && inodes.len() == 1,
                "the seed, the rename, the chmod and B's mkdir are not all held: {held}"
            );
            found = inodes[0]["ino"].as_u64();
            Ok(())
        })?;
        found.context("held inode has no ino")?
    };
    anyhow::ensure!(
        !writer.is_finished(),
        "B's mkdir was answered while its row was held"
    );

    // Drop it. B's rows become placeholders; B's retries run in their place.
    let mut params = serde_json::json!({ "ino": ino });
    let preview = a.control("locks.drop_held_preview", params.clone())?;
    params["confirm"] = preview["file"].clone();
    params["may_lose_other_changes"] = true.into();
    let reply = a
        .control("locks.drop_held", params)
        .context("drop-held failed")?;
    let detail = reply["detail"].as_str().unwrap_or_default().to_string();
    eprintln!("    {NAME}: {detail}");
    anyhow::ensure!(detail.contains("another node's unanswered row"), "{detail}");
    let deadline = Instant::now() + Duration::from_secs(90);
    while !writer.is_finished() {
        anyhow::ensure!(
            Instant::now() < deadline,
            "B's writes never returned after the drop"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    writer
        .join()
        .map_err(|_| anyhow::anyhow!("B's writer thread panicked"))?
        .context("B's writes must succeed: the retry of a dropped row runs in its place")?;

    // Convergence, byte-exact, on every node including a fresh one.
    eventually("A's journal drains", Duration::from_secs(60), || {
        let status = a.control_status()?;
        anyhow::ensure!(
            status["held"]["transactions"].as_u64() == Some(0)
                && status["held"]["awaiting"]
                    .as_array()
                    .is_some_and(|w| w.is_empty())
                && status["speculation"]["copies_pending"].as_u64() == Some(0),
            "still held: {} / {}",
            status["held"],
            status["speculation"]
        );
        journal_drained(&a)
    })?;
    eventually("A and B converge", Duration::from_secs(60), || {
        let (ta, tb) = (tree(&a.mnt)?, tree(&b.mnt)?);
        anyhow::ensure!(
            ta == tb,
            "A and B differ:\n  A {:?}\n  B {:?}",
            ta.keys(),
            tb.keys()
        );
        Ok(())
    })?;
    let on_a = tree(&a.mnt)?;
    anyhow::ensure!(
        on_a.get("d/sub/f").and_then(|c| c.as_ref()) == Some(&payload),
        "d/sub/f is not B's payload byte for byte"
    );
    anyhow::ensure!(
        on_a.get("d/sub/inner/g").and_then(|c| c.as_ref()) == Some(&own),
        "A's own write into B's directory did not survive the drop byte for byte"
    );
    anyhow::ensure!(
        on_a.contains_key("d/renamed") && !on_a.contains_key("d/broken"),
        "A's rename was not replayed: {:?}",
        on_a.keys()
    );
    let copies: Vec<(&String, &Vec<u8>)> = on_a
        .iter()
        .filter(|(k, _)| k.contains(".constellation-conflict/"))
        .filter_map(|(k, v)| v.as_ref().map(|v| (k, v)))
        .collect();
    anyhow::ensure!(
        copies.len() == 1,
        "expected exactly one conflict copy, found {:?}",
        copies.iter().map(|(k, _)| *k).collect::<Vec<_>>()
    );
    anyhow::ensure!(
        copies[0].1.len() == lost.len() && copies[0].1.iter().all(|x| *x == 0),
        "the conflict copy must keep the length with the lost chunk as a hole"
    );
    let mut d = super::fresh_node(
        &env,
        root.path(),
        &backend,
        b"written after the broken file",
    )?;
    let on_d = eventually("D converges", Duration::from_secs(60), || {
        anyhow::ensure!(tree(&d.mnt)? == on_a, "D differs from A");
        Ok(())
    });
    d.unmount()?;
    on_d?;

    // No late landing: nothing moves afterwards, and no placeholder was
    // ever settled (B retried them all).
    std::thread::sleep(Duration::from_secs(6));
    anyhow::ensure!(tree(&a.mnt)? == on_a, "A changed after the writes returned");
    anyhow::ensure!(tree(&b.mnt)? == on_a, "B changed after the writes returned");
    let status = a.control_status()?;
    anyhow::ensure!(
        status["ack"]["await_retry_settled"].as_u64() == Some(0),
        "a placeholder was settled as abandoned: {}",
        status["ack"]
    );
    // C is A's backup, so the seed, the rename and B's mkdir also sat in
    // its copy of A's tail. Kill A and let the survivors take over: the
    // tree must stay what it was, and nothing held may come back.
    a.kill9()?;
    eventually(
        "a survivor takes the lease over from the dead A",
        Duration::from_secs(90),
        || {
            std::fs::write(b.mnt.join("after-kill"), b"b")?;
            Ok(())
        },
    )?;
    let mut expected = on_a.clone();
    expected.insert("after-kill".to_string(), Some(b"b".to_vec()));
    eventually(
        "B and C hold the same tree after the takeover",
        Duration::from_secs(60),
        || {
            anyhow::ensure!(
                tree(&b.mnt)? == expected,
                "B's tree changed after A's death"
            );
            anyhow::ensure!(
                tree(&c.mnt)? == expected,
                "C's tree differs from B's after A's death"
            );
            Ok(())
        },
    )?;
    for node in [&b, &c] {
        let held = node.control_status()?["held"].clone();
        anyhow::ensure!(
            held["transactions"].as_u64() == Some(0),
            "{} holds records after the takeover from A's tail: {held}",
            node.name
        );
    }
    b.unmount()?;
    c.unmount()?;
    Ok(())
}

/// A final flush that cannot finish must not wedge the daemon's exit.
///
/// Records held back behind a lost pending chunk (the same fault
/// `poison-record-isolation` injects) can never ship, so an unmount's
/// final flush fails. The daemon must still exit — promptly, non-zero,
/// saying why — and leave its journal and held rows on disk for the next
/// mount, where `repair drop-held` still recovers. With S3 unreachable at
/// unmount (the storm-hang evidence: the harness had already torn its
/// proxy down) and production-sized S3 retry budgets, the drain is
/// bounded by `CONSTELLATION_SHUTDOWN_STALL_S`, and what it could not
/// upload is still there after the remount.
pub(super) fn unmount_with_held_records(seed: u64) -> Result<()> {
    fn held_ino(c: &Client) -> Result<u64> {
        let held = c.control_status()?["held"].clone();
        let inodes = held["inodes"].as_array().cloned().unwrap_or_default();
        anyhow::ensure!(inodes.len() == 1, "no held inode yet: {held}");
        inodes[0]["ino"].as_u64().context("held inode has no ino")
    }
    let (env, root) = setup("unmount-with-held-records")?;
    let proxy = env.s3_proxy()?;
    let prefix = format!("unmount-held-{}", ts());
    let backend = format!("s3://{BUCKET}/{prefix}");
    let lost = super::pattern(seed, 64 * 1024);
    let lost_hex = blake3::hash(&lost).to_hex().to_string();
    let node = |stall_s: &str| -> Result<Client> {
        Ok(Client::new(root.path(), "held-a", &env.endpoint, &backend)?
            .with_own_node_key()
            .with_write_mode("back")
            .with_env("CONSTELLATION_P2P", "off")
            .with_env("CONSTELLATION_FAULT_LOSE_CHUNKS", &lost_hex)
            .with_env("CONSTELLATION_SHUTDOWN_STALL_S", stall_s))
    };
    let mut a = node("120")?;
    a.fs_create()?;
    a.mount()?;
    std::fs::write(a.mnt.join("broken"), &lost)?;
    std::fs::write(a.mnt.join("after"), b"written after the broken file")?;
    eventually("A reports the held set", Duration::from_secs(60), || {
        held_ino(&a).map(|_| ())
    })?;

    // 1. S3 up: the final flush fails on the held records; exit anyway,
    //    at once, non-zero, saying why.
    let started = std::time::Instant::now();
    let status = a.unmount_exit(Duration::from_secs(60))?;
    let log = a.log_text();
    anyhow::ensure!(
        !status.success(),
        "a daemon whose final flush failed must exit non-zero, got {status}"
    );
    anyhow::ensure!(
        log.contains("final flush failed") && log.contains("held back"),
        "the exit must say why (final flush failed, held records): {}",
        a.tail_log_n(20)
    );
    eprintln!(
        "    unmount-with-held-records: S3 up: exited {status} after {:?}: {}",
        started.elapsed(),
        log.lines()
            .find(|l| l.contains("final flush failed"))
            .unwrap_or("")
    );

    // 2. The journal and held rows survived: the next mount holds them
    //    again. Cut S3 with the production S3 retry budget (object_store's
    //    default ten retries within three minutes, instead of the
    //    harness's fail-fast two) and leave an upload behind: the drain
    //    stalls, and the stall bound ends it.
    let mut a = node("15")?
        .with_env("REPLICIX_S3_MAX_RETRIES", "10")
        .with_env("REPLICIX_S3_RETRY_TIMEOUT_MS", "180000");
    a.mount()?;
    eventually(
        "the remount holds the records again",
        Duration::from_secs(60),
        || held_ino(&a).map(|_| ()),
    )?;
    // The held set comes from the local disk. A node that loses S3 before it
    // has its lease back refuses writes (`EROFS`): its epoch carries none.
    eventually("the remount has its lease", Duration::from_secs(60), || {
        let lease = a.control_status()?["lease"].clone();
        anyhow::ensure!(lease["held"] == true, "no lease yet: {lease}");
        Ok(())
    })?;
    proxy.cut()?;
    let offline = super::pattern(seed + 1, 200 * 1024);
    std::fs::write(a.mnt.join("offline"), &offline)?;
    let started = std::time::Instant::now();
    let status = a.unmount_exit(Duration::from_secs(120));
    proxy.heal()?;
    let status = status?;
    let log = a.log_text();
    anyhow::ensure!(
        !status.success(),
        "a daemon whose drain stalled (S3 down) must exit non-zero, got {status}"
    );
    anyhow::ensure!(
        log.contains("final flush failed"),
        "the exit must say why: {}",
        a.tail_log_n(20)
    );
    eprintln!(
        "    unmount-with-held-records: S3 down: exited {status} after {:?}: {}",
        started.elapsed(),
        log.lines()
            .find(|l| l.contains("final flush failed"))
            .unwrap_or("")
    );

    // 3. Recovery still works: the offline write is still there, drop
    //    the held inode, drain, clean exit.
    let mut a = node("120")?;
    a.mount()?;
    let ino = {
        let mut found = 0;
        eventually(
            "the second remount holds the records again",
            Duration::from_secs(60),
            || {
                found = held_ino(&a)?;
                Ok(())
            },
        )?;
        found
    };
    anyhow::ensure!(
        std::fs::read(a.mnt.join("offline"))? == offline,
        "the write made while S3 was down survived the stalled unmount"
    );
    super::drop_held_as_shown(&a, &[ino], &[])?;
    eventually("A's journal drains", Duration::from_secs(60), || {
        journal_drained(&a)
    })?;
    anyhow::ensure!(
        std::fs::read(a.mnt.join("after"))? == b"written after the broken file",
        "the unrelated file survived"
    );
    let status = a.unmount_exit(Duration::from_secs(60))?;
    anyhow::ensure!(
        status.success(),
        "a clean unmount must exit 0, got {status}: {}",
        a.tail_log_n(20)
    );
    // A fresh node sees the offline write: it really reached S3.
    let mut d = Client::new(root.path(), "held-d", &env.endpoint, &backend)?
        .with_own_node_key()
        .with_env("CONSTELLATION_P2P", "off");
    d.mount()?;
    let seen = eventually(
        "a fresh node reads the offline write",
        Duration::from_secs(60),
        || {
            anyhow::ensure!(std::fs::read(d.mnt.join("offline"))? == offline);
            Ok(())
        },
    );
    d.unmount()?;
    seen
}
