//! What this node's changes that the log lacks leave behind.
//!
//! The changes are run by the file system's own rules on a copy of the store
//! as the log left it: an operation that a row holds as the writer of the log
//! runs it, a change held as records as every replica applies it. So repeated
//! names, exchanges, cuts and refusals mean here what they mean everywhere.
//!
//! The order of changes is known within one table only. A change by a file's
//! inode is after its creation; a change by name (unlink, rename) from another
//! table than the creation's may be of an older file of that name. Where the
//! order is not known and the states differ, every state is kept and none is
//! called the later one.

use super::*;

const UNTOLD: &str =
    "which is later can't be told: the order of the changes of this file is not kept";

/// What became of a row. Every row that was read gets one of these, once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fate {
    InLog,
    /// Run on the copy.
    Done,
    /// The same change as another table's, and judged there.
    HeldTwice,
    /// Refused, or what it needed did not come.
    NotApplied,
}

/// Why a row was not run.
struct NotDone {
    why: String,
    /// The changes of the row (counted as `users_change` picks them) that
    /// were not applied, where the others were. Empty: none was.
    only: BTreeSet<usize>,
}

pub(super) struct Rerun {
    /// By row, the changes that were not applied, where the others were.
    pub partly: BTreeMap<usize, BTreeSet<usize>>,
    /// By row; `None`: the row was lost on the way, which is a fault here.
    pub fates: Vec<Option<Fate>>,
    /// What was made here and then renamed or removed.
    pub chains: Vec<String>,
    /// Changes that the rules refused, and why.
    pub not_applied: Vec<String>,
}

/// A file, folder or link that a change made and neither the log nor this
/// node's view has.
struct Birth {
    parent: Ino,
    name: String,
    record: LogRecord,
    found: String,
    why: Option<String>,
}

type Group = (u8, String);

fn group(source: &Source) -> Group {
    let rank = match source {
        Source::KeptAside => 0,
        Source::SetAside | Source::ReplayQueue => 1,
        Source::Shadow => 2,
        Source::Streamed { .. } => 3,
        Source::Unshipped { .. } => 4,
        Source::RootTail { .. } => 5,
        Source::MemberCopy { .. } => 6,
        Source::DelegateBackup { .. } => 7,
        Source::DroppedAlong => 8,
    };
    (rank, source.to_string())
}

/// The name that `record` gives a file.
fn names(record: &LogRecord) -> Option<(Ino, &str)> {
    use LogRecord as R;
    match record {
        R::Link { parent, name, .. } => Some((*parent, name)),
        R::Rename {
            new_parent,
            new_name,
            ..
        } => Some((*new_parent, new_name)),
        _ => born(record).map(|(_, parent, name)| (parent, name)),
    }
}

fn born(record: &LogRecord) -> Option<(Ino, Ino, &str)> {
    use LogRecord as R;
    match record {
        R::Mkdir {
            ino, parent, name, ..
        }
        | R::Create {
            ino, parent, name, ..
        }
        | R::Symlink {
            ino, parent, name, ..
        }
        | R::Mknod {
            ino, parent, name, ..
        } => Some((*ino, *parent, name)),
        _ => None,
    }
}

/// The files that `records` change otherwise than by making them; `true`:
/// found by a name.
fn changed(scratch: &Meta, records: &[LogRecord]) -> Result<Vec<(Ino, bool)>, MetaError> {
    use LogRecord as R;
    let at = |parent: Ino, name: &str| -> Result<Option<Ino>, MetaError> {
        Ok(scratch.lookup(parent, name)?.map(|attr| attr.ino))
    };
    let mut inos = Vec::new();
    for record in records {
        match record {
            R::Link { ino, .. }
            | R::Setattr { ino, .. }
            | R::SetXattr { ino, .. }
            | R::RemoveXattr { ino, .. } => inos.push((*ino, false)),
            R::Unlink { parent, name, .. } | R::Rmdir { parent, name, .. } => {
                inos.extend(at(*parent, name)?.map(|ino| (ino, true)));
            }
            R::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            }
            | R::Exchange {
                parent,
                name,
                new_parent,
                new_name,
                ..
            } => {
                inos.extend(at(*parent, name)?.map(|ino| (ino, true)));
                inos.extend(at(*new_parent, new_name)?.map(|ino| (ino, true)));
            }
            _ => inos.extend(record.manifests().map(|named| (named.ino, false))),
        }
    }
    Ok(inos)
}

/// One row's changes. `Err`: why they could not all be applied; `whole`: then
/// none of them is, so that the row can be tried again.
fn apply(scratch: &Meta, row: &KeptRow, whole: bool) -> Result<(), NotDone> {
    let all = |why: String| NotDone {
        why,
        only: BTreeSet::new(),
    };
    let records = match &row.op {
        // (Records are not one operation: they are applied as records.)
        Some(MutateOp::Records { records }) => records,
        Some(op) => {
            return constellation_meta::mutate::execute(scratch, op, None)
                .map(drop)
                .map_err(|e| all(e.to_string()))
        }
        None => &row.records,
    };
    let records: Vec<LogRecord> = records
        .iter()
        .filter(|r| users_change(r))
        .cloned()
        .collect();
    match scratch.rerun_records(&records, whole) {
        Ok(skipped) if skipped.is_empty() => Ok(()),
        Ok(skipped) => {
            let why: Vec<&str> = skipped.iter().map(|(_, why)| *why).collect();
            let mut why = why.join(", ");
            // (Only of a row that is given up is a part applied.)
            let mut only = BTreeSet::new();
            if !whole && skipped.len() < records.len() {
                why += " (the rest of this row was applied)";
                only = skipped.iter().map(|(at, _)| *at).collect();
            }
            Err(NotDone { why, only })
        }
        Err(e) => Err(all(e.to_string())),
    }
}

pub(super) fn path_of(scratch: &Meta, parent: Ino, name: &str) -> Result<String, MetaError> {
    let folder = folder_path(scratch, parent)?.unwrap_or_else(|| format!("(inode {parent})"));
    Ok(format!("{folder}/{name}"))
}

/// The version that only the record that made it describes.
fn as_made(scratch: &Meta, ino: Ino, birth: &Birth) -> Result<Version, MetaError> {
    use LogRecord as R;
    let (kind, mode, uid, gid, target) = match &birth.record {
        R::Mkdir { mode, uid, gid, .. } => ("folder", *mode, *uid, *gid, None),
        R::Create { mode, uid, gid, .. } => ("file", *mode, *uid, *gid, None),
        R::Mknod { mode, uid, gid, .. } => ("special", *mode, *uid, *gid, None),
        R::Symlink {
            uid, gid, target, ..
        } => ("symlink", 0o777, *uid, *gid, Some(target.clone())),
        _ => ("file", 0, 0, 0, None),
    };
    Ok(Version {
        inode: ino,
        paths: [path_of(scratch, birth.parent, &birth.name)?].into(),
        kind: kind.into(),
        mode: Some(mode & 0o7777),
        uid: Some(uid),
        gid: Some(gid),
        link_target: target,
        found_in: BTreeSet::from([birth.found.clone()]),
        attributes_from: "this node's rows".into(),
        ..Version::default()
    })
}

/// Whether the rows of this table are ordered by their requests alone.
fn by_request(source: &Source) -> bool {
    matches!(source, Source::KeptAside | Source::DroppedAlong)
}

/// The rows among which `row` (the `at`th) has a known place: its table's, but
/// for the kept-aside table. That one is in no order of time (journal numbers
/// of several epochs, and a hash where they are equal), and the table of the
/// copies that a drop left is in the order of the requests: there it is the
/// rows of one node's requests, the daemon's own and replayed ones apart, and a row
/// that names no request alone.
fn ordered(row: &KeptRow, at: usize) -> Group {
    let (rank, table) = group(&row.source);
    if !by_request(&row.source) {
        return (rank, table);
    }
    let of = match requests_of(row).first() {
        Some(rid) => format!(
            "{table}, node {} {}",
            rid.node,
            rid.incarnation - rid.mount()
        ),
        None => format!("{table}, row {at:012}"),
    };
    (rank, of)
}

/// Runs the rows that the log lacks on `scratch`, the store as the log left
/// it, and adds to `versions` what they made.
pub(super) fn rerun(
    node: &Meta,
    scratch: &Meta,
    rows: &[KeptRow],
    lines: &[Line],
    versions: &mut Versions,
    notes: &mut BTreeSet<String>,
) -> Result<Rerun, Error> {
    let mut chains = Vec::new();
    let mut not_applied = Vec::new();
    let mut fates = vec![None; rows.len()];
    let mut births: BTreeMap<Ino, Birth> = BTreeMap::new();
    let mut groups: BTreeMap<Group, Vec<usize>> = BTreeMap::new();
    // One change can be held in more than one table.
    let mut requests = HashSet::new();
    let mut copies: HashMap<Vec<u8>, Group> = HashMap::new();
    for (at, (row, line)) in rows.iter().zip(lines).enumerate() {
        if line.elsewhere.starts_with("in the log") {
            fates[at] = Some(Fate::InLog);
            continue;
        }
        let of = group(&row.source);
        for record in &row.records {
            let Some((ino, parent, name)) = born(record) else {
                continue;
            };
            let what = format!("inode {ino}");
            let known = readable_of(scratch.getattr(ino), what.clone(), notes)?.flatten();
            let seen = readable_of(node.getattr(ino), what, notes)?.flatten();
            if known.is_none() && seen.is_none() {
                births.entry(ino).or_insert_with(|| Birth {
                    parent,
                    name: name.to_string(),
                    record: record.clone(),
                    found: line.found.clone(),
                    why: row.refusal.clone(),
                });
            }
        }
        let refused = row.refusal.is_some()
            || row.source == Source::SetAside
            || line.elsewhere.starts_with("refused");
        if refused {
            fates[at] = Some(Fate::NotApplied);
            continue;
        }
        let of_requests = requests_of(row);
        if !of_requests.is_empty() {
            // (All of them: a row with one new request has a new change.)
            let mut new = false;
            for rid in of_requests {
                new |= requests.insert(rid);
            }
            if !new {
                fates[at] = Some(Fate::HeldTwice);
                continue;
            }
        } else {
            let bytes = postcard::to_allocvec(&row.records).map_err(anyhow::Error::from)?;
            if *copies.entry(bytes).or_insert_with(|| of.clone()) != of {
                fates[at] = Some(Fate::HeldTwice);
                continue;
            }
        }
        groups.entry(ordered(row, at)).or_default().push(at);
    }

    // Of one run of a node the request numbers give the order (two requests in
    // flight at once may have run the other way round: their program had no
    // promise there either).
    for at in groups.values_mut() {
        if at.iter().all(|&at| by_request(&rows[at].source)) {
            at.sort_by_key(|&at| {
                let request = requests_of(&rows[at]).first().copied();
                request.map(|rid| (rid.mount(), rid.seq))
            });
        }
    }

    // The table that made each file, those that changed it (`true`: by a
    // name), and its state after each.
    let mut makers: BTreeMap<Ino, Group> = BTreeMap::new();
    let mut changers: BTreeMap<Ino, BTreeSet<(Group, bool)>> = BTreeMap::new();
    let mut states: BTreeMap<Ino, Vec<Option<Version>>> = BTreeMap::new();
    // What the log has at its end under the names that these changes speak
    // of, read before they change the copy.
    for name in groups.values().flatten().flat_map(|at| &rows[*at].records) {
        if let Some((parent, name)) = names(name) {
            let what = "a name of the log";
            let found = readable_of(scratch.lookup(parent, name), what, notes)?.flatten();
            if let Some(attr) = found {
                if let Some(version) = version_in(scratch, attr.ino, "the log at its end", notes)? {
                    versions.add(version);
                }
            }
        }
    }

    // Each table goes through its rows in its own order: at a row that does
    // not work it waits for what the other tables bring. When none can go on,
    // one row is given up, and its table goes on. As long as what is given up
    // changes nothing on the copy, the rows that wait still cannot run, and
    // the next is given up without trying all the others anew.
    let mut waiting: BTreeMap<Group, VecDeque<usize>> = groups
        .into_iter()
        .map(|(of, rows)| (of, rows.into()))
        .collect();
    let mut given_up: Vec<(usize, NotDone)> = Vec::new();
    let mut partly = BTreeMap::new();
    let mut stuck = false;
    while waiting.values().any(|queue| !queue.is_empty()) {
        let mut moved = false;
        for (of, queue) in &mut waiting {
            let mut touched = BTreeSet::new();
            while let Some(&at) = queue.front() {
                let row = &rows[at];
                let what = "a file that a row changes";
                let others = readable_of(changed(scratch, &row.records), what, notes)?;
                let ran = apply(scratch, row, !stuck);
                let done = ran.is_ok() || stuck;
                if done {
                    for (ino, by_name) in others.into_iter().flatten() {
                        changers
                            .entry(ino)
                            .or_default()
                            .insert((of.clone(), by_name));
                        touched.insert(ino);
                    }
                    for (ino, ..) in row.records.iter().filter_map(born) {
                        if !matches!(scratch.getattr(ino), Ok(None)) || ran.is_ok() {
                            makers.entry(ino).or_insert_with(|| of.clone());
                            touched.insert(ino);
                        }
                    }
                    // (Something of it was applied.)
                    stuck &= ran.as_ref().is_err_and(|not| not.only.is_empty());
                    fates[at] = Some(Fate::Done);
                    if let Err(not_done) = ran {
                        fates[at] = Some(Fate::NotApplied);
                        given_up.push((at, not_done));
                    }
                    queue.pop_front();
                    moved = true;
                } else {
                    break;
                }
            }
            for ino in touched {
                if let Some(birth) = births.get(&ino) {
                    // (A removed file can stay on the copy, without a name.)
                    let mut state = version_in(scratch, ino, &birth.found, notes)?
                        .filter(|state| !state.paths.is_empty());
                    // (The copy's times are those of this run.)
                    if let Some(state) = &mut state {
                        (state.mtime_ns, state.ctime_ns) = (None, None);
                        state.attributes_from = "this node's rows".into();
                    }
                    let of_file = states.entry(ino).or_default();
                    if state.is_some() || !of_file.is_empty() {
                        of_file.push(state);
                    }
                }
            }
        }
        stuck = !moved;
    }
    for (at, NotDone { why, only }) in given_up {
        for record in &rows[at].records {
            if let Some(birth) = born(record).and_then(|b| births.get_mut(&b.0)) {
                birth.why.get_or_insert_with(|| why.clone());
            }
        }
        for (nth, change) in lines[at].changes.iter().enumerate() {
            if !only.is_empty() && !only.contains(&nth) {
                continue;
            }
            not_applied.push(format!(
                "{} [{}]: {}",
                readable(change.as_bytes()),
                lines[at].found,
                readable(why.as_bytes())
            ));
        }
        if !only.is_empty() {
            partly.insert(at, only);
        }
    }

    for (ino, birth) in &births {
        let what = format!("a name of inode {ino}");
        let first = path_of(scratch, birth.parent, &birth.name);
        let Some(first) = readable_of(first, what.clone(), notes)? else {
            continue;
        };
        let mut states = states.remove(ino).unwrap_or_default();
        // (Made and gone again before its state was looked at.)
        if states.is_empty() && makers.contains_key(ino) {
            states.push(None);
        }
        if states.is_empty() {
            let why = birth.why.as_deref().unwrap_or("it was refused");
            let age = format!("not applied: {}", readable(why.as_bytes()));
            // (Its contents may be listed already: an empty one beside them
            // would mislead.)
            if versions.1.contains_key(ino) {
                versions.mark(*ino, &age);
            } else if let Some(version) = readable_of(as_made(scratch, *ino, birth), what, notes)? {
                versions.add(Version {
                    age: Some(age),
                    ..version
                });
            }
            continue;
        }
        let several = changers.get(ino).is_some_and(|changed| {
            let maker = makers.get(ino);
            // (Only the creation is certainly first: what the maker's table
            // changed besides counts as any other table's.)
            let mut tables: BTreeSet<&Group> = changed.iter().map(|(of, _)| of).collect();
            if changed
                .iter()
                .any(|(of, by_name)| *by_name && Some(of) != maker)
            {
                tables.extend(maker);
            }
            tables.len() > 1
        });
        let last = states.last().cloned().flatten();
        let agree = states.iter().all(|state| match (state, &last) {
            (Some(a), Some(b)) => a.same_as(b) && a.paths == b.paths,
            (a, b) => a.is_none() && b.is_none(),
        });
        if several && !agree {
            versions.mark(*ino, UNTOLD);
            let mut kept: Vec<Version> = Vec::new();
            for state in states.drain(..).flatten() {
                if !kept
                    .iter()
                    .any(|k| k.same_as(&state) && k.paths == state.paths)
                {
                    kept.push(state);
                }
            }
            let mut taken = BTreeSet::new();
            for state in kept {
                if state.paths.iter().ne([&first]) {
                    chains.push(chain(&first, &state.paths));
                }
                versions.put_state(
                    Version {
                        age: Some(UNTOLD.into()),
                        ..state
                    },
                    &mut taken,
                );
            }
            continue;
        }
        // (A folder above may have been renamed by a later table.)
        let now = readable_of(paths_in(scratch, *ino), "a name of the copy", notes)?;
        let last = last.map(|mut state| {
            if let Some(now) = now.filter(|now| !now.is_empty()) {
                state.paths = now;
            }
            state
        });
        match last {
            None => {
                versions.mark(*ino, "removed again by this node");
                chains.push(format!(
                    "{}: created, and removed again by this node",
                    readable(first.as_bytes())
                ));
            }
            Some(state) => {
                if state.paths.iter().ne([&first]) {
                    chains.push(chain(&first, &state.paths));
                }
                versions.put_last(state);
            }
        }
    }
    Ok(Rerun {
        partly,
        fates,
        chains,
        not_applied,
    })
}

fn chain(first: &str, now: &BTreeSet<String>) -> String {
    let now: Vec<String> = now.iter().map(|n| readable(n.as_bytes())).collect();
    format!(
        "created as {}, now {}",
        readable(first.as_bytes()),
        now.join(" and ")
    )
}

impl Versions {
    /// Marks the versions of `ino` that rows alone have.
    fn mark(&mut self, ino: Ino, age: &str) {
        for at in self.1.get(&ino).cloned().unwrap_or_default() {
            self.0[at].age = Some(age.into());
        }
    }

    /// One of several states of a file. It takes the place of the version with
    /// the same contents that no other state has taken, and is never merged
    /// with another state.
    fn put_state(&mut self, state: Version, taken: &mut BTreeSet<usize>) {
        let of_file = self.1.entry(state.inode).or_default();
        let same = of_file.iter().copied().find(|at| {
            let old = &self.0[*at];
            !taken.contains(at) && old.manifest == state.manifest && old.size == state.size
        });
        let at = match same {
            Some(at) => {
                let mut found_in = std::mem::take(&mut self.0[at].found_in);
                found_in.extend(state.found_in.clone());
                self.0[at] = Version {
                    number: self.0[at].number,
                    found_in,
                    ..state
                };
                at
            }
            None => {
                let at = self.0.len();
                of_file.push(at);
                let number = at as u64 + 1;
                self.0.push(Version { number, ..state });
                at
            }
        };
        taken.insert(at);
    }

    /// The state that the rows leave a file in. It takes the place of the
    /// version with the same contents, and the others are earlier ones.
    fn put_last(&mut self, last: Version) {
        let mut taken = false;
        for at in self.1.get(&last.inode).cloned().unwrap_or_default() {
            let old = &mut self.0[at];
            if !taken && old.manifest == last.manifest && old.size == last.size {
                let mut found_in = std::mem::take(&mut old.found_in);
                found_in.extend(last.found_in.clone());
                *old = Version {
                    number: old.number,
                    found_in,
                    ..last.clone()
                };
                taken = true;
            } else {
                old.age = Some("an earlier state on this node: a later one is listed".into());
            }
        }
        if !taken {
            self.add(last);
        }
    }
}
