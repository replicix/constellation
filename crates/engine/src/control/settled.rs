//! `kept-aside --settled`: a kept change goes from this node once it is in a
//! file away from constellation.
//!
//! The daemon sends what the file is to hold, a tar archive with each change in
//! full and every content it wrote (`node.kept_aside_save`), with its length and
//! checksum at the end. The command writes it ([`crate::savefile`]) and only then
//! asks for the removal (`node.kept_aside_settle`), which compares each change with
//! the one that was saved.
//!
//! In a pod no file lasts. There it takes two calls: [`send`] writes the archive
//! out, and [`settle_saved`] removes the changes for the checksum of what arrived.

use super::EngineControl;
use crate::savefile::NewFile;
use bytes::Bytes;
use constellation_control::methods::{NodeKeptAside, NodeKeptAsideSave, NodeKeptAsideSettle};
use constellation_control::proto::types::{
    Ack, KeptAsideEntry, KeptAsideSaved, KeptAsideSettleParams,
};
use constellation_control::proto::{ControlError, Empty};
use constellation_control::Client;
use constellation_fs_core::manifest::Manifest;
use constellation_meta::{NotSettled, StoredChange};
use futures::StreamExt;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::PathBuf;

const BLOCK: u64 = 512;

/// The header of a file in a tar archive (`ustar`), in the folder `folder`.
pub(super) fn header(folder: &str, name: &str, size: u64) -> [u8; BLOCK as usize] {
    let mut h = [0u8; BLOCK as usize];
    let mut put = |at: usize, text: &[u8]| h[at..at + text.len()].copy_from_slice(text);
    put(0, name.as_bytes());
    put(100, b"0000600\0");
    put(108, b"0000000\0");
    put(116, b"0000000\0");
    if size < 1 << 33 {
        put(124, format!("{size:011o}\0").as_bytes());
    } else {
        // (What GNU and BSD tar do for more than 11 octal digits.)
        put(124, &[0x80, 0, 0, 0]);
        put(128, &size.to_be_bytes());
    }
    put(136, b"00000000000\0");
    put(148, b"        ");
    put(156, b"0");
    put(257, b"ustar\x0000");
    put(345, folder.as_bytes());
    let sum: u32 = h.iter().map(|b| u32::from(*b)).sum();
    h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    h
}

const TRAILER: usize = 40;

/// What follows the archive: its length and its checksum. Without it the archive
/// was cut off, whatever ended it.
fn trailer(length: u64, hash: &blake3::Hasher) -> [u8; TRAILER] {
    let mut out = [0; TRAILER];
    out[..8].copy_from_slice(&length.to_be_bytes());
    out[8..].copy_from_slice(hash.finalize().as_bytes());
    out
}

/// The zeros that fill the last block of a file of `size` bytes.
fn padding(size: u64) -> Bytes {
    let over = (BLOCK - size % BLOCK) % BLOCK;
    Bytes::from(vec![0; usize::try_from(over).unwrap_or(0)])
}

fn unreadable(e: impl std::fmt::Display) -> ControlError {
    ControlError::failed(format!("reading the kept changes: {e}"))
}

fn not_settled(e: NotSettled) -> ControlError {
    match e {
        NotSettled::NoSuch(_) => ControlError::not_found(format!("{e}; nothing is removed")),
        NotSettled::Changed(_) => ControlError::unavailable(format!(
            "{e}; nothing is removed: list the kept changes again"
        )),
        NotSettled::Needed { .. } => ControlError::unavailable(format!(
            "{e}; nothing is removed: try again when `constellation status` shows no more \
             operations to run again"
        )),
        NotSettled::Unreadable(_) => ControlError::failed(format!("{e}; nothing is removed")),
        NotSettled::Together { .. } => ControlError::invalid(format!("{e}; nothing is removed")),
        NotSettled::Store(e) => unreadable(e),
    }
}

impl EngineControl {
    /// The changes that `p` names, as they are now. Refused if one is not what
    /// the caller saw, or has content that no file of the file system has and the
    /// caller has not said that it knows.
    pub(super) fn to_settle(
        &self,
        p: &KeptAsideSettleParams,
    ) -> Result<Vec<StoredChange>, ControlError> {
        if p.changes.is_empty() {
            return Err(ControlError::invalid("name the kept changes by their ids"));
        }
        let named = (p.changes.iter()).map(|c| (c.id.clone(), c.fingerprint.clone()));
        let changes = (self.meta)
            .to_settle(&named.collect::<Vec<_>>())
            .map_err(not_settled)?;
        let mut only_here = Vec::new();
        for change in &changes {
            for content in change.manifests() {
                if !self.is_in_a_file(content.ino, content.manifest)? {
                    only_here.push(format!(
                        "  {}: {} bytes written to inode {}",
                        change.id, content.size, content.ino
                    ));
                }
            }
        }
        if !only_here.is_empty() && !p.only_copy {
            return Err(ControlError::invalid(format!(
                "no file has this content now (a snapshot may):\n{}\nAfter the removal the file to \
                 write can be the only copy. Nothing is removed. If that is what you want, repeat \
                 the command with --only-copy",
                only_here.join("\n")
            )));
        }
        Ok(changes)
    }

    fn is_in_a_file(&self, ino: u64, manifest: &[u8]) -> Result<bool, ControlError> {
        let there = self.meta.attr_and_manifest(ino).map_err(unreadable)?;
        // (A deleted file can be there still, for as long as something holds it.)
        Ok(there.is_some_and(|(attr, there)| attr.nlink > 0 && there.as_deref() == Some(manifest)))
    }

    /// `node.kept_aside_save`: the archive and its [`trailer`], in pieces for
    /// `sink`, which says whether it takes more. The same changes give the same
    /// bytes.
    pub(super) fn save_kept_aside(
        &self,
        p: &KeptAsideSettleParams,
        export: impl Fn(&[u8], &mut dyn FnMut(Bytes) -> bool) -> Result<(), ControlError>,
        mut sink: impl FnMut(Bytes) -> bool,
    ) -> Result<(), ControlError> {
        let gone = || ControlError::cancelled();
        let (mut length, mut hash) = (0u64, blake3::Hasher::new());
        let mut take = |bytes: Bytes| {
            length += bytes.len() as u64;
            hash.update(&bytes);
            sink(bytes)
        };
        let changes = self.to_settle(p)?;
        let listed = self.kept_aside()?;
        for change in &changes {
            let contents = change.manifests();
            let name = |at: usize, ino: u64| format!("{}-inode-{ino}.content", at + 1);
            // (Where its content is can be another answer the next time.)
            let listed = listed.entries.iter().find(|e| e.id == change.id);
            let listed = listed.cloned().map(|e| KeptAsideEntry {
                contents: String::new(),
                ..e
            });
            let about = json!({
                "id": change.id,
                "kept_on": self.node_id,
                "listed": listed,
                "stored": change.in_full().map_err(unreadable)?,
                "contents": contents.iter().enumerate().map(|(at, c)| json!({
                    "file": name(at, c.ino), "inode": c.ino, "size": c.size,
                })).collect::<Vec<_>>(),
            });
            let about = serde_json::to_vec_pretty(&about).map_err(unreadable)?;
            let size = about.len() as u64;
            let head = header(&change.id, "change.json", size);
            for bytes in [Bytes::copy_from_slice(&head), about.into(), padding(size)] {
                if !take(bytes) {
                    return Err(gone());
                }
            }
            for (at, content) in contents.iter().enumerate() {
                let size = Manifest::decode(content.manifest)
                    .map_err(unreadable)?
                    .file_len;
                let head = header(&change.id, &name(at, content.ino), size);
                if !take(Bytes::copy_from_slice(&head)) {
                    return Err(gone());
                }
                let (mut sent, mut more) = (0u64, true);
                export(content.manifest, &mut |bytes| {
                    sent += bytes.len() as u64;
                    more = take(bytes);
                    more
                })
                .map_err(|e| {
                    ControlError::failed(format!(
                        "the content that change {} wrote to inode {} can't be saved, and nothing \
                         is removed: {}",
                        change.id, content.ino, e.message
                    ))
                })?;
                if !more {
                    return Err(gone());
                }
                if sent != size {
                    return Err(ControlError::failed(format!(
                        "the content that change {} wrote to inode {} has {sent} bytes, and {size} \
                         by its manifest; nothing is removed",
                        change.id, content.ino
                    )));
                }
                if !take(padding(size)) {
                    return Err(gone());
                }
            }
        }
        // (The end of an archive.)
        let end = take(Bytes::from(vec![0; 2 * BLOCK as usize]));
        if !end || !sink(Bytes::copy_from_slice(&trailer(length, &hash))) {
            return Err(gone());
        }
        Ok(())
    }

    /// `node.kept_aside_settle`.
    pub(super) fn settle_kept_aside(&self, p: &KeptAsideSettleParams) -> Result<Ack, ControlError> {
        self.to_settle(p)?;
        let saved: Vec<_> = (p.changes.iter())
            .map(|named| (named.id.clone(), named.fingerprint.clone()))
            .collect();
        let removed = self.meta.settle(&saved).map_err(not_settled)?;
        Ok(Ack::new(format!("removed:\n  {}", removed.join("\n  "))))
    }
}

fn said(e: ControlError) -> anyhow::Error {
    anyhow::anyhow!("{}", e.message)
}

/// The kept changes `ids` as they are now, in the order of their ids: the archive and
/// its checksum are the same however they are given.
async fn named(
    client: &Client,
    ids: &[String],
    only_copy: bool,
) -> anyhow::Result<KeptAsideSettleParams> {
    let listed = client.call::<NodeKeptAside>(Empty {}).await.map_err(said)?;
    let mut params = KeptAsideSettleParams {
        only_copy,
        ..Default::default()
    };
    for id in ids.iter().collect::<BTreeSet<_>>() {
        let Some(entry) = listed.entries.iter().find(|entry| entry.id == *id) else {
            anyhow::bail!("there is no kept change {id}; nothing is removed");
        };
        params.changes.push(KeptAsideSaved {
            id: entry.id.clone(),
            fingerprint: entry.fingerprint.clone(),
        });
    }
    Ok(params)
}

/// The archive, in pieces for `write`. An error if it did not arrive whole.
async fn fetch(
    client: &Client,
    params: &KeptAsideSettleParams,
    mut write: impl FnMut(&[u8]) -> std::io::Result<()>,
) -> anyhow::Result<()> {
    let mut pieces = client
        .call_chunks::<NodeKeptAsideSave>(params.clone())
        .await
        .map_err(said)?;
    let (mut length, mut hash) = (0u64, blake3::Hasher::new());
    // (The last bytes so far can be the trailer.)
    let mut held: Vec<u8> = Vec::new();
    while let Some(piece) = pieces.next().await {
        held.extend_from_slice(&piece.map_err(said)?);
        let ready = held.len().saturating_sub(TRAILER);
        write(&held[..ready])?;
        hash.update(&held[..ready]);
        length += ready as u64;
        held.drain(..ready);
    }
    if held != trailer(length, &hash) {
        anyhow::bail!("the archive ended early; nothing is removed");
    }
    Ok(())
}

/// Write the kept changes `ids` to `out`, as an archive. Nothing is removed.
pub async fn send(
    client: &Client,
    ids: &[String],
    only_copy: bool,
    out: &mut dyn std::io::Write,
) -> anyhow::Result<()> {
    let params = named(client, ids, only_copy).await?;
    fetch(client, &params, |bytes| out.write_all(bytes)).await?;
    Ok(out.flush()?)
}

/// Remove the kept changes `ids` if `sha256` is the checksum of their archive:
/// the caller has it from the file that [`send`]'s output went to. Returns what was
/// removed.
pub async fn settle_saved(
    client: &Client,
    ids: &[String],
    only_copy: bool,
    sha256: &str,
) -> anyhow::Result<String> {
    let params = named(client, ids, only_copy).await?;
    let mut hash = Sha256::new();
    fetch(client, &params, |bytes| {
        hash.update(bytes);
        Ok(())
    })
    .await?;
    let now: String = hash.finalize().iter().map(|b| format!("{b:02x}")).collect();
    if !now.eq_ignore_ascii_case(sha256) {
        anyhow::bail!(
            "that is not the checksum of the archive that these kept changes give now: the file is \
             not whole, or something changed since. Nothing is removed: write the archive again"
        );
    }
    let removed = client.call::<NodeKeptAsideSettle>(params).await;
    Ok(removed.map_err(said)?.detail)
}

/// Write the kept changes `ids` to `file` and remove them from the node that
/// `client` talks to. `before_removal` is told when the file has its name.
/// Returns the file and what was removed.
pub async fn settle(
    client: &Client,
    ids: &[String],
    only_copy: bool,
    mut file: NewFile,
    before_removal: impl FnOnce(&std::path::Path) -> anyhow::Result<()>,
) -> anyhow::Result<(PathBuf, String)> {
    let params = named(client, ids, only_copy).await?;
    fetch(client, &params, |bytes| file.write(bytes)).await?;
    let file = file.finish()?;
    before_removal(&file)?;
    let removed = client.call::<NodeKeptAsideSettle>(params).await;
    let removed = removed.map_err(|e| {
        anyhow::anyhow!(
            "{}\n{} is complete; list the kept changes to see which are still there",
            e.message,
            file.display()
        )
    })?;
    Ok((file, removed.detail))
}
