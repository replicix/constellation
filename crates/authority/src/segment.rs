//! The S3 log segment envelope, byte-identical to `cli::shipper`'s
//! private `SegmentEnvelope` (postcard, version 2). Phase 2 of plan 30 M5
//! makes the shipper use this module instead of its own copy; until then
//! the two must stay in step, which `tests` in this module pins with a
//! fixed encoding.

use constellation_meta::LogRecord;
use serde::{Deserialize, Serialize};

const SEGMENT_VERSION: u32 = 3;

#[derive(Serialize, Deserialize)]
struct SegmentEnvelope {
    v: u32,
    node: u64,
    epoch: u64,
    records: Vec<LogRecord>,
    /// Plan 30 §M6: the shipping holder's journal seq every row at or
    /// below which has now shipped (0: none). Appended last, so a reader
    /// that decodes only the first four fields (the harness's log
    /// checks) still reads the envelope.
    through: u64,
    /// Plan 30 §M9: the shipping holder's journal seq of every journal
    /// row in `records` (atime ride-along rows have none), in record
    /// order. A backup trims its `backup_tail` by them, and a subscriber
    /// retires the pre-S3 streamed speculation they confirm — exactly,
    /// even when M4/M7 ship transactions out of journal order.
    rows: Vec<u64>,
    /// Plan 30 §M11: the delegation origin `(gen, idx)` of each row in
    /// `rows` (`(0, 0)`: the shipper's own). A delegate retires its own
    /// transactions by it; every replica keeps its per-generation applied
    /// index from it.
    origins: Vec<(u64, u64)>,
}

/// A decoded segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub node: u64,
    pub epoch: u64,
    pub records: Vec<LogRecord>,
    /// Plan 30 §M6: see `SegmentEnvelope::through`. A replica that applied
    /// this segment has the shipping tenure's journal through
    /// `(epoch, through)`.
    pub through: u64,
    /// Plan 30 §M9: see `SegmentEnvelope::rows`.
    pub rows: Vec<u64>,
    /// Plan 30 §M11: see `SegmentEnvelope::origins`.
    pub origins: Vec<(u64, u64)>,
}

impl Segment {
    /// The journal position applying this segment reaches.
    pub fn journal_pos(&self) -> constellation_meta::JournalPos {
        constellation_meta::JournalPos {
            epoch: self.epoch,
            jseq: self.through,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SegmentError {
    #[error("log segment postcard: {0}")]
    Postcard(#[from] postcard::Error),
    #[error("log segment version {0}, this program reads version {SEGMENT_VERSION}")]
    Version(u32),
}

/// What the log and `status` say of segment `seq` of the log, which does not decode. A
/// kind of record that this program does not know looks the same as damage.
pub(crate) fn unreadable(seq: crate::ids::Seq, why: &SegmentError) -> String {
    format!(
        "log segment {seq} can't be read, so this node stops before it: nothing of it and nothing \
         after it is applied. This program can't tell which of two causes it is. If a node runs or \
         ran a newer version of this program, that version may have written it: update all nodes to \
         the newer version; going back to the older one doesn't help. If not, it is damaged: change \
         nothing, delete nothing, and report it ({why})"
    )
}

pub fn encode(
    node: u64,
    epoch: u64,
    through: u64,
    rows: &[u64],
    origins: &[(u64, u64)],
    records: &[LogRecord],
) -> Result<Vec<u8>, SegmentError> {
    Ok(postcard::to_allocvec(&SegmentEnvelope {
        v: SEGMENT_VERSION,
        node,
        epoch,
        records: records.to_vec(),
        through,
        rows: rows.to_vec(),
        origins: origins.to_vec(),
    })?)
}

pub fn decode(payload: &[u8]) -> Result<Segment, SegmentError> {
    let env: SegmentEnvelope = constellation_meta::from_bytes_exact(payload)?;
    if env.v != SEGMENT_VERSION {
        return Err(SegmentError::Version(env.v));
    }
    Ok(Segment {
        node: env.node,
        epoch: env.epoch,
        records: env.records,
        through: env.through,
        rows: env.rows,
        origins: env.origins,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_meta::Rid;

    /// M1.2 step 1: a segment carrying a `DelegateNode` record of the old shape
    /// (two trailing range bytes) is refused, as is one with trailing bytes.
    #[test]
    fn old_shape_delegate_in_a_segment_is_refused() {
        let rec = LogRecord::delegate_one(2, 5, 7, constellation_meta::SubtreeKind::Placed);
        let bytes = encode(5, 3, 17, &[16], &[(0, 0)], std::slice::from_ref(&rec)).unwrap();
        assert!(decode(&bytes).is_ok());
        let rb = rec.to_postcard().unwrap();
        let at = bytes.windows(rb.len()).position(|w| w == rb).unwrap() + rb.len();
        let mut old = bytes.clone();
        old.splice(at..at, [0, 0]);
        assert!(decode(&old).is_err());
        let mut trailing = bytes;
        trailing.push(0);
        assert!(decode(&trailing).is_err());
    }

    #[test]
    fn round_trips_and_matches_the_shipper_encoding() {
        let records = vec![
            LogRecord::Unlink {
                parent: 1,
                name: "x".into(),
                time_ns: 3,
            },
            LogRecord::Completed {
                rid: Rid {
                    node: 2,
                    incarnation: 1,
                    seq: 9,
                },
            },
        ];
        let bytes = encode(5, 3, 17, &[16, 17], &[(0, 0), (2, 5)], &records).unwrap();
        // `v=3, node=5, epoch=3` then the record vector, all postcard
        // varints: the prefix the shipper writes for the same envelope.
        assert_eq!(&bytes[..3], &[3, 5, 3]);
        let seg = decode(&bytes).unwrap();
        assert_eq!(seg.node, 5);
        assert_eq!(seg.epoch, 3);
        assert_eq!(seg.records, records);
        assert_eq!(seg.through, 17);
        assert_eq!(seg.rows, vec![16, 17]);
        assert_eq!(seg.origins, vec![(0, 0), (2, 5)]);
        assert!(matches!(
            decode(&[1, 0, 0, 0, 0, 0, 0]),
            Err(SegmentError::Version(1))
        ));
    }
}
