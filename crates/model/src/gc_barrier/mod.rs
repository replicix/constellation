//! Deletes that cannot lose data: tombstones by conditional PUT, and a log
//! barrier per garbage collection round (plan 46).
//!
//! One model per rule set, each small enough to be searched to the end:
//!
//! - [`chunks`]: tombstones, the condemned list, the log barrier. The commits'
//!   `gc_round` is the same rule over another chain, and a parameter there.
//! - [`rows`]: what is not in the log yet: markers, mounts, a takeover.
//! - [`inbox`]: batches, rids, and a holder that starts from a commit.

pub mod chunks;
pub mod inbox;
pub mod rows;
