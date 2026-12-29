//! Whether this node's machine went down while the file system was mounted. After that the
//! store can lack the last changes that other nodes have from it.

use super::Meta;
use crate::error::MetaError;

/// Since the last start that followed a clean stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PowerCut {
    No,
    Yes,
    Unknown,
}

/// The boot of the machine that the node runs in, and the [`PowerCut`] at its start; or
/// [`STOPPED`].
const NOTE: &str = "power_note";
const STOPPED: &str = "stopped";

impl Meta {
    /// The node starts, in the boot `boot` of its machine (0: not known) and with a store that
    /// is `new` or was there. On the disk when it returns.
    pub fn note_start(&self, boot: u64, new: bool) -> Result<(), MetaError> {
        let note = self.kv_get(NOTE)?;
        let cut = match note.as_deref() {
            None if new => PowerCut::No,
            Some(STOPPED) => PowerCut::No,
            None => PowerCut::Unknown,
            Some(note) => match parsed(note) {
                Some((before, cut)) if before == boot && boot != 0 => cut,
                Some((before, _)) if before != 0 && boot != 0 => PowerCut::Yes,
                _ => PowerCut::Unknown,
            },
        };
        self.kv_set(NOTE, &format!("{boot} {}", word(cut)))?;
        self.sync()
    }

    /// The node stops, and syncs the store next.
    pub fn note_clean_stop(&self) -> Result<(), MetaError> {
        self.kv_set(NOTE, STOPPED)
    }

    pub fn power_cut(&self) -> PowerCut {
        let note = self.kv_get(NOTE).ok().flatten();
        let parsed = note.as_deref().and_then(parsed);
        parsed.map_or(PowerCut::Unknown, |(_, cut)| cut)
    }
}

fn word(cut: PowerCut) -> &'static str {
    match cut {
        PowerCut::No => "no",
        PowerCut::Yes => "yes",
        PowerCut::Unknown => "unknown",
    }
}

fn parsed(note: &str) -> Option<(u64, PowerCut)> {
    let (boot, cut) = note.split_once(' ')?;
    let all = [PowerCut::No, PowerCut::Yes, PowerCut::Unknown];
    let cut = all.into_iter().find(|known| word(*known) == cut)?;
    Some((boot.parse().ok()?, cut))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_power_cut_is_known_until_a_start_after_a_clean_stop() {
        let meta = Meta::open_in_memory().unwrap();
        assert_eq!(meta.power_cut(), PowerCut::Unknown);
        let start = |boot| {
            meta.note_start(boot, false).unwrap();
            meta.power_cut()
        };
        // A store from before the note.
        assert_eq!(start(7), PowerCut::Unknown);
        meta.note_clean_stop().unwrap();
        assert_eq!(start(7), PowerCut::No);
        // The process ended, the machine went on.
        assert_eq!(start(7), PowerCut::No);
        assert_eq!(start(8), PowerCut::Yes);
        assert_eq!(start(8), PowerCut::Yes);
        meta.note_clean_stop().unwrap();
        assert_eq!(start(9), PowerCut::No);
        // The boot is not known.
        assert_eq!(start(0), PowerCut::Unknown);
        assert_eq!(start(9), PowerCut::Unknown);

        let new = Meta::open_in_memory().unwrap();
        new.note_start(7, true).unwrap();
        assert_eq!(new.power_cut(), PowerCut::No);
    }
}
