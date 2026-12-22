//! Failed reads whose caller holds, refuses or asks again (ADR-65, "Other
//! reads a decision rests on"). Each such caller is safe, and alone none of
//! them would ever say so: the answer stays parked, the queue stays closed.
//! [`Meta::held_read`] counts and logs the failure, and makes a row that
//! stays unreadable a store fault.

use super::store_fault::{FaultRow, ReadFault};
use super::Meta;
use crate::MetaError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

/// The rows whose last read failed, and when the first failure was (ms of
/// [`Meta::wait_clock_ms`]).
#[derive(Default)]
pub(crate) struct Unreadable {
    any: AtomicBool,
    rows: Mutex<Vec<(FaultRow, i64)>>,
}

impl Meta {
    /// What a read of `row` answered, passed on to a caller that is safe
    /// without it. A failure is counted and logged as every other ownership
    /// read's ([`Meta::read_fault_stats`]). A row that failed longer ago than
    /// a waiting read may last, was not read since, and fails here once more
    /// is a store fault: it fences the store and aborts, so nothing waits on
    /// it unseen. One relaxed load while no read has failed.
    pub fn held_read<T>(
        &self,
        row: impl FnOnce() -> FaultRow,
        got: Result<T, MetaError>,
    ) -> Result<T, MetaError> {
        match &got {
            Ok(_) if self.unreadable.any.load(Ordering::Relaxed) => self.readable_again(&row()),
            Ok(_) => {}
            Err(error) => self.unreadable_row(row(), error),
        }
        got
    }

    fn unreadable_rows(&self) -> std::sync::MutexGuard<'_, Vec<(FaultRow, i64)>> {
        self.unreadable
            .rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn readable_again(&self, row: &FaultRow) {
        let mut rows = self.unreadable_rows();
        rows.retain(|(r, _)| r != row);
        self.unreadable
            .any
            .store(!rows.is_empty(), Ordering::Relaxed);
    }

    #[cold]
    fn unreadable_row(&self, row: FaultRow, error: &MetaError) {
        let fault = ReadFault {
            row,
            error: MetaError::Invalid(error.to_string()),
        };
        self.note_read_fault(&fault);
        let now = self.wait_clock_ms();
        let limit = super::store_fault::held_read_limit();
        let since = {
            let mut rows = self.unreadable_rows();
            self.unreadable.any.store(true, Ordering::Relaxed);
            match rows.iter().find(|(r, _)| *r == fault.row) {
                Some((_, since)) => *since,
                None => {
                    rows.push((fault.row.clone(), now));
                    now
                }
            }
        };
        let lasted = Duration::from_millis(u64::try_from(now.saturating_sub(since)).unwrap_or(0));
        if lasted <= limit {
            return;
        }
        // (Two failures far apart are not one that lasted: the row is read
        // here, as the next open would.)
        match self.probe(&fault.row) {
            Ok(()) => self.readable_again(&fault.row),
            Err(error) => self.give_up(
                &ReadFault {
                    row: fault.row,
                    error,
                },
                limit,
            ),
        }
    }
}
