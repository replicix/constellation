//! The hook that fails one named read of the store in tests (ADR-65, "Other
//! reads a decision rests on").

use crate::MetaError;

/// The hook's check, at the head of a read tests can fail; nothing in a
/// production build.
#[inline]
pub(crate) fn check(_what: &'static str) -> Result<(), MetaError> {
    #[cfg(any(test, feature = "test-util"))]
    armed::take(_what)?;
    Ok(())
}

/// Tests only (`test-util`): let this thread's next `skip` reads named `what`
/// pass and fail the `n` after them with an I/O error.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_reads_on_this_thread_for_tests(what: &'static str, skip: u32, n: u32) {
    armed::arm(what, skip, n);
}

/// Tests only (`test-util`): run `then` once, on this thread, at the head of
/// its next read named `what`, so that a test can write between two reads.
#[cfg(any(test, feature = "test-util"))]
pub fn run_before_read_on_this_thread_for_tests(what: &'static str, then: Box<dyn FnOnce()>) {
    armed::before(what, then);
}

/// Tests only (`test-util`): how many of the reads armed as `what` are left
/// to fail (0: the read under test met them all).
#[cfg(any(test, feature = "test-util"))]
pub fn armed_read_faults_for_tests(what: &'static str) -> u32 {
    armed::left(what)
}

#[cfg(any(test, feature = "test-util"))]
mod armed {
    use crate::MetaError;
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    thread_local! {
        static ARMED: RefCell<BTreeMap<&'static str, (u32, u32)>> =
            const { RefCell::new(BTreeMap::new()) };
    }

    type Then = Box<dyn FnOnce()>;

    thread_local! {
        static BEFORE: RefCell<BTreeMap<&'static str, Then>> =
            const { RefCell::new(BTreeMap::new()) };
    }

    pub(super) fn before(what: &'static str, then: Then) {
        BEFORE.with(|b| b.borrow_mut().insert(what, then));
    }

    pub(super) fn arm(what: &'static str, skip: u32, n: u32) {
        ARMED.with(|a| a.borrow_mut().insert(what, (skip, n)));
    }

    pub(super) fn left(what: &'static str) -> u32 {
        ARMED.with(|a| a.borrow().get(what).map_or(0, |(_, n)| *n))
    }

    pub(super) fn take(what: &'static str) -> Result<(), MetaError> {
        // Taken out first: it reads and writes the store itself.
        if let Some(then) = BEFORE.with(|b| b.borrow_mut().remove(what)) {
            then();
        }
        ARMED.with(|a| {
            let mut a = a.borrow_mut();
            let Some((skip, n)) = a.get_mut(what) else {
                return Ok(());
            };
            if *skip > 0 {
                *skip -= 1;
                return Ok(());
            }
            if *n == 0 {
                return Ok(());
            }
            *n -= 1;
            Err(MetaError::Io(std::io::Error::other(format!(
                "injected fault reading {what} (testing only)"
            ))))
        })
    }
}
