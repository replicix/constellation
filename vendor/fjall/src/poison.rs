// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};

/// CONSTELLATION PATCH (CONSTELLATION-PATCH.md, change 13): why a write of the
/// database failed.
#[derive(Clone, Debug)]
pub struct WriteFailure {
    /// The error, as text.
    pub text: String,
    /// What the operating system said, if it was asked.
    pub kind: Option<std::io::ErrorKind>,
}

impl From<&std::io::Error> for WriteFailure {
    fn from(error: &std::io::Error) -> Self {
        Self {
            text: error.to_string(),
            kind: Some(error.kind()),
        }
    }
}

impl From<&lsm_tree::Error> for WriteFailure {
    fn from(error: &lsm_tree::Error) -> Self {
        match error {
            lsm_tree::Error::Io(e) => e.into(),
            e => Self {
                text: e.to_string(),
                kind: None,
            },
        }
    }
}

impl From<&crate::Error> for WriteFailure {
    fn from(error: &crate::Error) -> Self {
        match error {
            crate::Error::Storage(e) => e.into(),
            crate::Error::Io(e) => e.into(),
            e => Self {
                text: e.to_string(),
                kind: None,
            },
        }
    }
}

type OnPoison = Box<dyn Fn(&WriteFailure) + Send + Sync>;

#[derive(Default)]
struct State {
    /// The first failure.
    cause: OnceLock<WriteFailure>,
    hook: OnceLock<OnPoison>,
    /// The calls of the hook that have not returned.
    running: Mutex<usize>,
    returned: Condvar,
}

/// Set once, by the first failure.
#[derive(Clone, Default)]
pub struct PoisonSignal(Arc<State>);

impl PoisonSignal {
    /// While the hook runs this waits for it: nobody gets an error, and goes on
    /// without the database, before the hook has done what it is there for.
    pub fn is_poisoned(&self) -> bool {
        if self.0.cause.get().is_none() {
            return false;
        }
        let running = self
            .0
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        drop(self.0.returned.wait_while(running, |n| *n > 0));
        true
    }

    pub fn cause(&self) -> Option<WriteFailure> {
        self.0.cause.get().cloned()
    }

    pub fn poison(&self, cause: impl Into<WriteFailure>) {
        /// Lets the others go on, also when the hook panics.
        struct Running<'a>(&'a State);
        impl Drop for Running<'_> {
            fn drop(&mut self) {
                *self
                    .0
                    .running
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) -= 1;
                self.0.returned.notify_all();
            }
        }

        let cause = cause.into();
        // Before the cause can be seen.
        *self
            .0
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner) += 1;
        let _running = Running(&self.0);
        let _ = self.0.cause.set(cause.clone());
        if let Some(hook) = self.0.hook.get() {
            hook(&cause);
        }
    }

    /// Only the first hook is kept.
    pub fn on_poison(&self, hook: OnPoison) {
        let _ = self.0.hook.set(hook);
    }
}

/// RAII guard to catch panics in background workers and poison a database
#[derive(Clone)]
pub struct PoisonDart(PoisonSignal);

impl PoisonDart {
    pub fn new(signal: PoisonSignal) -> Self {
        Self(signal)
    }

    pub fn poison(&self, cause: impl Into<WriteFailure>) {
        self.0.poison(cause);
    }
}

impl Drop for PoisonDart {
    fn drop(&mut self) {
        if std::thread::panicking() {
            log::error!("Poisoning database because of panic in background worker");
            self.poison(WriteFailure {
                text: "a background worker panicked".into(),
                kind: None,
            });
        }
    }
}
