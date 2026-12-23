// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::{Arc, OnceLock};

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

/// Set once, by the first failure.
#[derive(Clone, Default)]
pub struct PoisonSignal(Arc<OnceLock<WriteFailure>>);

impl PoisonSignal {
    pub fn is_poisoned(&self) -> bool {
        self.0.get().is_some()
    }

    pub fn cause(&self) -> Option<WriteFailure> {
        self.0.get().cloned()
    }

    pub fn poison(&self, cause: impl Into<WriteFailure>) {
        let _ = self.0.set(cause.into());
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
