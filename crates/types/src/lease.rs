use serde::{Deserialize, Serialize};

/// Which of the bodies that one node wrote of its lease this is (ADR-118). Of two, the
/// later one is greater: taking the lease raises the epoch, taking it back after a restart
/// and every new backup set raise the configuration version, a renewal raises the end on
/// the holder's wait clock. So once S3 has the greater one, no write that replaces the
/// smaller can land. A write that only registers a waiter or a retired node leaves it equal:
/// of two equal ones nothing follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LeaseBody {
    pub epoch: u64,
    pub config_version: u64,
    pub holder_wait_ms: i64,
}
