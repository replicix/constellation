//! A delegate says that a request whose outcome was trimmed is not run again.

use super::*;

#[test]
fn a_delegate_journals_that_a_trimmed_request_is_not_run_again() {
    let (h, _) = streaming_delegate();
    let rid = h.rid(77);
    let said = h.meta.delegate_unvouched(rid, 7);
    assert!(said.is_ok(), "{said:?}");
    assert!(h.meta.unvouched(rid).unwrap());
}
