//! How long an outgoing call may ring before the far end gives up by itself.
//! Both the Store, which records a call, and the service, which dials it, read
//! the limit here.
use std::time::Duration;

/// The longest time any outgoing call may ring. A lost call without a recorded
/// limit counts the same time, so the number is kept with that rule.
pub const LONGEST_RING: Duration = Duration::from_secs(connect_call_settlement::DEFAULT_RING_LIMIT);

/// The whole seconds that the first INVITE of a call states when `left` remains
/// until the call must be answered.
pub fn ring_limit(left: Duration) -> u32 {
    left.min(LONGEST_RING).as_secs() as u32
}

/// The same number for a call that must be answered before `expires`, in Unix
/// seconds. Read it once, where the call is recorded.
pub(crate) fn ring_limit_until(expires: i64) -> u32 {
    let left = expires.saturating_sub(crate::now()).max(0) as u64;
    ring_limit(Duration::from_secs(left))
}
