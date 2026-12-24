//! The runtime crate depends on no other Connect crate but the chart, so it
//! names the roles it enforces itself. This is the lowest crate that sees both
//! names, and they must stay the same.
use connect_session_runtime::membership::Role;

#[test]
fn the_runtime_and_the_protocol_name_the_same_roles() {
    assert_eq!(Role::MANAGER, connect_protocol::membership::MANAGER_ROLE);
    assert!(!connect_protocol::session_control::role_permits_rtp_source(
        Role::OBSERVER
    ));
}
