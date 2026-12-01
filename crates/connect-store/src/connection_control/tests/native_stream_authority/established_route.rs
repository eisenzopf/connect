//! Store-only authorization controls using the actual signed origin ledger.
use super::*;
use crate::{AuthorityMode, AuthorityScope, NativeEstablishedMedia};
use rusqlite::TransactionBehavior;

fn installed(
    store: &Store,
    target: &crate::NativeMediaOrigin,
    source: Option<&crate::NativeMediaOrigin>,
) -> NativeEstablishedMedia<String> {
    store
        .try_install_native_established_media(target, source, |facts| {
            assert_eq!(facts.source().is_some(), source.is_some());
            assert!(facts.expires_at() > crate::now());
            Ok(facts.target().connection.connection_id.clone())
        })
        .unwrap()
}

#[test]
fn established_route_keeps_its_epoch_under_sql_and_matching_metadata_writer() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    let packet = route.packet_epoch();
    let held = f.controlled_conversation_writer(0);
    assert!(packet.current());
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    tx.execute(
        "UPDATE conversations SET metadata_json='{}' WHERE id=?1",
        [&f.cid],
    )
    .unwrap();
    tx.execute(
        "UPDATE participants SET active=active WHERE participant_id=?1",
        [&f.pids[0]],
    )
    .unwrap();
    for _ in 0..128 {
        assert!(packet.current());
        assert_eq!(route.admit().unwrap(), origin.connection_id());
    }
    tx.commit().unwrap();
    assert!(
        packet.current(),
        "same-rights commit never suspends the installed epoch"
    );
    drop(c);
    drop(held);
    assert!(packet.current());
    let c = f.change_fixture();
    c.execute("UPDATE credentials SET operations=json_insert(operations,'$[#]','unrelated.read') WHERE id=?1", [&f.keys[0]]).unwrap();
    c.execute("UPDATE endpoints SET capabilities_json=json_insert(capabilities_json,'$[#]','data') WHERE id=?1", [&f.endpoints[0]]).unwrap();
    assert!(
        packet.current(),
        "capability expansions do not suspend an existing route"
    );
    drop(c);
    route.retire();
    assert!(
        !packet.current(),
        "local direction/owner retirement fences queued packets"
    );
    assert!(route.admit().is_err());
}

#[test]
fn established_route_rollback_preserves_current_rights_and_committed_revoke_fences_synchronously() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    let packet = route.packet_epoch();
    {
        let mut c = f.change_fixture();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        tx.execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&f.keys[0]])
            .unwrap();
        assert!(
            packet.current(),
            "provisional SQL has not changed current authority"
        );
        tx.rollback().unwrap();
        assert!(packet.current());
    }
    assert!(route.admit().is_ok());
    {
        let mut c = f.change_fixture();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        tx.execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&f.keys[0]])
            .unwrap();
        tx.commit().unwrap();
        assert!(
            !packet.current(),
            "affected epoch must stop before SQL proof is released"
        );
    }
    assert!(route.admit().is_err());
}

#[test]
fn established_route_authority_changes_retire_exact_installed_facts() {
    for field in [
        "key",
        "participant",
        "connection",
        "runtime",
        "offered-direction",
    ] {
        let (f, request, _, origin) = parent_permissions_origin(true, true, false, false, true);
        let _watcher = f.store.start_media_authorization_watcher().unwrap();
        let route = installed(&f.store, &origin, None);
        let packet = route.packet_epoch();
        let (sql, key) = match field {
            "key" => ("UPDATE peer_signing_keys SET revoked=1 WHERE key_id=?1", request.key_id.as_str()),
            "participant" => ("UPDATE participants SET active=0 WHERE participant_id=?1", f.pids[0].as_str()),
            "connection" => ("UPDATE connections SET state='retired' WHERE id=?1", origin.connection_id()),
            "runtime" => ("UPDATE connections SET observed_runtime_id='superseded' WHERE id=?1", origin.connection_id()),
            "offered-direction" => ("UPDATE connection_offers SET offer_json=json_set(offer_json,'$.streams_offered[0].direction','inactive') WHERE connection_id=?1", origin.connection_id()),
            _ => unreachable!(),
        };
        assert_eq!(
            f.change_fixture().execute(sql, [key]).unwrap(),
            1,
            "{field}"
        );
        assert!(!packet.current(), "{field} left queued media current");
        assert!(route.admit().is_err(), "{field} left installed media open");
    }
}

#[test]
fn established_pair_stops_when_its_source_scope_changes_but_disjoint_route_stays_current() {
    let case = super::data_reads::fixture(1, true);
    let _watcher = case.f.store.start_media_authorization_watcher().unwrap();
    let affected = installed(&case.f.store, &case.target, Some(&case.source));
    let unrelated = installed(&case.f.store, &case.target, None);
    case.f
        .change_fixture()
        .execute(
            "UPDATE credentials SET recipients='[]' WHERE id=?1",
            [&case.f.keys[0]],
        )
        .unwrap();
    assert!(affected.admit().is_err());
    assert!(unrelated.admit().is_ok());
}

#[test]
fn established_route_expires_with_the_captured_credential_while_sql_is_held() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let expiry = crate::now() + 3;
    f.change_fixture()
        .execute(
            "UPDATE credentials SET expires_at=?1 WHERE id=?2",
            params![expiry, f.keys[0]],
        )
        .unwrap();
    let route = installed(&f.store, &origin, None);
    assert_eq!(route.expires_at(), expiry);
    let packet = route.packet_epoch();
    let held = f.store.connection().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(4);
    while packet.current() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(route.admit().is_err());
    drop(held);
}

#[test]
fn established_route_same_process_admin_uses_the_original_installation_fence() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    let admin = Store::open_administration(f.store.path(), f.store.limits.clone()).unwrap();
    let actor = admin.revalidate(&f.admin).unwrap();
    admin.revoke(&actor, &f.keys[0]).unwrap();
    assert!(route.admit().is_err());
    let epoch = f.store.require_runtime_owner().unwrap();
    let identity = admin.create_identity("local-admin-pinned").unwrap();
    assert!(!identity.id.is_empty());
    assert!(std::sync::Arc::ptr_eq(
        &epoch,
        &f.store.require_runtime_owner().unwrap()
    ));
}
