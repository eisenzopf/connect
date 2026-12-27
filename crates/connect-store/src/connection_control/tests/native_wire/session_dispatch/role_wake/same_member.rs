//! Every active public attachment of the member participates, including
//! an older adapter that has not migrated to the Session offer registry.
use super::*;

async fn prepared() -> (
    Fixture,
    Arc<durable::Durable>,
    durable::PrincipalKey,
    crate::SessionOfferLease,
    crate::PeerAuthorityRequest,
) {
    let f = Fixture::new();
    let writer = open(&f);
    f.store.bind_session_writer(&writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let guest = f.durable_principal(&writer, 1).await;
    let identity = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    f.store
        .record_identity_durable_keys(&identity, guest.tenant().get(), guest.get())
        .unwrap();
    let mut request = f.native_request_for(1, 600, "primary");
    let primary = activate_request(&f, &writer, guest, 1, &request).await;
    request.command = crate::PeerCommand::NativeConnectionOffer(f.request(1, "other").intent);
    (f, writer, guest, primary, request)
}

#[tokio::test]
async fn a_second_live_origin_for_the_same_member_must_be_represented() {
    let (f, writer, guest, primary, request) = prepared().await;
    let second = activate_request(&f, &writer, guest, 1, &request).await;
    let sources = [primary.origin().clone(), second.origin().clone()];
    let read = |list: &[Arc<crate::NativeMediaOrigin>]| {
        f.store.try_session_role_media_read(
            list,
            &[],
            &f.cid,
            "session",
            primary.origin().participant_id(),
            primary.origin().membership_epoch(),
        )
    };
    let _held = f.store.connection().unwrap();
    assert!(read(&sources[..1]).is_err());
    assert!(read(&sources[1..]).is_err());
    assert!(read(&sources).unwrap().current());
    second.retire();
    assert!(read(&sources).is_err());
    assert!(read(&sources[..1]).unwrap().current());
}

#[tokio::test]
async fn a_session_only_list_cannot_hide_a_new_legacy_activation() {
    let (f, _writer, _guest, primary, request) = prepared().await;
    let role = |list: &[Arc<crate::NativeMediaOrigin>]| {
        f.store.try_session_role_media_read(
            list,
            &[],
            &f.cid,
            "session",
            primary.origin().participant_id(),
            primary.origin().membership_epoch(),
        )
    };
    let only = std::slice::from_ref(primary.origin());
    assert!(role(only).unwrap().current());
    let other = crate::connection_control::tests::consultation_reads::ready_request(&f, 1, request);
    {
        let _held = f.store.connection().unwrap();
        assert!(
            role(only).is_err(),
            "an active legacy connection was silently omitted"
        );
    }
    f.retire_offer(&other);
    let _held = f.store.connection().unwrap();
    assert!(role(only).unwrap().current());
}

/// The complete list of a member who holds one connection of each kind.
#[tokio::test]
async fn a_member_with_a_session_and_a_ledger_connection_keeps_one_role_read() {
    let (f, _writer, _guest, primary, request) = prepared().await;
    let other = crate::connection_control::tests::consultation_reads::ready_request(&f, 1, request);
    let read = f.store.try_session_role_media_read(
        &[primary.origin().clone(), other],
        &[],
        &f.cid,
        "session",
        primary.origin().participant_id(),
        primary.origin().membership_epoch(),
    );
    assert!(read.unwrap().current());
}

#[tokio::test]
async fn first_session_publication_invalidates_an_already_held_legacy_role_read() {
    let (f, writer, guest, primary, mut request) = prepared().await;
    let legacy =
        crate::connection_control::tests::consultation_reads::ready_request(&f, 1, request.clone());
    primary.retire();
    assert!(f
        .store
        .session_origins(&f.cid, "session")
        .unwrap()
        .is_empty());
    let read = || {
        f.store.try_session_role_media_read(
            std::slice::from_ref(&legacy),
            &[],
            &f.cid,
            "session",
            legacy.participant_id(),
            legacy.membership_epoch(),
        )
    };
    let earlier = read().unwrap();
    let before = read().unwrap();
    assert!(before.current());
    drop(earlier);
    request.command = crate::PeerCommand::NativeConnectionOffer(f.request(1, "newest").intent);
    let activated = activate_request(&f, &writer, guest, 1, &request).await;
    assert!(activated.current());
    assert!(
        !before.current(),
        "a legacy-only role read survived a first active Session origin"
    );
    assert!(read().is_err());
    activated.retire();
    assert!(
        !before.current(),
        "an old roster cannot revive when the other attachment ends"
    );
    assert!(read().unwrap().current());
}
