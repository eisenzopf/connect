//! Actual signed refresh of private members, followed by original Return and revoke.
use super::*;

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_private_credential_rotation_preserves_pair_return_and_exact_revocation() {
    disjoint_private_consultations(true, Renewal::Free).await;
}

/// A held Store refuses the new routes for a moment. That is no answer about
/// the person's rights, so the renewal waits for the release and completes.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_members_renewal_waits_for_a_held_store() {
    disjoint_private_consultations(true, Renewal::StoreHeld).await;
}

/// A Store that stays held past the renewal's five second proof ends the
/// renewal as busy while the Store is still held, so its write scopes do not
/// stay behind it. The next renewal of the same person completes.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_members_renewal_ends_busy_when_the_store_stays_held() {
    disjoint_private_consultations(true, Renewal::StoreStaysHeld).await;
}

/// Live media uses the connection's control metadata at any moment. Meeting it
/// in use after the credential is published must not end the connection.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_members_renewal_waits_for_media_in_use_and_keeps_the_connection() {
    disjoint_private_consultations(true, Renewal::MediaHeld).await;
}

/// The same lock, met before the credential is published: the first member's
/// renewal stages its selected routes, the second one's reads them.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_members_renewal_waits_for_media_in_use_before_it_begins() {
    disjoint_private_consultations(true, Renewal::MediaHeldEarly).await;
}

/// A member may renew with the credential it already has. That registers the
/// same things again, so media in use must not end the connection there either.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_members_unchanged_renewal_waits_for_media_in_use() {
    disjoint_private_consultations(true, Renewal::UnchangedMediaHeld).await;
}

/// Somebody's login is renewed during a call, and the new one may no longer
/// reach one of the others. From then on neither of these two hears the other.
/// Everybody else keeps their sound in both directions.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_with_fewer_recipients_ends_the_sound_with_the_dropped_person_only() {
    let (f, mut peers, cid) = public_call().await;
    const RENEWS: usize = 2;
    const DROPPED: usize = 3;
    for (index, name) in [(221, "renews-with-fewer"), (222, "dropped-by-renewal")] {
        let peer = enroll(&f, &mut peers[PA].client, &cid, name, index, true).await;
        peers.push(peer);
    }
    for (hearer, heard) in [
        (RENEWS, vec![DROPPED, PA]),
        (DROPPED, vec![RENEWS]),
        (RA, vec![RENEWS]),
    ] {
        let wanted = heard
            .iter()
            .map(|who| json!({"from_participant":peers[*who].participant,"kinds":["audio"]}))
            .collect::<Vec<_>>();
        let id = peers[hearer].id.clone();
        stream_control(
            &mut peers[hearer].client,
            &cid,
            &id,
            &format!("hears-{id}"),
            stream_revision(&f, &id),
            "stream.subscribe",
            json!({ "subscriptions": wanted }),
        )
        .await;
    }
    probe(&mut peers, RENEWS, &[RA, DROPPED], "renewing-before").await;
    probe(&mut peers, DROPPED, &[RENEWS], "dropped-before").await;
    probe(&mut peers, PA, &[RA, RENEWS], "kept-before").await;

    let config = peers[RENEWS].config.clone().unwrap();
    let store = &f.server.store;
    let actor = store.authenticate(&config.credential).unwrap();
    let mut scope = actor.scope.clone();
    assert!(actor.permits_recipient(&peers[DROPPED].identity));
    scope.recipients = vec![peers[RA].identity.clone(), peers[PA].identity.clone()];
    let until = chrono::Utc::now().timestamp() + 600;
    let next = store.issue(&actor.identity_id, scope, until).unwrap();
    dtmf::bind_fixture_successor(&f, &config, &next.id, "renewed-with-fewer");
    let (_, old, _) = binding(&f, &peers[RENEWS].id).await;
    assert_eq!(old, actor.credential_id);
    peers[RENEWS]
        .client
        .refresh_credential(next.token.clone())
        .await
        .expect("a login with fewer recipients renews the connection");
    let (_, current, epoch) = binding(&f, &peers[RENEWS].id).await;
    assert_eq!((current, epoch), (next.id, 1));

    probe(&mut peers, RENEWS, &[RA], "renewing-after").await;
    probe(&mut peers, DROPPED, &[], "dropped-after").await;
    probe(&mut peers, PA, &[RA, RENEWS], "kept-after").await;
}

pub(super) async fn renewal_ends_busy_while_the_store_stays_held(
    f: &Fixture,
    peers: &mut [Peer],
    member: usize,
) {
    let id = peers[member].id.clone();
    let config = peers[member].config.as_ref().unwrap_or(&f.client);
    let (before, old, epoch) = binding(f, &id).await;
    let actor = f.server.store.authenticate(&config.credential).unwrap();
    let next = f
        .server
        .store
        .issue(
            &actor.identity_id,
            actor.scope.clone(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    dtmf::bind_fixture_successor(f, config, &next.id, "private-credential-refused-successor");
    let conversation = f
        .server
        .store
        .held_origin_for_test("native-session", &id)
        .unwrap()
        .conversation_id()
        .to_owned();
    let writer = [connect_store::AuthorityScope::conversation(
        &conversation,
        connect_store::AuthorityMode::Write,
    )
    .unwrap()];
    let staging = f
        .server
        .service
        .pause_canonical_native_credential_refresh_step_for_test(&id, "private")
        .unwrap();
    let store = f.server.store.clone();
    let (answered, is_answered) = tokio::sync::oneshot::channel();
    let hold = async {
        tokio::time::timeout(Duration::from_secs(3), staging.entered())
            .await
            .expect("the renewal reached its private routes");
        assert!(
            f.server.store.try_acquire_authority(&writer).is_err(),
            "the renewal holds its write scopes"
        );
        let (held, is_held) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let owner = tokio::task::spawn_blocking(move || {
            store.with_primary_sql_held_for_test(|| {
                held.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(12))
            })
        });
        is_held.await.unwrap();
        staging.release();
        let answer = tokio::time::timeout(Duration::from_secs(8), is_answered).await;
        // Still held here: only the renewal itself can have ended its wait.
        // Another change may own the scopes for an instant, so allow a moment.
        let waiting = f.server.store.clone();
        let scopes = tokio::task::spawn_blocking(move || {
            let wait = connect_store::AuthorityWait::new(Duration::from_secs(1));
            waiting.acquire_authority(&writer, &wait).map(drop)
        })
        .await
        .unwrap();
        let _ = release.send(());
        owner.await.unwrap().unwrap().unwrap();
        answer
            .expect("the renewal ended while the Store was held")
            .unwrap();
        scopes.expect("the ended renewal released its write scopes");
    };
    let renew = async {
        let result = peers[member].client.refresh_credential(next.token).await;
        let _ = answered.send(());
        result
    };
    let (result, ()) = tokio::join!(renew, hold);
    match result {
        Err(connect_client::ClientError::Application(problem)) => {
            assert_eq!(problem.code, "authority-busy")
        }
        Err(error) => panic!("the busy renewal was not answered: {error}"),
        Ok(_) => panic!("the renewal completed without the Store"),
    }
    assert_eq!(binding(f, &id).await, (before, old, epoch));
}

/// `rotate`, with the Store held by another owner from just before the private
/// routes are staged until after it has refused them.
pub(super) async fn rotate_while_the_store_is_held(
    f: &mut Fixture,
    peers: &mut [Peer],
    member: usize,
) {
    let id = peers[member].id.clone();
    let staging = f
        .server
        .service
        .pause_canonical_native_credential_refresh_step_for_test(&id, "private")
        .unwrap();
    let busy = f
        .server
        .service
        .pause_canonical_native_credential_refresh_step_for_test(&id, "private-busy")
        .unwrap();
    let store = f.server.store.clone();
    let hold = async {
        tokio::time::timeout(Duration::from_secs(3), staging.entered())
            .await
            .expect("the renewal reached its private routes");
        let (held, is_held) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let owner = tokio::task::spawn_blocking(move || {
            store.with_primary_sql_held_for_test(|| {
                held.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(2))
            })
        });
        is_held.await.unwrap();
        staging.release();
        let refused = tokio::time::timeout(Duration::from_secs(1), busy.entered()).await;
        // Let the worker reach its wait first, so only the release wakes it.
        busy.release();
        tokio::task::yield_now().await;
        let _ = release.send(());
        owner.await.unwrap().unwrap().unwrap();
        refused.expect("the held Store refused the private routes");
    };
    tokio::join!(rotate(f, peers, member), hold);
}

/// `rotate`, with the member's live metadata held by another owner until it has
/// refused the renewal's step `selection`, `ordinary` or `install`.
pub(super) async fn rotate_while_the_media_is_held(
    f: &mut Fixture,
    peers: &mut [Peer],
    member: usize,
    step: &str,
) {
    let hold = hold_media_until_refused(f, &peers[member].id, step);
    let ((), refused) = tokio::join!(rotate(f, peers, member), hold);
    refused.expect("the media in use refused the step");
}

/// Renew with the same credential, its registrations refused once by the live
/// metadata in use. The member keeps its connection, signer and epoch.
pub(super) async fn renew_unchanged_while_the_media_is_held(
    f: &Fixture,
    peers: &mut [Peer],
    member: usize,
) {
    let id = peers[member].id.clone();
    let config = peers[member].config.as_ref().unwrap_or(&f.client);
    let credential = config.credential.clone();
    let before = binding(f, &id).await;
    let hold = hold_media_until_refused(f, &id, "install");
    let (renewed, refused) =
        tokio::join!(peers[member].client.refresh_credential(credential), hold);
    renewed.expect("the unchanged renewal completed after the release");
    refused.expect("the media in use refused the step");
    assert_eq!(binding(f, &id).await, before);
}

/// Own a member's live metadata from just before a renewal's step until the
/// step was refused by it, or for a second. Tells which. The renewal's own
/// answer is checked first, since it says more.
fn hold_media_until_refused(
    f: &Fixture,
    id: &str,
    step: &str,
) -> impl std::future::Future<Output = Result<(), tokio::time::error::Elapsed>> + use<> {
    let service = f.server.service.clone();
    let runtime_id = f
        .server
        .store
        .held_origin_for_test("native-session", id)
        .unwrap()
        .runtime_connection_id()
        .to_owned();
    let pause = |step: &str| {
        service
            .pause_canonical_native_credential_refresh_step_for_test(id, step)
            .unwrap()
    };
    let (reached, busy) = (pause(step), pause(&format!("{step}-busy")));
    async move {
        tokio::time::timeout(Duration::from_secs(3), reached.entered())
            .await
            .expect("the renewal reached the step under test");
        let held = service
            .hold_canonical_connection_metadata_for_test(&runtime_id)
            .unwrap();
        reached.release();
        let refused = tokio::time::timeout(Duration::from_secs(1), busy.entered()).await;
        // Let the worker reach its wait first, so only the release wakes it.
        busy.release();
        tokio::task::yield_now().await;
        drop(held);
        refused
    }
}

// The Session holds every member's connection, public or private. Its live
// origin exposes the current signer and the applied credential epoch.
async fn binding(f: &Fixture, id: &str) -> (Value, String, u64) {
    let store = &f.server.store;
    let origin = store.held_origin_for_test("native-session", id).unwrap();
    // A lock in use right now says nothing about the origin, so wait for its
    // release. Every other refusal fails the test.
    let read = loop {
        let (read, mut wait) =
            connect_store::Store::contended_attempt(|| store.try_native_media_read(&origin, None));
        match read {
            Ok(read) => break read,
            Err(error) if error.code == "authority-busy" && wait.blocked() => {
                tokio::time::timeout(Duration::from_secs(1), wait.released())
                    .await
                    .expect("the lock that refused the read was released")
            }
            Err(error) => panic!("the member's origin is not readable: {error:?}"),
        }
    };
    assert!(read.current());
    let (signer, revision) = store.held_signer_for_test(&origin).unwrap();
    let physical = json!({
        "record":origin.offer_record_id(),
        "connection":origin.connection_id(),
        "runtime":origin.runtime_connection_id(),
        "generation":origin.generation(),
        "participant":origin.participant_id(),
        "membership":origin.membership_epoch(),
        "endpoint":read.target().connection.endpoint_id,
        "stream_revision":revision,
    });
    (physical, signer, origin.credential_epoch())
}

pub(super) async fn rotate(f: &mut Fixture, peers: &mut [Peer], member: usize) {
    let member_id = peers[member].id.clone();
    let config = if member == PA {
        &f.client
    } else {
        peers[member].config.as_ref().unwrap()
    };
    let actor = f.server.store.authenticate(&config.credential).unwrap();
    let (before, old, epoch) = binding(f, &member_id).await;
    assert_eq!(actor.credential_id, old);
    assert_eq!(epoch, 0);
    let next = f
        .server
        .store
        .issue(
            &actor.identity_id,
            actor.scope.clone(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    dtmf::bind_fixture_successor(
        f,
        config,
        &next.id,
        &format!("private-credential-successor-{member}"),
    );
    let authenticated = peers[member]
        .client
        .refresh_credential(next.token.clone())
        .await
        .unwrap();
    assert_eq!(authenticated.identity_id, actor.identity_id);
    let (after, current, applied) = binding(f, &member_id).await;
    assert_eq!(
        before, after,
        "credential refresh changed physical Port/stream identity"
    );
    assert_eq!(current, next.id);
    assert_eq!(applied, 1);
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    // The installed successor must survive retirement of the exact predecessor.
    f.server.store.revoke(&admin, &old).unwrap();
    if member == PA {
        // Subsequent Session reads must use the same current signer.
        f.client.credential = next.token;
    } else {
        peers[member].config.as_mut().unwrap().credential = next.token;
    }
}
