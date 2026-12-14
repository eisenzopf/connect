//! Signed Session flow observations drive the same durable lifecycle facts
//! that feed catch-up and push. No legacy physical rows are provisioned.
use super::*;

#[derive(Default)]
struct Changes(std::sync::atomic::AtomicUsize);

impl crate::StoreChangeSignal for Changes {
    fn changed(&self, change: &crate::StoreChange) {
        if matches!(change, crate::StoreChange::SessionInput(sid) if sid == "session") {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn flow(f: &Fixture, lease: &crate::SessionOfferLease) -> crate::Result<Fact> {
    let read = f.store.try_native_media_read(lease.origin(), None)?;
    let fact = observed(lease);
    f.store
        .record_native_connection_flow(lease.origin(), &read, &Observation(|| fact.clone()))
}

fn lifecycle(f: &Fixture, after: &str) -> Vec<JournalData> {
    let page = f
        .store
        .conversation_events(
            &f.keys[0],
            &f.cid,
            EventQuery {
                after: Some(after.into()),
                limit: Some(100),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!page.resync_required);
    page.events
        .into_iter()
        .filter_map(|entry| match entry.data {
            fact @ (JournalData::SessionParticipantJoined(_)
            | JournalData::SessionParticipantLeft(_)
            | JournalData::SessionStarted(_)) => Some(fact),
            _ => None,
        })
        .collect()
}

mod codecs;
mod grants;

async fn roster(
    f: &Fixture,
) -> (
    Arc<d::Durable>,
    Vec<(d::PrincipalKey, crate::PeerAuthorityRequest)>,
) {
    let db = issuer::writer(f);
    let tenant = db
        .write(|tx| tx.provision_tenant("tnt_default"))
        .await
        .unwrap()
        .value;
    let mut signed = Vec::new();
    for i in 0..4 {
        let id = f.store.revalidate(&f.keys[i]).unwrap().identity_id;
        let actor = id.clone();
        let principal = db
            .write(move |tx| tx.provision_principal(tenant, &actor))
            .await
            .unwrap()
            .value;
        f.store
            .record_identity_durable_keys(&id, tenant.get(), principal.get())
            .unwrap();
        signed.push((
            principal,
            f.native_request_for(i, 600, &format!("member-{i}")),
        ));
    }
    f.store.load_runtime_memberships().unwrap();
    (db, signed)
}

#[tokio::test]
async fn all_present_members_must_flow_and_only_the_last_device_ends_an_appearance() {
    let f = Fixture::new();
    let (db, mut signed) = roster(&f).await;
    let before = cursor(&f, &f.keys[0]);
    let mut leases = Vec::new();
    for i in [1, 0, 1, 2, 3] {
        let (owner, request) = &mut signed[i];
        request.command = crate::PeerCommand::NativeConnectionOffer(
            f.request(i, &format!("route-{}", leases.len())).intent,
        );
        let (_, audience, handle, effect, lease) =
            issuer::dispatch(&f, db.clone(), i, *owner, request).await;
        collision::confirm(&f, &db, audience, handle, effect, &lease).await;
        assert_eq!(f.count("session_started_facts"), 0);
        if i == 3 {
            f.store
                .connection()
                .unwrap()
                .execute_batch(
                    "CREATE TEMP TRIGGER stop_last_join BEFORE INSERT ON session_participant_facts
                 BEGIN SELECT RAISE(ABORT,'fail after the start snapshot'); END;",
                )
                .unwrap();
            assert!(matches!(flow(&f, &lease),Err(e) if e.code=="storage-unavailable"));
            assert_eq!(f.count("session_started_facts"), 0);
            assert_eq!(f.count("session_participant_facts"), 3);
            f.store
                .connection()
                .unwrap()
                .execute_batch("DROP TRIGGER stop_last_join")
                .unwrap();
        }
        flow(&f, &lease).unwrap_or_else(|e| panic!("member {i}: {e:?}"));
        leases.push(lease);
    }
    assert_eq!(f.count("session_started_facts"), 1);
    assert_eq!(f.count("session_participant_facts"), 4);
    let events = lifecycle(&f, &before);
    assert_eq!(events.len(), 5);
    assert!(events
        .iter()
        .any(|e| matches!(e, JournalData::SessionStarted(start)
        if start.participants_present.len()==4 && start.active_connections.len()==5)));
    let changes = Arc::new(Changes::default());
    f.store
        .register_store_changes(&(changes.clone() as Arc<dyn crate::StoreChangeSignal>))
        .unwrap();
    leases[0].retire();
    leases[0].retire();
    assert_eq!(changes.0.load(Ordering::Relaxed), 1);
    f.store.reconnect_turn("session").unwrap();
    assert!(lifecycle(&f, &before) == events);
    leases[2].retire();
    f.store.reconnect_turn("session").unwrap();
    let after = lifecycle(&f, &before);
    assert_eq!(after.len(), 6);
    assert!(
        matches!(after.last(),Some(JournalData::SessionParticipantLeft(left))
        if left.participant_id == f.pids[1])
    );
    let (owner, request) = &mut signed[1];
    request.command = crate::PeerCommand::NativeConnectionOffer(f.request(1, "rejoin").intent);
    let (_, audience, handle, effect, lease) =
        issuer::dispatch(&f, db.clone(), 1, *owner, request).await;
    collision::confirm(&f, &db, audience, handle, effect, &lease).await;
    flow(&f, &lease).unwrap();
    let rejoined = lifecycle(&f, &before);
    assert_eq!(rejoined.len(), 7);
    assert!(rejoined[..6] == after);
    assert!(
        matches!(rejoined.last(),Some(JournalData::SessionParticipantJoined(v))
        if v.via_connection == "connection-rejoin" && v.participant.participant_id == f.pids[1])
    );
    assert_eq!(f.count("session_started_facts"), 1);
    assert_eq!(f.count("connections"), 0);
    // Lose the last attachment and admit another before the queued wake.
    // A new physical incarnation cannot absorb the previous departure.
    lease.retire();
    request.command = crate::PeerCommand::NativeConnectionOffer(f.request(1, "rapid").intent);
    let (_, audience, handle, effect, rapid) =
        issuer::dispatch(&f, db.clone(), 1, *owner, request).await;
    collision::confirm(&f, &db, audience, handle, effect, &rapid).await;
    flow(&f, &rapid).unwrap();
    f.store.reconnect_turn("session").unwrap();
    let latest = lifecycle(&f, &before);
    assert_eq!(latest.len(), 9);
    assert!(latest[..7] == rejoined);
    assert!(matches!(&latest[7..], [
        JournalData::SessionParticipantLeft(l), JournalData::SessionParticipantJoined(j)
    ] if l.participant_id == f.pids[1] && j.participant.participant_id == f.pids[1]
        && j.via_connection == "connection-rapid"));
    assert_eq!(f.count("session_started_facts"), 1);
    drop(leases);
    Arc::try_unwrap(db).ok().unwrap().close();
}

#[tokio::test]
async fn rollback_keeps_first_observation_retryable_and_each_delivered_fact_immutable() {
    let f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    collision::confirm(&f, &db, audience, handle, effect, &lease).await;
    let before = cursor(&f, &f.keys[0]);
    f.store
        .connection()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER stop_join BEFORE INSERT ON session_participant_facts
         BEGIN SELECT RAISE(ABORT,'fail this observation'); END;",
        )
        .unwrap();
    assert!(matches!(flow(&f, &lease),Err(e) if e.code=="storage-unavailable"));
    assert_eq!(f.count("session_participant_facts"), 0);
    assert!(lifecycle(&f, &before).is_empty());
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER stop_join")
        .unwrap();
    let first = flow(&f, &lease).unwrap();
    let events = lifecycle(&f, &before);
    assert!(
        matches!(&events[..],[JournalData::SessionParticipantJoined(v)]
        if v.via_connection == lease.origin().connection_id()
            && v.participant.participant_id == f.pids[1] && v.membership_epoch == 1)
    );
    assert!(flow(&f, &lease).unwrap() == first);
    assert!(lifecycle(&f, &before) == events);
    assert_eq!(f.count("session_started_facts"), 0);
    lease.retire();
    f.store.reconnect_turn("session").unwrap();
    f.store.reconnect_turn("session").unwrap();
    let after = lifecycle(&f, &before);
    assert!(
        matches!(&after[..],[joined, JournalData::SessionParticipantLeft(v)]
        if joined == &events[0] && v.participant_id == f.pids[1] && v.membership_epoch == 1)
    );
    assert_eq!(f.count("session_participant_facts"), 2);
    assert_eq!(f.count("connections"), 0);
    assert_eq!(f.count("native_connection_flow_facts"), 0);
    Arc::try_unwrap(db).ok().unwrap().close();
}

#[tokio::test]
async fn restart_reconciles_a_joined_offer_that_lost_the_physical_retirement_callback() {
    let mut f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    collision::confirm(&f, &db, audience, handle, effect, &lease).await;
    let before = cursor(&f, &f.keys[0]);
    flow(&f, &lease).unwrap();
    assert_eq!(f.count("session_participant_facts"), 1);
    drop(lease);
    Arc::try_unwrap(db).ok().unwrap().close();
    let path = f.store.path().to_owned();
    drop(f.store);
    f.store = crate::Store::open(&path, crate::Limits::default()).unwrap();
    let db = issuer::writer(&f);
    assert!(f
        .store
        .reconnect_seed("")
        .unwrap()
        .iter()
        .any(|s| s == "session"));
    f.store.reconnect_turn("session").unwrap();
    f.store.reconnect_turn("session").unwrap();
    assert!(matches!(
        &lifecycle(&f, &before)[..],
        [
            JournalData::SessionParticipantJoined(_),
            JournalData::SessionParticipantLeft(_)
        ]
    ));
    Arc::try_unwrap(db).ok().unwrap().close();
}

#[tokio::test]
async fn only_an_original_present_roster_can_receive_the_observed_connection() {
    let f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    collision::confirm(&f, &db, audience, handle, effect, &lease).await;
    flow(&f, &lease).unwrap();
    let offers = f
        .store
        .observed_session_offers(&f.cid, "session", None)
        .unwrap();
    assert_eq!(offers.len(), 1);
    let offer = &offers[0].0;
    let roster = || {
        f.store
            .membership_snapshot(&f.admin, &f.cid)
            .unwrap()
            .participants
    };
    let mut recipients = roster();
    assert_eq!(recipients.len(), 4);
    assert!(offer.covers(&recipients));
    assert!(offer.current());
    recipients.retain(|m| m.participant_id != f.pids[3]);
    assert!(offer.covers(&recipients));
    recipients.retain(|m| m.participant_id != f.pids[1]);
    assert!(
        !offer.covers(&recipients),
        "a missing source cannot be announced"
    );
    let mut others = roster();
    let peer = others
        .iter_mut()
        .find(|m| m.participant_id == f.pids[2])
        .unwrap();
    peer.identity_id = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    assert!(!offer.covers(&others));
    epochs::readmit(&f, 2);
    assert!(
        !offer.covers(&roster()),
        "a later epoch is outside this offer"
    );
    lease.retire();
    assert!(!offer.current());
    Arc::try_unwrap(db).ok().unwrap().close();
}

mod recovery;
