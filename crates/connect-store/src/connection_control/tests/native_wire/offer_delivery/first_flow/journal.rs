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
    let mut signed = Vec::new();
    for i in 0..4 {
        let id = f.store.revalidate(&f.keys[i]).unwrap().identity_id;
        let (tenant, key) = f.store.identity_durable_keys(&id).unwrap().keys.unwrap();
        let principal = d::PrincipalKey::new(d::TenantKey::new(tenant), key);
        signed.push((
            principal,
            f.native_request_for(i, 600, &format!("member-{i}")),
        ));
    }
    f.store.load_runtime_memberships().unwrap();
    (db, signed)
}

#[tokio::test]
async fn each_flowing_device_is_observed_until_its_own_retirement_and_wakes_the_owner_once() {
    let f = Fixture::new();
    let (db, mut signed) = roster(&f).await;
    let ready = || {
        let offers = f.store.observed_session_offers(&f.cid, "session", None);
        offers
            .unwrap()
            .into_iter()
            .map(|(offer, r)| {
                assert!(offer.current());
                (r.connection.connid, r.connection.participant_id)
            })
            .collect::<Vec<_>>()
    };
    let mut leases = Vec::new();
    for (n, i) in [1, 0, 1, 2, 3].into_iter().enumerate() {
        let (owner, request) = &mut signed[i];
        request.command =
            crate::PeerCommand::NativeConnectionOffer(f.request(i, &format!("route-{n}")).intent);
        let (_, audience, handle, effect, lease) =
            issuer::dispatch(&f, db.clone(), i, *owner, request).await;
        collision::confirm(&f, &db, audience, handle, effect, &lease).await;
        // A device that is only ready is not an observed appearance.
        assert_eq!(ready().len(), n);
        flow(&f, &lease).unwrap_or_else(|e| panic!("member {i}: {e:?}"));
        assert_eq!(ready().len(), n + 1);
        leases.push(lease);
    }
    for pid in &f.pids {
        assert!(ready().iter().any(|(_, held)| held == pid));
    }
    let changes = Arc::new(Changes::default());
    f.store
        .register_store_changes(&(changes.clone() as Arc<dyn crate::StoreChangeSignal>))
        .unwrap();
    leases[0].retire();
    leases[0].retire();
    assert_eq!(changes.0.load(Ordering::Relaxed), 1);
    let guest = |rows: Vec<(String, String)>| {
        rows.into_iter()
            .filter(|(_, pid)| *pid == f.pids[1])
            .map(|(id, _)| id)
            .collect::<Vec<_>>()
    };
    assert_eq!(guest(ready()), ["connection-route-2"]);
    leases[2].retire();
    assert_eq!(changes.0.load(Ordering::Relaxed), 2);
    assert!(guest(ready()).is_empty());
    assert_eq!(ready().len(), 3);
    // A later device is a new observation. It never revives an earlier one.
    for name in ["rejoin", "rapid"] {
        let (owner, request) = &mut signed[1];
        request.command = crate::PeerCommand::NativeConnectionOffer(f.request(1, name).intent);
        let (_, audience, handle, effect, lease) =
            issuer::dispatch(&f, db.clone(), 1, *owner, request).await;
        collision::confirm(&f, &db, audience, handle, effect, &lease).await;
        assert!(guest(ready()).is_empty());
        flow(&f, &lease).unwrap();
        assert_eq!(guest(ready()), [format!("connection-{name}")]);
        assert!(flow(&f, &leases[2]).is_err());
        lease.retire();
        assert!(guest(ready()).is_empty());
    }
    assert_eq!(f.count("connections"), 0);
    drop(leases);
    drop(db);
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
    drop(db);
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
    drop(db);
    let path = f.store.path().to_owned();
    drop(f.store);
    f.store = crate::Store::open_owned_for_test(&path, crate::Limits::default()).unwrap();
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
    drop(db);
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
    drop(db);
}

mod recovery;
