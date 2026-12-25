//! Controlled Store/Core-result witnesses, never actual native rotation evidence.
use super::*;
use crate::transitions::native_command::epochs;
use std::collections::BTreeMap;
use std::sync::Arc;
fn setup() -> (
    Fixture,
    PeerAuthorityRequest,
    Arc<crate::NativeMediaOrigin>,
    String,
) {
    let (f, mut request, _, origin) = parent_permissions_origin_extra(
        true,
        true,
        false,
        false,
        true,
        &["dtmf.send", "dtmf.receive"],
    );
    let next = bind_successor(&f, &mut request);
    (f, request, origin, next)
}

pub(super) fn bind_successor(f: &Fixture, request: &mut PeerAuthorityRequest) -> String {
    let scope = f.store.revalidate(&f.keys[0]).unwrap().scope;
    bind_scoped_successor(f, request, 0, scope)
}

pub(super) fn bind_scoped_successor(
    f: &Fixture,
    request: &mut PeerAuthorityRequest,
    index: usize,
    scope: Scope,
) -> String {
    let actor = f.store.revalidate(&f.keys[index]).unwrap();
    let next = f
        .store
        .issue(&actor.identity_id, scope, crate::now() + 900)
        .unwrap();
    let key = f
        .store
        .resolve_peer_signing_key(
            &f.keys[index],
            "tnt_default",
            &request.key_id,
            &request.algorithm,
        )
        .unwrap();
    // This binding is the enrolled key's first change.
    let revision = 0;
    use base64::Engine;
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: format!("bind-media-refresh-next-{index}"),
                identity_id: actor.identity_id,
                credential_id: next.id.clone(),
                device_id: request.device.id.clone(),
                key_id: request.key_id.clone(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key.public_key),
                not_before: key.not_before,
                expires_at: key.expires_at,
                expected_revision: Some(revision),
            },
        )
        .unwrap();
    request.credentials = vec![f.keys[index].clone(), next.id.clone()];
    request.command = PeerCommand::Binding;
    next.id
}
pub(super) fn admission(
    f: &Fixture,
    request: &PeerAuthorityRequest,
    origin: &Arc<crate::NativeMediaOrigin>,
) -> (
    crate::PeerAuthorityGuard,
    crate::NativeCredentialRefreshPlan,
) {
    f.store
        .admit_native_credential_refresh(
            request,
            std::slice::from_ref(origin),
            &AuthorityWait::new(Duration::from_secs(2)),
        )
        .unwrap()
}

#[test]
fn session_refresh_stages_the_selected_pair_without_sql_or_early_public_access() {
    let (f, mut request, leases) = signal_fixture::native_pair();
    let store = &f.store;
    let _watcher = store.start_media_authorization_watcher().unwrap();
    let original = leases[0].origin();
    let source = leases[1].origin();
    let next = bind_successor(&f, &mut request);
    let format = crate::EstablishedRtpFormat::new("audio", "opus").unwrap();
    let footprint = crate::EstablishedRtpFootprint {
        target: [format.clone()].into_iter().collect(),
        source: Some([format].into_iter().collect()),
    };
    let previous = store
        .try_install_native_selected_rtp(original, Some(source), &footprint, |_| Ok(()))
        .unwrap();
    let (proof, plan) = admission(&f, &request, original);
    let renewed = plan.targets()[0].next().clone();
    // Hold the command connection throughout staging, Begin and publication.
    // The two original Session grants and the writer are sufficient.
    let sql = store.connection().unwrap();
    let before = sql.total_changes();
    let attempt = store
        .prepare_native_credential_refresh(&plan, &proof, "session-pair-refresh")
        .unwrap();
    let stage = |target: &Arc<crate::NativeMediaOrigin>| {
        store.stage_native_credential_selected_rtp(
            &plan,
            &attempt,
            &proof,
            target,
            Some(source),
            &footprint,
            |facts| {
                assert_eq!(
                    facts.target().connection.connection_id,
                    original.connection_id()
                );
                assert_eq!(
                    facts.source().unwrap().connection.connection_id,
                    source.connection_id()
                );
                Ok(())
            },
        )
    };
    assert!(
        stage(original).is_err(),
        "an unchanged pair cannot borrow a rotation"
    );
    let staged = stage(&renewed).unwrap().unwrap();
    assert!(previous.packet_epoch().current());
    assert!(store.try_native_media_read(&renewed, Some(source)).is_err());
    store
        .try_begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    assert!(stage(&renewed).is_err(), "Begin consumes staging rights");
    let receipt = attempt
        .applied(BTreeMap::from([(original.offer_record_id().into(), 2)]))
        .unwrap();
    store
        .try_record_native_credential_refresh_applied(&receipt)
        .unwrap();
    assert_eq!(before, sql.total_changes());
    drop(sql);
    drop(proof);
    assert!(!previous.packet_epoch().current());
    assert!(staged.packet_epoch().current());
    assert!(store.try_native_media_read(original, Some(source)).is_err());
    assert!(store.try_native_media_read(&renewed, Some(source)).is_ok());
    let admin = store.revalidate(&f.admin).unwrap();
    store.revoke(&admin, &next).unwrap();
    assert!(!staged.packet_epoch().current());
}

/// A person may agree to key presses only. The connection takes that signer,
/// and from then on neither carries nor receives audio, nor makes an offer.
/// The first person hears the second; `actor` is the one who renews.
fn key_press_only_renewal(actor: usize, kept: impl Fn(&str) -> bool) {
    let (f, _, leases) = signal_fixture::native_pair();
    let store = &f.store;
    let _watcher = store.start_media_authorization_watcher().unwrap();
    let (listener, speaker) = (leases[0].origin(), leases[1].origin());
    let original = leases[actor].origin();
    let format = crate::EstablishedRtpFormat::new("audio", "opus").unwrap();
    let solo = crate::EstablishedRtpFootprint {
        target: [format.clone()].into_iter().collect(),
        source: None,
    };
    let pair = crate::EstablishedRtpFootprint {
        source: Some([format].into_iter().collect()),
        ..solo.clone()
    };
    let route = |to, from: Option<&_>, footprint| {
        store.try_install_native_selected_rtp(to, from, footprint, |_| Ok(()))
    };
    let audio = route(listener, Some(speaker), &pair).unwrap();
    let own = route(original, None, &solo).unwrap();
    let unrelated = route(leases[1 - actor].origin(), None, &solo).unwrap();
    let mut request = f.enrolled_request(actor, "another-call");
    // The same new call is allowed until the consent takes effect.
    drop(admit(&f, &request).unwrap());
    let offer = request.clone();

    let mut scope = store.revalidate(&f.keys[actor]).unwrap().scope;
    scope.operations.retain(|operation| kept(operation));
    scope.operations.push("dtmf.send".into());
    let next = bind_scoped_successor(&f, &mut request, actor, scope);
    let current = store.revalidate(&next).unwrap();
    assert!(current.permits("dtmf.send") && !current.permits("connection.offer"));
    let (proof, plan) = admission(&f, &request, original);
    let renewed = plan.targets()[0].next().clone();
    let (to, from) = if actor == 0 {
        (&renewed, speaker)
    } else {
        (listener, &renewed)
    };
    let attempt = store
        .prepare_native_credential_refresh(&plan, &proof, "key-press-only")
        .unwrap();
    for (to, from, footprint) in [(to, Some(from), &pair), (&renewed, None, &solo)] {
        let staged = store
            .stage_native_credential_selected_rtp(
                &plan,
                &attempt,
                &proof,
                to,
                from,
                footprint,
                |_| Ok(()),
            )
            .unwrap();
        assert!(staged.is_none(), "the renewal kept a media route");
    }
    store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    let receipt = attempt
        .applied(BTreeMap::from([(original.offer_record_id().into(), 2)]))
        .unwrap();
    store
        .record_native_credential_refresh_applied(&receipt)
        .unwrap();
    drop(proof);

    let (live, _) = store.session_roster(&f.cid, "session").unwrap();
    assert!(
        live.iter().any(|origin| Arc::ptr_eq(origin, &renewed)),
        "the connection stays up under its new signer"
    );
    assert!(!audio.packet_epoch().current());
    assert!(!own.packet_epoch().current());
    assert!(unrelated.packet_epoch().current());
    fn refused<T>(result: crate::Result<T>) {
        assert_eq!(result.err().unwrap().code, "forbidden");
    }
    refused(store.try_native_media_read(&renewed, None));
    refused(store.try_native_media_read(to, Some(from)));
    // No later rebuild of the same routes may bring the audio back.
    refused(route(to, Some(from), &pair));
    refused(route(&renewed, None, &solo));
    let mut offer = offer;
    offer.credentials = vec![next];
    refused(admit(&f, &offer));
}

#[test]
fn a_listener_renewed_with_key_presses_only_hears_nothing_and_offers_nothing() {
    key_press_only_renewal(0, |operation| operation == "connect:control");
}

#[test]
fn a_speaker_renewed_with_key_presses_only_is_heard_by_nobody() {
    key_press_only_renewal(1, |operation| operation == "connect:control");
}

/// The missing right to offer decides, whatever else the signer still holds.
#[test]
fn a_renewal_without_the_right_to_offer_cannot_reach_audio_through_other_rights() {
    for actor in [0, 1] {
        key_press_only_renewal(actor, |operation| operation != "connection.offer");
    }
}

#[test]
fn a_renewal_that_could_do_nothing_on_the_connection_is_refused() {
    let (f, mut request, leases) = signal_fixture::native_pair();
    let mut scope = f.store.revalidate(&f.keys[0]).unwrap().scope;
    scope.operations.retain(|operation| {
        !matches!(
            operation.as_str(),
            "connection.offer" | "dtmf.send" | "dtmf.receive"
        )
    });
    bind_scoped_successor(&f, &mut request, 0, scope);
    let error = f
        .store
        .admit_native_credential_refresh(
            &request,
            std::slice::from_ref(leases[0].origin()),
            &AuthorityWait::new(Duration::from_secs(2)),
        )
        .err()
        .unwrap();
    assert_eq!(error.code, "forbidden");
}

#[test]
fn credential_admission_cancels_while_the_original_primary_sql_owner_is_held() {
    let (f, request, original, _) = setup();
    let store = &f.store;
    let wait = AuthorityWait::new(Duration::from_secs(2));
    let (contended, contention) = std::sync::mpsc::channel();
    let (finished, result) = std::sync::mpsc::channel();

    std::thread::scope(|scope| {
        let mut primary = store.connection().unwrap();
        let transaction = primary
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let admission_wait = wait.clone();
        let worker = scope.spawn(move || {
            let admitted = crate::authority_admission::with_primary_sql_wait_probe(
                move || contended.send(()).unwrap(),
                || {
                    store.admit_native_credential_refresh(
                        &request,
                        std::slice::from_ref(&original),
                        &admission_wait,
                    )
                },
            );
            finished.send(admitted.map(|_| ())).unwrap();
        });

        let saw_contention = contention.recv_timeout(Duration::from_secs(1));
        wait.cancel();
        let refusal = result.recv_timeout(Duration::from_secs(1));
        let primary_busy = store.try_connection().err().map(|error| error.code);

        // Join before asserting so an unbounded acquisition cannot hang the
        // regression process when the packet-independent wait is broken.
        transaction.rollback().unwrap();
        drop(primary);
        worker.join().unwrap();
        saw_contention.expect("original admission reached the held primary SQL connection");
        assert_eq!(primary_busy.as_deref(), Some("authority-busy"));
        assert_eq!(
            refusal
                .expect("admission must exit before the original SQL transaction is released")
                .unwrap_err()
                .code,
            "cancelled"
        );
    });
}

#[test]
fn installed_rtp_credential_publication_survives_its_exact_applied_sql_interval() {
    let (f, request, original, next) = setup();
    let store = &f.store;
    let _watcher = store.start_media_authorization_watcher().unwrap();
    let footprint = crate::EstablishedRtpFootprint {
        target: [crate::EstablishedRtpFormat::new("audio", "opus").unwrap()]
            .into_iter()
            .collect(),
        source: None,
    };
    let previous = store
        .try_install_native_selected_rtp(&original, None, &footprint, |_| Ok(()))
        .unwrap();
    let (proof, plan) = admission(&f, &request, &original);
    let renewed = plan.targets()[0].next().clone();
    let attempt = store
        .prepare_native_credential_refresh(&plan, &proof, "installed-rtp-refresh")
        .unwrap();
    let staged = store
        .stage_native_credential_selected_rtp(
            &plan,
            &attempt,
            &proof,
            &renewed,
            None,
            &footprint,
            |_| Ok(()),
        )
        .unwrap()
        .unwrap();
    assert!(staged.expires_at() > plan.expires_at());
    assert!(previous.packet_epoch().current());
    assert!(store.try_native_media_read(&renewed, None).is_err());
    {
        let sql = store.connection().unwrap();
        assert_eq!(
            store
                .try_begin_native_credential_refresh(&attempt, &plan, &proof)
                .unwrap_err()
                .code,
            "authority-busy",
        );
        assert!(previous.packet_epoch().current());
        let started: bool = sql
            .query_row(
                "SELECT started FROM current_native_rotations WHERE parent_record_id=?1",
                [original.offer_record_id()],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!started);
    }
    store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    assert!(previous.packet_epoch().current());
    assert!(staged.packet_epoch().current());
    assert!(store.try_native_media_read(&renewed, None).is_err());
    let receipt = attempt
        .applied(BTreeMap::from([(original.offer_record_id().into(), 2)]))
        .unwrap();
    {
        let sql = store.connection().unwrap();
        assert_eq!(
            store
                .try_record_native_credential_refresh_applied(&receipt)
                .unwrap_err()
                .code,
            "authority-busy",
        );
        assert!(staged.packet_epoch().current());
        let state: String = sql
            .query_row(
                "SELECT state FROM current_native_rotations WHERE parent_record_id=?1",
                [original.offer_record_id()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(state, "prepared");
    }
    store
        .record_native_credential_refresh_applied_observing(&receipt, || {
            // This runs before the original SQL Unit may reconcile its suspended
            // epochs. A broad offer-key notification would fail this assertion.
            assert!(staged.packet_epoch().current());
            assert!(!previous.packet_epoch().current());
            assert_eq!(store.try_connection().err().unwrap().code, "authority-busy");
        })
        .unwrap();
    drop(proof);
    assert!(staged.packet_epoch().current());
    let admin = store.revalidate(&f.admin).unwrap();
    store.revoke(&admin, &f.keys[0]).unwrap();
    assert!(staged.packet_epoch().current());
    store.revoke(&admin, &next).unwrap();
    assert!(!staged.packet_epoch().current());
}
#[test]
fn credential_refresh_observed_epoch_preserves_source_ids_and_rejects_old_origin() {
    let (f, request, origin, next) = setup();
    let original_offer = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT credential_id FROM current_native_admissions WHERE operation_record_id=?1",
            [origin.offer_record_id()],
            |r| r.get::<_, String>(0),
        )
        .unwrap();
    let (proof, plan) = admission(&f, &request, &origin);
    let target = &plan.targets()[0];
    let renewed = target.next().clone();
    assert_eq!(target.expected_credential_revision(), 1);
    assert_eq!(renewed.credential_epoch(), 1);
    assert_eq!(renewed.connection_id(), origin.connection_id());
    assert_eq!(renewed.offer_record_id(), origin.offer_record_id());
    assert!(f.store.try_native_media_read(&renewed, None).is_err());
    let attempt = f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "original-auth-refresh")
        .unwrap();
    f.store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    assert!(f
        .store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .is_err());
    assert!(f
        .store
        .record_native_credential_refresh_stopped(&attempt, false)
        .is_err());
    let receipt = attempt
        .applied(BTreeMap::from([(origin.offer_record_id().into(), 2)]))
        .unwrap();
    f.store
        .record_native_credential_refresh_applied(&receipt)
        .unwrap();
    f.store
        .record_native_credential_refresh_applied(&receipt)
        .unwrap();
    drop(proof);
    assert!(f.store.try_native_media_read(&origin, None).is_err());
    assert!(f
        .store
        .try_native_media_read(&renewed, None)
        .unwrap()
        .current());
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT credential_id FROM current_native_sources WHERE operation_record_id=?1",
            [origin.offer_record_id()],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        next
    );
    assert_eq!(
        c.query_row(
            "SELECT credential_id FROM current_native_admissions WHERE operation_record_id=?1",
            [origin.offer_record_id()],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        original_offer
    );
    assert!(c
        .execute(
            "UPDATE current_native_rotations SET credential_id=?1",
            [&original_offer]
        )
        .is_err());
    assert!(c
        .execute("DELETE FROM current_native_rotations", [])
        .is_err());
}
#[test]
fn credential_refresh_uncertain_submission_never_lends_either_epoch_or_resubmits() {
    let (f, request, origin, _) = setup();
    let (proof, plan) = admission(&f, &request, &origin);
    let next = plan.targets()[0].next().clone();
    let attempt = f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "uncertain-auth-refresh")
        .unwrap();
    f.store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    f.store
        .record_native_credential_refresh_stopped(&attempt, true)
        .unwrap();
    f.store
        .record_native_credential_refresh_stopped(&attempt, true)
        .unwrap();
    assert!(f.store.try_native_media_read(&origin, None).is_err());
    assert!(f.store.try_native_media_read(&next, None).is_err());
    assert!(f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "new-refresh-cannot-retry")
        .is_err());
    // Only the original captured result can settle metadata; it does not IO.
    let observed = attempt
        .applied(BTreeMap::from([(origin.offer_record_id().into(), 2)]))
        .unwrap();
    f.store
        .record_native_credential_refresh_applied(&observed)
        .unwrap();
    drop(proof);
    assert!(f
        .store
        .try_native_media_read(&next, None)
        .unwrap()
        .current());
}
#[test]
fn credential_refresh_refusal_before_submission_keeps_original_authority() {
    let (f, request, origin, _) = setup();
    let (proof, plan) = admission(&f, &request, &origin);
    let attempt = f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "not-submitted-auth-refresh")
        .unwrap();
    f.store
        .record_native_credential_refresh_stopped(&attempt, false)
        .unwrap();
    assert!(f
        .store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .is_err());
    drop(proof);
    assert!(f
        .store
        .try_native_media_read(&origin, None)
        .unwrap()
        .current());
    let (proof, plan) = admission(&f, &request, &origin);
    assert!(f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "fresh-explicit-auth-refresh")
        .is_ok());
}
#[test]
fn credential_refresh_requires_exact_old_credential_device_key_and_current_successor() {
    for mode in ["old", "device", "key", "revoked", "duplicate"] {
        let (f, mut request, origin, next) = setup();
        match mode {
            "old" => request.credentials[0] = next.clone(),
            "device" => request.device.id = "unbound-device".into(),
            "key" => request.key_id = "unbound-key".into(),
            "revoked" => {
                let actor = f.store.revalidate(&f.admin).unwrap();
                f.store.revoke(&actor, &next).unwrap();
            }
            "duplicate" => {}
            _ => unreachable!(),
        }
        let origins = if mode == "duplicate" {
            vec![origin.clone(), origin]
        } else {
            vec![origin]
        };
        assert!(f
            .store
            .admit_native_credential_refresh(
                &request,
                &origins,
                &AuthorityWait::new(Duration::from_secs(1))
            )
            .is_err());
        assert_eq!(
            f.store
                .connection()
                .unwrap()
                .query_row("SELECT count(*) FROM current_native_rotations", [], |r| r
                    .get::<_, u64>(
                    0
                ))
                .unwrap(),
            0
        );
    }
}
#[test]
fn credential_refresh_wrong_core_observation_cannot_publish_successor_metadata() {
    let (f, request, origin, _) = setup();
    let (proof, plan) = admission(&f, &request, &origin);
    let attempt = f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "wrong-observation-refresh")
        .unwrap();
    f.store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    assert!(attempt
        .applied(BTreeMap::from([(origin.offer_record_id().into(), 3)]))
        .is_err());
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM current_native_rotations WHERE state='applied'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        0
    );
    drop(proof);
    assert_eq!(
        f.store
            .try_native_media_read(&origin, None)
            .err()
            .unwrap()
            .code,
        "authority-busy"
    );
}

#[test]
fn credential_refresh_new_stream_intent_uses_observed_successor_not_predecessor() {
    // DTMF requires the Session owner's current signed registration.
    let (f, mut request, leases) = signal_fixture::native_pair();
    let origin = leases[0].origin().clone();
    let next = bind_successor(&f, &mut request);
    let mut stream = request.clone();
    stream.credentials = vec![next.clone()];
    stream.command = PeerCommand::NativeStream(Intent {
        operation_id: "signal-after-observed-rotation".into(),
        conversation_id: origin.conversation_id().into(),
        session_id: origin.session_id().into(),
        connection_id: origin.connection_id().into(),
        expected_revision: Some(1),
        by_participant: None,
        command: Command::Dtmf,
        payload: json!({"digits":"9#","duration_ms":100,"method":"info"}),
    });
    assert!(admit(&f, &stream).is_err());
    let (proof, plan) = admission(&f, &request, &origin);
    let attempt = f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "source-rotation-for-command")
        .unwrap();
    f.store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    let receipt = attempt
        .applied(BTreeMap::from([(origin.offer_record_id().into(), 2)]))
        .unwrap();
    f.store
        .record_native_credential_refresh_applied(&receipt)
        .unwrap();
    drop(proof);
    let successor = admit(&f, &stream).unwrap();
    // The installed signal path admits only a signed source observation
    // with its frozen audience. A generic stream acceptance has neither.
    let source = plan.targets()[0].next().clone();
    let lease = f.store.prepare_session_signal(&next, &successor).unwrap();
    assert_eq!(lease.parent_record_id(), origin.offer_record_id());
    let selected = f
        .store
        .select_native_dtmf_recipients_with_peer(
            &lease,
            &source,
            vec![crate::NativeDtmfRecipient {
                origin: leases[1].origin().clone(),
                registration_id: "rotated-signal-recipient".into(),
            }],
            &successor,
        )
        .unwrap();
    assert_eq!(selected.len(), 1);
    let batch = f
        .store
        .prepare_native_dtmf_with_peer(
            &lease,
            source.clone(),
            selected,
            &successor,
            connect_protocol::native_dtmf::SourceObservation {
                envelope_id: "signed-after-rotation".into(),
                received_at: chrono::Utc::now(),
                stream_revision: lease.expected_revision(),
                credential_revision: source.credential_epoch() + 1,
                signing_key_id: stream.key_id.clone(),
                signing_algorithm: stream.algorithm.clone(),
            },
        )
        .unwrap();
    let started = batch.record().unwrap();
    assert_eq!(
        started.state,
        connect_protocol::transitions::OperationState::Preparing
    );
    assert_eq!(started.operation_id, "signal-after-observed-rotation");
    drop(successor);
    stream.credentials = vec![f.keys[0].clone()];
    let PeerCommand::NativeStream(wire) = &mut stream.command else {
        panic!()
    };
    wire.operation_id = "old-credential-cannot-publish-new-signal".into();
    assert!(admit(&f, &stream).is_err());
}

#[test]
fn credential_refresh_restart_classifies_submission_without_reusing_custody() {
    for started in [false, true] {
        let (f, request, origin, _) = setup();
        let (proof, plan) = admission(&f, &request, &origin);
        let attempt = f
            .store
            .prepare_native_credential_refresh(&plan, &proof, "before-restart-refresh")
            .unwrap();
        if started {
            f.store
                .begin_native_credential_refresh(&attempt, &plan, &proof)
                .unwrap();
        }
        let next = plan.targets()[0].next().clone();
        let epoch = f.store.runtime_epoch().to_owned();
        {
            let c = f.store.connection().unwrap();
            let (current, pending) = epochs::current(&c, origin.offer_record_id()).unwrap();
            assert!(current.is_none());
            let pending = pending.unwrap();
            assert_eq!(pending.started, started);
            assert_eq!(pending.state, "prepared");
            assert_eq!(pending.runtime_epoch, epoch);
        }
        drop(proof);
        drop(plan);
        let restarted = f.restart();
        let store = &restarted.store;
        assert_ne!(store.runtime_epoch(), epoch);
        // Submission belongs to the lost physical controller. Neither state
        // reconstructs a credential grant or an executable retry from SQLite.
        assert_eq!(store.recover_native_credential_refreshes(1).unwrap(), 0);
        {
            let c = store.connection().unwrap();
            let (current, pending) = epochs::current(&c, origin.offer_record_id()).unwrap();
            assert!(current.is_none() && pending.is_none());
        }
        assert!(store.try_native_media_read(&next, None).is_err());
        assert!(store
            .record_native_credential_refresh_stopped(&attempt, false)
            .is_err());
        assert!(store.try_native_media_read(&origin, None).is_err());
    }
}

#[test]
fn credential_refresh_does_not_strand_an_original_pending_native_control() {
    let (f, request, origin, _) = setup();
    let mut control = request.clone();
    control.credentials = vec![f.keys[0].clone()];
    control.command = PeerCommand::NativeStream(Intent {
        operation_id: "pending-control-before-refresh".into(),
        conversation_id: origin.conversation_id().into(),
        session_id: origin.session_id().into(),
        connection_id: origin.connection_id().into(),
        expected_revision: Some(1),
        by_participant: None,
        // A pending stream command fences rotation. DTMF now has a
        // separate signal journal and no pending native stream operation.
        command: Command::Subscribe,
        payload: json!({"subscriptions":[{"from_participant":f.pids[1],"kinds":["audio"]}]}),
    });
    let proof = admit(&f, &control).unwrap();
    let accepted = f
        .store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(
        accepted.state,
        connect_protocol::transitions::OperationState::Accepted
    );
    drop(proof);
    let error = f
        .store
        .admit_native_credential_refresh(
            &request,
            &[origin],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap_err();
    assert_eq!(error.code, "authority-busy");
    let count: u64 = f
        .store
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM current_native_rotations", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn credential_refresh_signal_only_epoch_does_not_need_or_restore_media_permission() {
    let (f, request, origin, next) = setup();
    for credential in &request.credentials {
        f.set_operations(credential, &["connect:control".into(), "dtmf.send".into()]);
    }
    assert!(f.store.try_native_media_read(&origin, None).is_err());
    assert!(f.store.try_native_connection_current(&origin).unwrap());
    let (proof, plan) = admission(&f, &request, &origin);
    let renewed = plan.targets()[0].next().clone();
    let attempt = f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "signal-only-metadata-rotation")
        .unwrap();
    f.store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    let receipt = attempt
        .applied(BTreeMap::from([(origin.offer_record_id().into(), 2)]))
        .unwrap();
    f.store
        .record_native_credential_refresh_applied(&receipt)
        .unwrap();
    drop(proof);
    assert_eq!(renewed.credential_epoch(), 1);
    assert!(f.store.try_native_media_read(&renewed, None).is_err());
    assert!(f.store.try_native_connection_current(&renewed).unwrap());
    assert!(f.store.try_native_connection_current(&origin).is_err());
    // This physical connection has no Session registration. Exercise its
    // signal source directly and keep the signed Session case above separate.
    {
        let c = f.store.connection().unwrap();
        let (view, _, _) = f.store.native_signal_facts_at(&c, &renewed).unwrap();
        assert_eq!(view.connection.connection_id, origin.connection_id());
        let actor = f.store.native_signal_actor(&c, &renewed).unwrap();
        assert_eq!(actor.credential_id, next);
        assert!(actor.permits("dtmf.send"));
        assert!(!actor.permits("connection.offer"));
        assert!(f.store.native_signal_actor(&c, &origin).is_err());
    }
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &next).unwrap();
    assert!(f.store.try_native_connection_current(&renewed).is_err());
}

mod session_codecs;
