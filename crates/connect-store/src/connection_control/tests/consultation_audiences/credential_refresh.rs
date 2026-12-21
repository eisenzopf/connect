//! Actual Store epochs; Core selection is proved separately by signed private media.
use super::*;
use crate::changed_rows::Changed as _;
use base64::Engine;
use std::{collections::BTreeMap, time::Duration};

#[test]
fn private_credential_stage_preserves_original_scene_and_fences_exact_revoke_or_abort() {
    for apply in [false, true] {
        let formats =
            std::collections::BTreeSet::from([
                crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
            ]);
        let footprint = crate::EstablishedRtpFootprint {
            target: formats.clone(),
            source: Some(formats),
        };
        let ((f, sources, candidate, _, _, receipt), (private, _watcher)) =
            capture_started_fixture(IdentityKind::Human, |f, _, _, attempt, read| {
                (
                    f.store
                        .seal_native_private_consultation(attempt, read)
                        .unwrap(),
                    f.store.start_media_authorization_watcher().unwrap(),
                )
            });
        f.store
            .record_native_consultation_decoded(&receipt)
            .unwrap();
        f.store
            .complete_native_consultation(&receipt)
            .unwrap()
            .unwrap();
        let old = f
            .store
            .install_confirmed_native_private_audio(
                &candidate,
                Some(&sources[0]),
                &private,
                &footprint,
                |_| Ok(()),
            )
            .unwrap();
        let old_epoch = old.packet_epoch();
        let actor = f.store.revalidate(&f.keys[2]).unwrap();
        let issued = f
            .store
            .issue(&actor.identity_id, actor.scope.clone(), crate::now() + 900)
            .unwrap();
        let key = f
            .store
            .resolve_peer_signing_key(&f.keys[2], "tnt_default", "native-key-2", "EdDSA")
            .unwrap();
        let revision = f
            .store
            .connection()
            .unwrap()
            .query_row(
                "SELECT revision FROM peer_signing_keys WHERE key_id='native-key-2'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        f.store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::SigningKey {
                    operation_id: "private-credential-binding".into(),
                    identity_id: actor.identity_id,
                    credential_id: issued.id.clone(),
                    device_id: "device-2".into(),
                    key_id: "native-key-2".into(),
                    algorithm: SigningAlgorithm::EdDSA,
                    public_key: base64::engine::general_purpose::URL_SAFE_NO_PAD
                        .encode(key.public_key),
                    not_before: key.not_before,
                    expires_at: key.expires_at,
                    expected_revision: Some(revision),
                },
            )
            .unwrap();
        let request = crate::PeerAuthorityRequest {
            credentials: vec![f.keys[2].clone(), issued.id.clone()],
            device: crate::PeerDeviceClaim {
                id: "device-2".into(),
                kind: "desktop".into(),
                platform: "isolated-store-fixture".into(),
            },
            key_id: "native-key-2".into(),
            algorithm: "EdDSA".into(),
            command: crate::PeerCommand::Binding,
        };
        let (writer, plan) = f
            .store
            .admit_native_credential_refresh(
                &request,
                std::slice::from_ref(&candidate),
                &crate::AuthorityWait::new(Duration::from_secs(2)),
            )
            .unwrap();
        let attempt = f
            .store
            .prepare_native_credential_refresh(&plan, &writer, "same-private-original-credential")
            .unwrap();
        let next_origin = plan.targets()[0].next().clone();
        assert!(
            old_epoch.current(),
            "prepared receipt retired incumbent RTP"
        );
        assert!(
            f.store
                .try_native_media_read(&next_origin, Some(&sources[0]))
                .is_err(),
            "RTP preparation lent ordinary read authority"
        );
        let next = f
            .store
            .stage_native_credential_selected_rtp_from(
                &old,
                &plan,
                &attempt,
                &writer,
                &next_origin,
                Some(&sources[0]),
                std::slice::from_ref(&next_origin),
                &footprint,
                |facts| {
                    assert_eq!(
                        facts.target().runtime_connection_id,
                        candidate.runtime_connection_id()
                    );
                    assert_eq!(
                        facts.source().unwrap().runtime_connection_id,
                        sources[0].runtime_connection_id()
                    );
                    Ok(())
                },
            )
            .unwrap()
            .unwrap();
        assert!(
            next.expires_at() > plan.expires_at(),
            "five-second Writer deadline became media expiry"
        );
        assert!(old_epoch.current() && next.packet_epoch().current());
        assert!(
            f.store
                .stage_native_credential_selected_rtp_from(
                    &old,
                    &plan,
                    &attempt,
                    &writer,
                    &next_origin,
                    Some(&sources[1]),
                    std::slice::from_ref(&next_origin),
                    &footprint,
                    |_| Ok(())
                )
                .is_err(),
            "different audience borrowed the private cut"
        );
        if !apply {
            f.store
                .record_native_credential_refresh_stopped(&attempt, false)
                .unwrap();
            assert!(old_epoch.current());
            assert!(!next.packet_epoch().current());
            continue;
        }
        f.store
            .begin_native_credential_refresh(&attempt, &plan, &writer)
            .unwrap();
        assert!(
            old_epoch.current() && next.packet_epoch().current(),
            "Started metadata crossed the media cut"
        );
        let applied = attempt
            .applied(BTreeMap::from([(
                candidate.offer_record_id().to_owned(),
                plan.targets()[0].expected_credential_revision() + 1,
            )]))
            .unwrap();
        f.store
            .record_native_credential_refresh_applied(&applied)
            .unwrap();
        assert!(!old_epoch.current());
        assert!(
            next.packet_epoch().current(),
            "Applied receipt muted the installed successor"
        );
        drop(writer);
        let revoke_writer = f.controlled_conversation_writer(2);
        {
            let c = f.store.connection_with_authority(&revoke_writer).unwrap();
            c.execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&f.keys[2]])
                .changed();
        }
        assert!(
            next.packet_epoch().current(),
            "predecessor credential still owns successor private media"
        );
        {
            let c = f.store.connection_with_authority(&revoke_writer).unwrap();
            c.execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&issued.id])
                .changed();
        }
        assert!(
            !next.packet_epoch().current(),
            "successor credential revoke failed to retire its exact grant"
        );
    }
}
