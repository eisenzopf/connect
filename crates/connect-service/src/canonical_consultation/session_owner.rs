//! Enroll the negotiated native profile once the private consultation decodes.
//! A signed handoff can observe durable consultation completion before this
//! short transfer finishes. Wait at peer ingress, before taking any Store grant.
use super::{denied, store_call};
use crate::canonical_runtime::Runtime;
use connect_protocol::{
    transitions::{OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent},
    Error, Result,
};
use connect_store::NativeConsultationOrigin;
use rvoip_core::{
    ids::ConnectionId,
    staged_streams::consultation::PrivateConsultationPlan,
    stream_lifecycle::{MediaFormat, Medium, NegotiatedStream},
    AuthenticatedPrincipal, Transport,
};
use rvoip_uctp::v2::auth_dispatch::DispatchError;
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::watch;

#[derive(Clone, Copy, Eq, PartialEq)]
enum Phase {
    Preparing,
    Installing,
    Settled,
    CredentialDenied,
    Failed,
}

pub(super) struct Enrollment {
    endpoints: [String; 3],
    runtime_ids: [ConnectionId; 3],
    signer: AuthenticatedPrincipal,
    conversation: String,
    phase: watch::Sender<Phase>,
}

impl Enrollment {
    // A cancellation or early return wakes exactly the affected callers and
    // prevents them from continuing with an unclassified authority.
    pub(super) fn begin(&self) -> Option<Installing<'_>> {
        let started = self.phase.send_if_modified(|phase| {
            if matches!(phase, Phase::Preparing | Phase::Failed) {
                *phase = Phase::Installing;
                true
            } else {
                false
            }
        });
        started.then(|| Installing {
            enrollment: self,
            outcome: Phase::Failed,
        })
    }

    fn matches(&self, signer: &AuthenticatedPrincipal, command: &TransitionCommand) -> bool {
        let [outgoing, incoming, retained] = &self.endpoints;
        self.signer.has_same_owner(signer)
            && self.conversation == command.conversation_id
            && command.connection_id.as_ref() == Some(outgoing)
            && matches!(&command.intent, TransitionIntent::Handoff {
                candidate_connid: Some(candidate), retained_connid,
                role_scope: RoleScope::Session, outgoing: OutgoingDisposition::Observe, ..
            } if candidate == incoming && retained_connid == retained)
    }

    async fn wait_if_matching(
        &self,
        signer: &AuthenticatedPrincipal,
        command: &TransitionCommand,
        stop: &tokio_util::sync::CancellationToken,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), DispatchError> {
        if !self.matches(signer, command) {
            return Ok(());
        }
        let mut phase = self.phase.subscribe();
        loop {
            match *phase.borrow_and_update() {
                Phase::Settled | Phase::Preparing => return Ok(()),
                Phase::CredentialDenied => return Err(DispatchError::Authority),
                Phase::Failed => return Err(DispatchError::AuthorityUnavailable),
                Phase::Installing => {}
            }
            tokio::select! { biased;
                _ = stop.cancelled() => return Err(DispatchError::AuthorityUnavailable),
                _ = tokio::time::sleep_until(deadline) => return Err(DispatchError::AuthorityBusy),
                changed = phase.changed() => changed.map_err(|_| DispatchError::AuthorityUnavailable)?,
            }
        }
    }
}

pub(super) struct Installing<'a> {
    enrollment: &'a Enrollment,
    outcome: Phase,
}

impl Installing<'_> {
    /// After the recorded switch an exact leg's credential can already be
    /// revoked. The handoff issuer is still authenticated. Only a definite
    /// credential refusal denies that handoff. Generic forbidden also covers
    /// cancellation and missing Core metadata, so keep those unavailable.
    pub(super) fn failed_after_switch(&mut self, error: &Error) {
        if error.code == "unauthorized" {
            self.outcome = Phase::CredentialDenied;
        }
    }

    pub(super) fn finish(mut self) {
        self.outcome = Phase::Settled;
    }
}

impl Drop for Installing<'_> {
    fn drop(&mut self) {
        self.enrollment.phase.send_replace(self.outcome);
    }
}

fn pcmu_audio(stream: &NegotiatedStream) -> bool {
    stream.requested.medium == Medium::Audio
        && matches!(&stream.format, MediaFormat::Encoded {
        name, clock_rate_hz: 8000, channels: 1, fmtp: None,
    } if name.eq_ignore_ascii_case("pcmu") || name.eq_ignore_ascii_case("g.711-mu"))
}

impl Runtime {
    fn enroll_native_session_owners(&self) -> bool {
        #[cfg(feature = "test-support")]
        if std::env::var("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON").as_deref() == Ok("rust-owner")
        {
            return true;
        }
        self.native_session_observe_owner
    }

    pub(super) fn session_owner_enrollment(
        &self,
        origin: &NativeConsultationOrigin,
        plan: &PrivateConsultationPlan,
    ) -> Result<Option<Arc<Enrollment>>> {
        if !self.enroll_native_session_owners() {
            return Ok(None);
        }
        let request = origin.request();
        let Some(outgoing) = request.connection_id.as_deref() else {
            return Ok(None);
        };
        let retained = request.intent.retained();
        let audience = plan.audience().request();
        let mut receivers = audience.receivers.keys();
        let (Some(a), Some(b), Some(c), None) = (
            receivers.next(),
            receivers.next(),
            receivers.next(),
            receivers.next(),
        ) else {
            return Ok(None);
        };
        if audience.private_connections.len() != 2 || outgoing == retained {
            return Ok(None);
        }
        // The Core plan names the exact three physical receivers. Resolve only these
        // handles. The Store independently verifies the full active Session on transfer.
        let [Some(first), Some(second), Some(third)] = self
            .media
            .private_route_entries(&request.session_id, [a, b, c])
            .map_err(denied)?
        else {
            return Ok(None);
        };
        let entries = [first, second, third];
        let in_private_pair = |entry: &crate::canonical_media::Connection| {
            audience
                .private_connections
                .iter()
                .any(|id| id.as_str() == entry.origin.runtime_connection_id())
        };
        let Some(primary) = entries
            .iter()
            .find(|entry| entry.origin.connection_id() == outgoing && in_private_pair(entry))
        else {
            return Ok(None);
        };
        let Some(incoming) = entries
            .iter()
            .find(|entry| entry.origin.connection_id() != outgoing && in_private_pair(entry))
            .map(|entry| entry.origin.connection_id())
        else {
            return Ok(None);
        };
        if incoming == retained
            || !entries
                .iter()
                .any(|entry| entry.origin.connection_id() == retained)
        {
            return Ok(None);
        }
        Ok(Some(Arc::new(Enrollment {
            endpoints: [
                outgoing.to_owned(),
                incoming.to_owned(),
                retained.to_owned(),
            ],
            runtime_ids: [a.clone(), b.clone(), c.clone()],
            signer: primary.principal.clone(),
            conversation: request.conversation_id.clone(),
            phase: watch::channel(Phase::Preparing).0,
        })))
    }

    /// A return that comes between the recorded switch and the recorded
    /// completion waits for the completion. Its admission decides afterwards,
    /// and says `not-ready` if the completion is still not there.
    pub(crate) async fn await_recorded_consultation(
        &self,
        command: &TransitionCommand,
        deadline: tokio::time::Instant,
    ) {
        let TransitionIntent::ConsultReturn {
            consultation_record_id: record,
            ..
        } = &command.intent
        else {
            return;
        };
        let mut changes = super::MovementWait::new(&self.media.store);
        while changes.arm().is_ok() {
            let store = self.media.store.clone();
            let named = record.clone();
            let asked = super::store_call(move || store.private_consultation_completing(&named));
            let busy = match changes.turn(asked).await {
                Ok(true) => false,
                Err(error) if error.code == "authority-busy" => true,
                _ => return,
            };
            tokio::select! { biased;
                _ = self.stop.cancelled() => return,
                _ = tokio::time::sleep_until(deadline) => return,
                _ = changes.changed(busy) => {}
            }
        }
    }

    pub(crate) async fn await_native_session_enrollment(
        &self,
        signer: &AuthenticatedPrincipal,
        command: &TransitionCommand,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), DispatchError> {
        if !self.enroll_native_session_owners()
            || !crate::canonical_handoff::session_observe(command)
        {
            return Ok(());
        }
        let Some(record) = command
            .payload_extensions
            .get("consultation_record_id")
            .and_then(|v| v.as_str())
        else {
            return Ok(());
        };
        let enrollment = {
            let saved = self
                .consultation_audiences
                .lock()
                .map_err(|_| DispatchError::Authority)?;
            saved
                .get(record)
                .filter(|a| a.session == command.session_id)
                .and_then(|a| a.session_owner.clone())
        };
        if let Some(enrollment) = enrollment {
            enrollment
                .wait_if_matching(signer, command, &self.stop, deadline)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn install_consultation_owner(
        &self,
        session: &str,
        record: &str,
        enrollment: &Enrollment,
    ) -> Result<()> {
        let names = &enrollment.endpoints;
        let [a, b, c] = &enrollment.runtime_ids;
        let [Some(first), Some(second), Some(third)] = self
            .media
            .private_route_entries(session, [a, b, c])
            .map_err(denied)?
        else {
            return Err(Error::forbidden());
        };
        let sources = [
            first.origin.clone(),
            second.origin.clone(),
            third.origin.clone(),
        ];
        if sources
            .iter()
            .any(|s| !names.iter().any(|n| n == s.connection_id()))
        {
            return Err(Error::forbidden());
        }
        let adapter = self.native_adapter(Transport::Quic)?;
        let core = self.core.clone();
        let store = self.media.store.clone();
        let session = session.to_owned();
        let record = record.to_owned();
        let [outgoing, incoming, retained] = names.clone();
        // Core transport lookup and durable hydration stay on the control worker.
        store_call(move || {
            let mut revisions = BTreeMap::new();
            for source in &sources {
                let id = ConnectionId::from_string(source.runtime_connection_id());
                if core.connection_transport(&id).map_err(denied)? != Transport::Quic {
                    tracing::debug!(target: "connect_service::canonical_consultation",
                        original = %record, phase = "session-owner-profile", reason = "transport",
                        "Consultation selected a transport outside the native owner profile");
                    return Ok(());
                }
                let controller = adapter.media_controller(&id).map_err(denied)?;
                let (revision, bindings) =
                    controller
                        .try_subscription_metadata()
                        .map_err(|error| match error {
                            rvoip_core::staged_streams::StreamControlError::MetadataBusy => {
                                Error::new(
                                    "authority-busy",
                                    "Native Session stream metadata is in use",
                                )
                            }
                            _ => Error::forbidden(),
                        })?;
                if bindings.is_empty() || bindings.iter().any(|b| !pcmu_audio(&b.negotiated)) {
                    tracing::debug!(target: "connect_service::canonical_consultation",
                        original = %record, phase = "session-owner-profile", reason = "streams",
                        "Negotiated streams fall outside the native owner profile");
                    return Ok(());
                }
                revisions.insert(source.connection_id().to_owned(), revision);
            }
            let installed = crate::canonical_handoff::pilot_scope("rust_owner_install", || {
                store.try_install_native_session_owner(
                    &session, &record, &outgoing, &incoming, &retained, &sources, &revisions,
                )
            })?;
            if installed {
                crate::canonical_handoff::pilot_mark("rust_session_owner_installed");
            }
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %record, phase = "session-owner-transfer", installed,
                "Store classified the decoded consultation's Session owner");
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_core::{
        identity::{CredentialKind, IdentityAssurance},
        ids::StreamId,
        stream_lifecycle::{DesiredStream, StreamDirection},
    };
    use std::time::Duration;

    fn principal() -> AuthenticatedPrincipal {
        AuthenticatedPrincipal {
            subject: "alice".into(),
            tenant: Some("tenant".into()),
            issuer: Some("connect-local".into()),
            scopes: vec!["session.handoff".into()],
            expires_at: None,
            method: rvoip_core::AuthenticationMethod::Bearer,
            assurance: IdentityAssurance::Identified {
                credential_kind: CredentialKind::Oidc,
            },
        }
    }

    fn command() -> TransitionCommand {
        TransitionCommand {
            conversation_id: "conversation".into(),
            session_id: "session".into(),
            connection_id: Some("old".into()),
            expected_revision: 1,
            operation_id: "move".into(),
            intent: TransitionIntent::Handoff {
                source_participant: "alice".into(),
                target_participant: "bob".into(),
                retained_connid: "caller".into(),
                candidate_connid: Some("new".into()),
                outgoing: OutgoingDisposition::Observe,
                role_scope: RoleScope::Session,
                expected_conversation_revision: None,
            },
            payload_extensions: Default::default(),
        }
    }

    fn pending() -> Enrollment {
        Enrollment {
            endpoints: ["old".into(), "new".into(), "caller".into()],
            runtime_ids: ["old", "new", "caller"].map(ConnectionId::from_string),
            signer: principal(),
            conversation: command().conversation_id,
            phase: watch::channel(Phase::Preparing).0,
        }
    }

    #[tokio::test]
    async fn only_definite_credential_loss_refuses_the_matching_handoff_after_completion() {
        let signer = principal();
        let matched = command();
        let stop = tokio_util::sync::CancellationToken::new();
        let until = tokio::time::Instant::now() + Duration::from_secs(2);
        for (cause, expected) in [
            (Error::unauthorized(), DispatchError::Authority),
            (Error::forbidden(), DispatchError::AuthorityUnavailable),
            (Error::storage(), DispatchError::AuthorityUnavailable),
            (
                Error::new("authority-busy", "contended"),
                DispatchError::AuthorityUnavailable,
            ),
            (
                Error::new("cancelled", "stopped"),
                DispatchError::AuthorityUnavailable,
            ),
        ] {
            let enrollment = pending();
            let mut installing = enrollment.begin().unwrap();
            let wait = enrollment.wait_if_matching(&signer, &matched, &stop, until);
            tokio::pin!(wait);
            tokio::select! { biased;
                outcome = &mut wait => panic!("matching handoff escaped enrollment: {outcome:?}"),
                _ = std::future::ready(()) => {}
            }
            installing.failed_after_switch(&cause);
            drop(installing);
            assert_eq!(wait.await, Err(expected));
            assert_eq!(
                enrollment
                    .wait_if_matching(&signer, &matched, &stop, until)
                    .await,
                Err(expected)
            );
            let mut other = command();
            if let TransitionIntent::Handoff {
                candidate_connid, ..
            } = &mut other.intent
            {
                *candidate_connid = Some("different".into());
            }
            enrollment
                .wait_if_matching(&signer, &other, &stop, until)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn signed_handoff_waits_only_for_its_enrollment_and_fails_closed_on_interruption() {
        let signer = principal();
        let matched = command();
        let enrollment = pending();
        let stop = tokio_util::sync::CancellationToken::new();
        let until = tokio::time::Instant::now() + Duration::from_secs(2);
        let installing = enrollment.begin().unwrap();
        let wait = enrollment.wait_if_matching(&signer, &matched, &stop, until);
        tokio::pin!(wait);
        tokio::select! { biased;
            outcome = &mut wait => panic!("matching handoff escaped enrollment: {outcome:?}"),
            _ = std::future::ready(()) => {}
        }
        let mut other = command();
        other.conversation_id = "another".into();
        enrollment
            .wait_if_matching(&signer, &other, &stop, until)
            .await
            .unwrap();
        let mut other_signer = principal();
        other_signer.tenant = Some("other-tenant".into());
        enrollment
            .wait_if_matching(&other_signer, &matched, &stop, until)
            .await
            .unwrap();
        drop(installing);
        assert_eq!(wait.await, Err(DispatchError::AuthorityUnavailable));
        let installing = enrollment.begin().unwrap();
        let wait = enrollment.wait_if_matching(&signer, &matched, &stop, until);
        tokio::pin!(wait);
        tokio::select! { biased;
            outcome = &mut wait => panic!("restored handoff escaped enrollment: {outcome:?}"),
            _ = std::future::ready(()) => {}
        }
        installing.finish();
        wait.await.unwrap();
        assert!(enrollment.begin().is_none());
    }

    #[test]
    fn native_observe_enrollment_requires_the_negotiated_mono_pcmu_profile() {
        let mut selected = NegotiatedStream {
            requested: DesiredStream {
                logical_id: StreamId::from_string("voice"),
                medium: Medium::Audio,
                direction: StreamDirection::Both,
            },
            format: MediaFormat::Encoded {
                name: "g.711-mu".into(),
                clock_rate_hz: 8000,
                channels: 1,
                fmtp: None,
            },
        };
        assert!(pcmu_audio(&selected));
        selected.requested.medium = Medium::Video;
        assert!(!pcmu_audio(&selected));
        selected.requested.medium = Medium::Audio;
        selected.format = MediaFormat::Encoded {
            name: "opus".into(),
            clock_rate_hz: 48000,
            channels: 2,
            fmtp: None,
        };
        assert!(!pcmu_audio(&selected));
    }
}
