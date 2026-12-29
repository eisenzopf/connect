//! Dormant adapter reservation and the one matching INVITE. The SIP stack
//! owns transaction lifetime, retransmission, CANCEL and BYE.
use super::{control::Invocation, invite::Invite};
use connect_media::replace::{
    live::{RouteActor, TelephoneReplacement},
    telephone::{self as c4, ExternalReference},
    Lease, ReplaceLive,
};
use connect_protocol::{Error, Result};
use rvoip_core::{
    adapter::{ConnectionAdapter, EndReason},
    orchestrator::participant_control::ReplacementPhase,
};
use rvoip_sip::{SipDeviceReplacementContext, SipDeviceReplacementSignal, SipReplacementRouteEnd};
use std::{collections::BTreeSet, sync::Arc};
use tokio::sync::mpsc::Receiver;

pub(crate) struct Dialog {
    pub(crate) context: Arc<SipDeviceReplacementContext>,
    pub(crate) signals: Receiver<SipDeviceReplacementSignal>,
    pub(crate) held: Invocation,
    writer: Arc<Invite>,
}

impl Invocation {
    pub(crate) fn allocate(mut self) -> Result<Dialog> {
        let leg = &self.permit.leg;
        let runtime = self.permit.current()?;
        let handle = leg.pair.prepared.get().ok_or_else(Error::forbidden)?;
        let writer = Invite::new(&self.permit, self.target.endpoint.address())
            .map_err(|_| Error::forbidden())?;
        let context = leg
            .adapter
            .device_replacement_context(
                &runtime.core,
                handle,
                self.target.principal.clone(),
                self.target.endpoint.clone(),
                leg.account
                    .route
                    .originate
                    .clone()
                    .with_request_write_authority(writer.clone()),
            )
            .map_err(|_| Error::forbidden())?;
        let signals = context.take_signals().map_err(|_| Error::forbidden())?;
        self.phase = ReplacementPhase::Allocate;
        let actual = runtime
            .core
            .prepare_adapter_device_replacement_with_held(handle, context.clone(), &self)
            .map_err(|_| Error::forbidden())?;
        if actual != leg.pair.candidate {
            return Err(Error::forbidden());
        }
        Ok(Dialog {
            context,
            signals,
            held: self,
            writer,
        })
    }
}

impl Dialog {
    /// Keep the dormant allocation even if the adapter cannot prove its
    /// Call-ID. Such a call must be released and may never be submitted.
    pub(crate) fn reference(&self) -> Result<ExternalReference> {
        let reference = self
            .context
            .prepared_call_reference()
            .map_err(|_| Error::forbidden())?;
        Ok(ExternalReference {
            kind: reference.kind().into(),
            value: reference.expose_secret().into(),
        })
    }

    pub(crate) fn replacement(&self) -> Result<Arc<TelephoneReplacement>> {
        let leg = &self.held.permit.leg;
        let handle = leg.pair.prepared.get().ok_or_else(Error::forbidden)?;
        let reference = self.reference()?;
        if reference.kind != "sip.call-id" || reference.value.is_empty() {
            return Err(Error::forbidden());
        }
        let prepared = &self.held.prepared;
        let mut member = prepared.source_session.actor.clone();
        member.role = prepared.context.role.clone();
        Ok(Arc::new(TelephoneReplacement {
            source: prepared.clone(),
            route_actor: RouteActor {
                credential_id: leg.route.credential_id.clone(),
                identity_id: leg.route.identity_id.clone(),
                scopes: leg.route.credential_scopes.clone(),
                expires_at: leg.route.expires_at,
            },
            target_member: member,
            destination: Some(self.held.target.endpoint.address().into()),
            call_id: reference.value,
            candidate: Some(leg.pair.candidate.as_str().into()),
            generation: Some(handle.prepared_binding().generation()),
            audio_codecs: accepted(prepared),
            expires_at: prepared.expires_at,
        }))
    }

    pub(crate) async fn invalidated(&self) {
        self.held.permit.invalidated().await;
    }

    pub(crate) async fn start(
        &self,
        live: &ReplaceLive,
        lease: &Lease,
        receipt: crate::session_runtime::replace::RecordedDial<'_>,
    ) -> Result<Vec<ExternalReference>> {
        let leg = &self.held.permit.leg;
        let reference = self.reference()?;
        let call_id = reference.value.as_str();
        if !receipt.matches(
            leg,
            self.held.permit.generation,
            &self.held.intent.operation_id,
            call_id,
        ) {
            return Err(Error::forbidden());
        }
        #[cfg(feature = "test-support")]
        if let Some(runtime) = leg.pair.runtime.upgrade() {
            runtime
                .media
                .await_replacement_projection_for_test(
                    &format!("telephone-before-invite:{}", leg.pair.operation),
                    false,
                    leg.pair.deadline,
                    &self.held.permit.stop,
                )
                .await?;
        }
        let runtime = self.held.permit.before_invite()?;
        let handle = leg.pair.prepared.get().ok_or_else(Error::forbidden)?;
        let member = &self.held.target.member;
        let original = c4::Member {
            identity_id: member.identity().as_str().into(),
            participant_id: member.participant().as_str().into(),
            epoch: member.epoch(),
        };
        let bound = c4::allocated_target(live, lease, &original, chrono::Utc::now().timestamp())
            .map_err(|_| Error::forbidden())?;
        if bound.destination != self.held.target.endpoint.address()
            || reference.kind != "sip.call-id"
            || live.telephone_replacement.as_ref().is_none_or(|r| {
                r.call_id != call_id
                    || r.candidate.as_deref() != Some(leg.pair.candidate.as_str())
                    || r.generation != Some(handle.prepared_binding().generation())
                    || r.audio_codecs.is_empty()
            })
        {
            return Err(Error::forbidden());
        }
        self.writer
            .authorize(call_id)
            .map_err(|_| Error::forbidden())?;
        let mut held = self.held.clone();
        held.phase = ReplacementPhase::Start;
        let activated = runtime
            .core
            .start_adapter_device_replacement_with_held(handle, &held)
            .await
            .map_err(|_| Error::forbidden())?;
        Ok(activated
            .external_references()
            .iter()
            .map(|r| ExternalReference {
                kind: r.kind().into(),
                value: r.expose_secret().into(),
            })
            .collect())
    }

    pub(super) async fn capture(&self, line: &super::line::Line) -> Result<()> {
        if !Arc::ptr_eq(&self.context, &line.context) || !line.current() {
            return Err(Error::forbidden());
        }
        self.writer
            .capture(line)
            .await
            .map_err(|_| Error::forbidden())
    }

    pub(crate) fn establish(&self, line: &Arc<super::line::Line>) -> Result<()> {
        if !Arc::ptr_eq(&self.context, &line.context) {
            return Err(Error::forbidden());
        }
        let reference = self.reference()?;
        if reference.kind != "sip.call-id" {
            return Err(Error::forbidden());
        }
        self.writer
            .establish(line, &reference.value)
            .map_err(|_| Error::forbidden())
    }

    /// An end acknowledgement may be applied only to this admitted candidate.
    pub(crate) fn candidate_absent(&self, line: &super::line::Line) -> bool {
        let leg = &self.held.permit.leg;
        Arc::ptr_eq(&self.context, &line.context)
            && line.connection == leg.pair.candidate
            && !leg.adapter.is_connection_live(&leg.pair.candidate)
    }

    /// Only after both activation and teardown have joined. Releasing a
    /// local route alone does not resolve an unanswered INVITE.
    pub(crate) fn dial_resolved(&self) -> bool {
        self.writer.close(self.context.confirmed_bye())
    }

    /// Wait for the exact cleanup result of this call's own route, not merely
    /// absence of a public route. Cancellation can hide the route before
    /// cleanup ends, and Core ends the same route when it withdraws the
    /// transfer. Whoever began the cleanup, its one result decides here: an
    /// `end` that finds no route has learnt nothing about the phone.
    pub(crate) async fn teardown(&self) -> bool {
        let leg = &self.held.permit.leg;
        let id = &leg.pair.candidate;
        if leg.pair.prepared.get().is_none_or(|p| p.is_committed()) {
            return false;
        }
        #[cfg(feature = "test-support")]
        self.let_core_end_first_for_test().await;
        self.held.permit.stop.cancel();
        let _ = leg.adapter.end(id.clone(), EndReason::Normal).await;
        leg.pair.discard();
        // A route that was never reserved, one that nobody ends, a failed
        // cleanup and a lost result all leave the phone uncertain.
        self.context.route_ended().await == SipReplacementRouteEnd::Released
            && !leg.adapter.is_connection_live(id)
    }

    /// A test asked for the other order: Core's own cleanup of this route
    /// has ended before this side asks the adapter.
    #[cfg(feature = "test-support")]
    async fn let_core_end_first_for_test(&self) {
        let leg = &self.held.permit.leg;
        // The refused transfer is no longer current: ask the runtime itself.
        let Some(runtime) = leg.pair.runtime.upgrade() else {
            return;
        };
        if !runtime
            .media
            .core_ends_phone_first_for_test(&leg.pair.operation)
        {
            return;
        }
        // Core withdraws the refused transfer by itself. Its cleanup result is
        // awaited here, also before that cleanup has begun.
        let _ = self.context.route_end_published_for_test().await;
    }
}

fn accepted(preparation: &connect_media::replace::live::Preparation) -> BTreeSet<String> {
    let session = &preparation.source_session.session;
    let offered = session
        .capabilities_offer
        .as_ref()
        .and_then(|v| v["audio"].as_array());
    let accepted = preparation.accepted_capabilities["audio"].as_array();
    let mut names = BTreeSet::new();
    if !session.media.iter().any(|v| v == "audio")
        || !preparation
            .context
            .target_capabilities
            .iter()
            .any(|v| v == "audio")
    {
        return names;
    }
    for values in accepted.into_iter().flatten().filter_map(|v| v.as_str()) {
        let name = codec(values);
        if offered.is_some_and(|list| {
            list.iter()
                .filter_map(|v| v.as_str())
                .any(|v| codec(v) == name)
        }) {
            names.insert(name);
        }
    }
    names
}

pub(crate) fn codec(value: &str) -> String {
    match value.to_ascii_lowercase().as_str() {
        "pcmu" | "g.711-mu" | "g711-mu" | "g711-u" => "pcmu".into(),
        "pcma" | "g.711-a" | "g711-a" => "pcma".into(),
        other => other.to_owned(),
    }
}
