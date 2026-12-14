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
use rvoip_sip::{SipDeviceReplacementContext, SipDeviceReplacementSignal};
use std::{collections::BTreeSet, sync::Arc};
use tokio::sync::mpsc::Receiver;

pub(crate) struct Dialog {
    pub(crate) context: Arc<SipDeviceReplacementContext>,
    pub(crate) signals: Receiver<SipDeviceReplacementSignal>,
    pub(crate) reference: ExternalReference,
    pub(crate) replacement: Arc<TelephoneReplacement>,
    pub(crate) held: Invocation,
    writer: Arc<Invite>,
}

impl Invocation {
    pub(crate) fn allocate(mut self, live: &mut ReplaceLive) -> Result<Dialog> {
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
        let reference = context
            .prepared_call_reference()
            .map_err(|_| Error::forbidden())?;
        let reference = ExternalReference {
            kind: reference.kind().into(),
            value: reference.expose_secret().into(),
        };
        let mut member = self.prepared.source_session.actor.clone();
        member.role = self.prepared.context.role.clone();
        let replacement = Arc::new(TelephoneReplacement {
            source: self.prepared.clone(),
            route_actor: RouteActor {
                credential_id: leg.route.credential_id.clone(),
                identity_id: leg.route.identity_id.clone(),
                scopes: leg.route.credential_scopes.clone(),
                expires_at: leg.route.expires_at,
            },
            target_member: member,
            destination: Some(self.target.endpoint.address().into()),
            call_id: reference.value.clone(),
            candidate: Some(actual.as_str().into()),
            generation: Some(handle.prepared_binding().generation()),
            audio_codecs: accepted(&self.prepared),
            expires_at: self.prepared.expires_at,
        });
        live.telephone_replacement = Some(replacement.clone());
        Ok(Dialog {
            replacement,
            context,
            signals,
            reference,
            held: self,
            writer,
        })
    }
}

impl Dialog {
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
        let call_id = self.reference.value.as_str();
        if !receipt.matches(
            leg,
            self.held.permit.generation,
            &self.held.intent.operation_id,
            call_id,
        ) {
            return Err(Error::forbidden());
        }
        let runtime = self.held.permit.current()?;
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
            || self.reference.kind != "sip.call-id"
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

    /// Wait for the adapter's exact cleanup result, not merely absence of
    /// a public route (a dormant or ringing offer is not publicly live).
    pub(crate) async fn teardown(&self) -> bool {
        let leg = &self.held.permit.leg;
        let id = &leg.pair.candidate;
        if leg.pair.prepared.get().is_none_or(|p| p.is_committed()) {
            return false;
        }
        self.held.permit.stop.cancel();
        let ended = leg.adapter.end(id.clone(), EndReason::Normal).await;
        leg.pair.discard();
        ended.is_ok() && !leg.adapter.is_connection_live(id)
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
