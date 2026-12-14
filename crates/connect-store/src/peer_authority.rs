//! Owned current credential, Device/key and installed command resource admission.
use crate::cached_sql::CachedSql as _;
use crate::{
    AuthorityGuardSet, AuthorityMode, AuthorityScope, AuthorityWait, CredentialMetadata,
    InstallationOwnership, PeerSigningKey, Store,
};
use connect_protocol::{transitions::OperationAction, Error, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::sync::Arc;
mod connection_media;
pub(crate) use connection_media::SessionOffers;
pub(crate) mod credential_witness;
mod held_credential;
mod telephone_route;
pub(crate) use connection_media::consultation_sip::SipSnapshot;
pub(crate) use connection_media::EstablishedSipPeer;
pub(crate) use connection_media::NativeInstalledHandoffSeal;
pub(crate) use connection_media::OwnerSealFacts;
pub(crate) use connection_media::{NativeReplacementPacketFacts, SceneFacts};
pub use connection_media::{ControlSlot, NativeSessionOwner, NativeSessionReservation, PreparedControl, RuntimeCandidate, SessionLifetime, SessionOfferLease};
pub use credential_witness::RuntimeCredentialWitness;
pub(crate) mod connection_projection;

enum PeerAdmissionMode {
    Read,
    SessionOffer,
    Write,
    NativeOfferActivation,
    NativeOfferPreflightRefusal,
}

pub(crate) fn native_offer_activation_scopes(
    intent: &connect_protocol::connection_control::OfferIntent,
) -> Result<[AuthorityScope; 2]> {
    Ok([
        AuthorityScope::conversation(&intent.conversation_id, AuthorityMode::Read)?,
        AuthorityScope::connection(&intent.connection_id, AuthorityMode::Write)?,
    ])
}
pub(crate) mod native_data;
mod native_endpoint;
mod runtime_replacement;
pub use runtime_replacement::{
    RuntimeConnectionCommand, RuntimeController, RuntimeControllerMembership, RuntimeOffer, RuntimeOperationGuard,
    RuntimeReplacement, RuntimeSessionWitness, RuntimeTarget,
};
mod native_streams;
#[cfg(feature = "test-support")]
pub(crate) mod read_wait;
pub(crate) use connection_media::CutRoutes;
pub use connection_media::{
    AssistantContextFailure, AssistantProviderApplied, AssistantProviderAttempt,
    AssistantProviderClosed, AssistantProviderContext, AssistantProviderCreated,
    AssistantProviderEnd, AssistantProviderExport, AssistantProviderInitialization,
    AssistantProviderRead, AssistantProviderRejected, AssistantProviderTiming,
    AssistantProviderUpdate, AssistantProviderUpdateApplied, AssistantProviderUpdateExport,
    AssistantProviderUpdateRejected, AssistantProviderUpdateStatus, ConsultationMediaOrigin,
    EstablishedRtpFootprint, EstablishedRtpFormat, NativeAssistantContextRead,
    NativeCommittedSuccessorProjection, NativeConnectionFlowFact, NativeConnectionFlowObservation,
    NativeConnectionLifetimeSnapshot, NativeConnectionLifetimeStamp, NativeConsultationRead,
    NativeConsultationSelection, NativeCredentialRefreshApplied, NativeCredentialRefreshAttempt,
    NativeCredentialRefreshPlan, NativeCredentialRefreshTarget, NativeDataRead, NativeDataWriter,
    NativeEstablishedMedia, NativeEstablishedMediaFacts, NativeEstablishedReplacementPermit,
    NativeEstablishedRouteRequest, NativeHandoffRead, NativeHandoffSelection, NativeMediaOrigin,
    NativeMediaRead, NativeMediaSnapshot, NativeMediaSnapshotEpoch, NativeMediaSnapshotStamp,
    NativePrivateConsultationSeal, NativeReconciliationRead, NativeReplacementActivation,
    NativeReplacementInstallationGuard, NativeReplacementInstallationObservation,
    NativeReplacementPacketProjection, NativeReplacementPreparationRead,
    NativeReplacementSelection, NativeReplacementSourceOrigin, NativeReplacementSourceRead,
    NativeReturnRead, NativeReturnSelection, NativeSessionCodecRead, NativeSignalRead,
    NativeVideoRestoreRead, SessionRoleMediaRead, SipAudienceOrigin, SipAudienceRead,
};
pub use native_data::NativeDataProjection;
pub use native_streams::{NativeIceOrigin, NativeStreamProjection};
mod read_receipts;
pub use connection_projection::{OfferAudience, PeerConnectionProjection, PreparedOffer};
mod session_projection;
pub(crate) use read_receipts::scopes as read_receipt_scopes;
pub use session_projection::PeerSessionProjection;
mod subscriptions;
pub use read_receipts::PeerReadReceiptCommand;
pub use subscriptions::{PeerSubscriptionRead, PeerSubscriptionSource};
#[derive(Clone, PartialEq, Eq)]
pub struct PeerDeviceClaim {
    pub id: String,
    pub kind: String,
    pub platform: String,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PeerDataCommand {
    MessageSend,
    MessageHistory,
}
impl PeerDataCommand {
    pub(crate) fn scope(self) -> &'static str {
        match self {
            Self::MessageSend => "send",
            Self::MessageHistory => "history",
        }
    }
}
/// Protected typed intent and optional exact resource assertions, never a wire grant.
#[derive(Clone, PartialEq, Eq)]
pub struct PeerOperationClaim {
    pub action: OperationAction,
    pub conversation_id: Option<String>,
    pub session_id: Option<String>,
    pub connection_id: Option<String>,
}
#[derive(Clone, PartialEq, Eq)]
pub enum PeerCommand {
    RecordReadyRead(crate::records::RecordFetchIntent),
    SessionEndedRead {
        conversation_id: String,
        session_id: String,
    },
    SessionParticipantFactRead {
        conversation_id: String,
        session_id: String,
        fact_id: String,
    },
    SessionStartedRead {
        conversation_id: String,
        session_id: String,
    },
    Binding,
    SessionInvitationRead(crate::SessionInvitationSource),
    SessionInvitationCancellationRead(crate::SessionInvitationSource),
    SessionInvitationRelayRead(crate::SessionInvitationSource),
    SessionInvitationDecision(crate::SessionInvitationDecisionClaim),
    RecordFetch(crate::records::RecordFetchIntent),
    SessionControl(connect_protocol::session_control::Request),
    NativeConnectionOffer(connect_protocol::connection_control::OfferIntent),
    NativeStream(connect_protocol::native_streams::Intent),
    SessionDecision(connect_protocol::session_decisions::Request),
    ReadReceipt(PeerReadReceiptCommand),
    Data {
        conversation_id: String,
        command: PeerDataCommand,
    },
    Operation(PeerOperationClaim),
    Transition(connect_protocol::transitions::TransitionCommand),
    Conversation(PeerConversationCommand),
    Membership(connect_protocol::membership::MembershipRequest),
    Snapshot {
        conversation_id: String,
        query: connect_protocol::events::SnapshotQuery,
    },
    Subscription(PeerSubscriptionCommand),
}
#[derive(Clone, PartialEq, Eq)]
pub struct PeerSubscriptionCommand {
    /// Trusted continuation origin; ordinary wire admission leaves these empty.
    pub actor_epoch: Option<(String, u64)>,
    pub ceiling: Option<String>,
    pub conversation_id: String,
    pub query: connect_protocol::events::EventQuery,
    pub live: bool,
}
/// Closed command family; the create candidate is selected by the server policy.
#[derive(Clone, PartialEq, Eq)]
pub struct PeerConversationCommand {
    pub operation: connect_protocol::Operation,
    pub candidate_cid: Option<String>,
}
fn conversation_scopes(
    store: &Store,
    c: &Connection,
    actor: &crate::Actor,
    command: &PeerConversationCommand,
) -> Result<Vec<AuthorityScope>> {
    use connect_protocol::Operation;
    match &command.operation {
        Operation::Create {
            request_id,
            request,
        } => Ok(crate::conversation_control::create_plan(
            c,
            actor,
            request_id,
            request,
            command
                .candidate_cid
                .as_deref()
                .ok_or_else(Error::forbidden)?,
            store,
        )?
        .1),
        Operation::Close { .. } if command.candidate_cid.is_none() => {
            crate::authority_admission::operation_scopes(c, actor, &command.operation, store)
        }
        Operation::Conversations { query } if command.candidate_cid.is_none() => {
            match crate::conversation_control::list_plan(c, actor, query, store) {
                Ok((_, scopes)) => Ok(scopes),
                // This exact signed command receives only its authenticated
                // Identity reader for a bounded validation refusal. The Store
                // repeats parsing and cannot return a page under this proof.
                Err(error)
                    if matches!(error.code.as_str(), "invalid-request" | "invalid-cursor") =>
                {
                    Ok(vec![])
                }
                Err(error) => Err(error),
            }
        }
        _ => Err(Error::forbidden()),
    }
}
#[derive(Clone)]
pub struct PeerAuthorityRequest {
    pub credentials: Vec<String>,
    pub device: PeerDeviceClaim,
    pub key_id: String,
    pub algorithm: String,
    pub command: PeerCommand,
}
pub struct PeerAuthorityGuard {
    offer_issuer: Option<Box<connection_projection::Issuer>>,
    successor: Option<Arc<connection_media::SignedSuccessor>>,
    credential_witness: Option<RuntimeCredentialWitness>,
    membership: Option<crate::runtime_membership::Generation>,
    _owner: Arc<InstallationOwnership>,
    _scopes: Arc<AuthorityGuardSet>,
    pub metadata: CredentialMetadata,
    pub key: PeerSigningKey,
    expires_at: i64,
    pub(crate) request: PeerAuthorityRequest,
    pub(crate) creation_id: Option<String>,
    replacement_record: Option<String>,
    offer_record: Option<String>,
    control_audience: Option<std::sync::Weak<OfferAudience>>,
    native_member: Option<(String, u64)>,
}
impl PeerAuthorityGuard {
    /// Observe only this admission's exact scope-set custody. Healthy media
    /// publications from other admissions may share kernel Read descriptions,
    /// but cannot keep this distinct guard-set allocation alive. The probe owns
    /// no guard, exposes no scopes, and can never upgrade into authority.
    #[cfg(any(test, feature = "test-support"))]
    pub fn retained_custody_probe_for_test(&self) -> impl Fn() -> bool + Send + Sync + 'static {
        let original = Arc::downgrade(&self._scopes);
        move || original.strong_count() != 0
    }
    /// Only runtime admissions bind this record. Ordinary grants cannot be
    /// used to cancel or return a later runtime operation with the same name.
    pub fn replacement_record(&self) -> Option<&str> {
        self.replacement_record.as_deref()
    }
    pub fn offer_record(&self) -> Option<&str> {
        self.offer_record.as_deref()
    }
    pub fn key_id(&self) -> &str {
        &self.request.key_id
    }
    pub fn native_member(&self) -> Option<(&str, u64)> {
        self.native_member
            .as_ref()
            .map(|(pid, epoch)| (pid.as_str(), *epoch))
    }
    pub fn current(&self) -> bool {
        self._owner.current()
            && crate::now() < self.expires_at
            && self.membership.as_ref().is_none_or(|m| m.current())
    }
    /// Narrow an admitted proof to its validated source lifetime. This cannot
    /// extend the persisted credential/key deadline or grant another resource.
    pub fn limit_expiry(&mut self, expires_at: i64) -> Result<()> {
        self.expires_at = self.expires_at.min(expires_at);
        if let Some(target) = &mut self.successor {
            Arc::make_mut(target).limit_expiry(expires_at);
        }
        if self.current() {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
}
impl std::fmt::Debug for PeerAuthorityGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PeerAuthorityGuard(redacted)")
    }
}
fn device(c: &Connection, meta: &CredentialMetadata, d: &PeerDeviceClaim) -> Result<()> {
    let key = [
        &d.id,
        &meta.actor.identity_id,
        &meta.tenant_id,
        &d.kind,
        &d.platform,
    ]
    .map(|part| part.as_str());
    let valid: bool = crate::authority_facts::read(c, "device", &key, || {
        c.query_row_cached("SELECT EXISTS(SELECT 1 FROM devices WHERE id=?1 AND identity_id=?2 AND tenant_id=?3 AND kind=?4 AND platform=?5 AND revoked=0)", params![d.id,meta.actor.identity_id,meta.tenant_id,d.kind,d.platform],|r|r.get(0)).map_err(|_|Error::storage())
    })?;
    if valid {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}
fn read_validation(result: Result<Vec<AuthorityScope>>) -> Result<Vec<AuthorityScope>> {
    match result {
        Err(error)
            if matches!(
                error.code.as_str(),
                "invalid-request" | "invalid-cursor" | "resync-required"
            ) =>
        {
            Ok(vec![])
        }
        other => other,
    }
}
pub(crate) fn checked(
    store: &Store,
    c: &Connection,
    req: &PeerAuthorityRequest,
) -> Result<(CredentialMetadata, PeerSigningKey, Vec<AuthorityScope>, i64)> {
    let checked = checked_for_admission(store, c, req, false, None, false)?;
    Ok((
        checked.metadata,
        checked.key,
        checked.scopes,
        checked.expires_at,
    ))
}

struct Checked {
    credential_sources: credential_witness::Sources,
    metadata: CredentialMetadata,
    key: PeerSigningKey,
    scopes: Vec<AuthorityScope>,
    expires_at: i64,
    membership: Option<crate::runtime_membership::Generation>,
}

fn checked_for_admission(
    store: &Store,
    c: &Connection,
    req: &PeerAuthorityRequest,
    recover_due: bool,
    replacement: Option<runtime_replacement::Subject<'_>>,
    session_offer: bool,
) -> Result<Checked> {
    let mut membership = None;
    let mut credential_sources = credential_witness::Sources::default();
    if req.credentials.is_empty() || req.credentials.len() > 2 {
        return Err(Error::forbidden());
    }
    let mut result = None;
    let mut identity = None;
    let mut expires_at = i64::MAX;
    let mut scopes = vec![];
    for credential in &req.credentials {
        let meta = crate::peer_credentials::credential_metadata(c, credential)?;
        if identity.as_ref().is_some_and(|id| {
            id != &(
                meta.actor.identity_id.clone(),
                meta.tenant_id.clone(),
                meta.installation_id.clone(),
            )
        }) {
            return Err(Error::forbidden());
        }
        identity = Some((
            meta.actor.identity_id.clone(),
            meta.tenant_id.clone(),
            meta.installation_id.clone(),
        ));
        device(c, &meta, &req.device)?;
        let key = crate::peer_credentials::peer_signing_key(
            c,
            credential,
            &meta.tenant_id,
            &req.key_id,
            &req.algorithm,
        )?;
        if key.identity_id != meta.actor.identity_id || key.device_id != req.device.id {
            return Err(Error::forbidden());
        }
        if !["EdDSA", "ES256"].contains(&req.algorithm.as_str()) {
            return Err(Error::forbidden());
        }
        expires_at = expires_at.min(meta.actor.expires_at).min(key.expires_at);
        scopes = vec![AuthorityScope::identity(
            &meta.actor.identity_id,
            AuthorityMode::Read,
        )?];
        if credential_witness::controller(&req.command)
            || matches!(&req.command, PeerCommand::NativeConnectionOffer(_))
            || replacement
                .and_then(|r| r.original())
                .is_some_and(|r| r.target.is_some())
        {
            credential_sources.signed(&meta, req);
        }
        match &req.command {
            _ if replacement.is_some() => {
                let (extra, deadline, generation) = replacement
                    .ok_or_else(Error::forbidden)?
                    .peer(store, c, &meta, req, &mut credential_sources)?;
                membership = generation;
                scopes.extend(extra);
                expires_at = expires_at.min(deadline);
            }
            PeerCommand::Binding => (),
            PeerCommand::SessionParticipantFactRead {
                conversation_id,
                session_id,
                fact_id,
            } => {
                scopes.extend(crate::session_participant_lifecycle::scopes(
                    c,
                    &meta.actor,
                    conversation_id,
                    session_id,
                    fact_id,
                )?);
            }
            PeerCommand::SessionEndedRead {
                conversation_id,
                session_id,
            } => {
                scopes.extend(crate::session_terminal_lifecycle::scopes(
                    c,
                    &meta.actor,
                    conversation_id,
                    session_id,
                )?);
            }
            PeerCommand::SessionStartedRead {
                conversation_id,
                session_id,
            } => {
                scopes.extend(crate::session_lifecycle::scopes(
                    c,
                    &meta.actor,
                    conversation_id,
                    session_id,
                )?);
            }
            PeerCommand::SessionInvitationCancellationRead(source) => {
                scopes.extend(crate::session_invitations::cancellations::scopes(
                    store,
                    c,
                    &meta.actor,
                    source,
                )?);
            }
            PeerCommand::SessionInvitationRelayRead(source) => {
                scopes.extend(crate::session_invitations::relays::scopes(
                    store,
                    c,
                    &meta.actor,
                    source,
                )?);
            }
            PeerCommand::SessionInvitationRead(source) => {
                scopes.extend(crate::session_invitations::read_scopes(
                    store,
                    c,
                    &meta.actor,
                    source,
                )?);
            }
            PeerCommand::SessionInvitationDecision(claim) => {
                scopes.extend(crate::session_invitations::decisions::scopes(
                    store,
                    c,
                    &meta.actor,
                    claim,
                )?);
            }
            PeerCommand::NativeStream(intent) => {
                scopes.extend(native_streams::scopes_for_admission(
                    store,
                    c,
                    &meta.actor,
                    &req.device.id,
                    &req.key_id,
                    intent,
                    recover_due,
                )?);
            }
            PeerCommand::ReadReceipt(command) => {
                scopes.extend(read_receipts::scopes(c, &meta.actor, command)?)
            }
            PeerCommand::Snapshot {
                conversation_id,
                query,
            } => {
                scopes.extend(read_validation(crate::events::admission::snapshot_scopes(
                    c,
                    &meta.actor,
                    conversation_id,
                    query,
                    store,
                ))?);
            }
            PeerCommand::Subscription(command) => {
                if let Some(expected) = &command.actor_epoch {
                    let current = crate::audience::member(
                        c,
                        &meta.actor.identity_id,
                        &command.conversation_id,
                        true,
                    )?;
                    if expected != &(current.participant_id, current.membership_epoch) {
                        return Err(Error::forbidden());
                    }
                }
                if command.ceiling.as_ref().is_some_and(|expected| {
                    crate::events::scope(&meta.actor).as_ref() != Ok(expected)
                }) {
                    return Err(Error::forbidden());
                }
                scopes.extend(read_validation(crate::events::admission::event_scopes(
                    c,
                    &meta.actor,
                    &command.conversation_id,
                    &command.query,
                    store,
                ))?)
            }
            PeerCommand::NativeConnectionOffer(intent) if session_offer =>
            {
                let owner = store.require_runtime_owner()?;
                let (generation, required) =
                    owner.memberships.signed_offer_scope(&meta.actor, &meta.tenant_id, intent)?;
                membership = Some(generation);
                scopes.extend(required);
            }
            PeerCommand::NativeConnectionOffer(intent) => {
                scopes.push(AuthorityScope::connection(
                    &intent.connection_id,
                    AuthorityMode::Read,
                )?);
                // A replacement source may be an independently owned current
                // SIP route. This metadata only completes the signed interval;
                // the exact target/preparation and source still validate below.
                scopes.extend(store.telephone_scene_scopes(
                    c,
                    &intent.conversation_id,
                    &intent.session_id,
                )?);
                if let Some(context) = crate::connection_control::private_consultation::current(
                    store, c, intent, None,
                )? {
                    let exact:bool=c.query_row_cached("SELECT device_id=?2 FROM native_consultation_legs WHERE connection_id=?1", params![intent.connection_id,req.device.id],|r|r.get(0)).map_err(|_|Error::storage())?;
                    if !exact {
                        return Err(Error::forbidden());
                    }
                    expires_at = expires_at.min(context.expires_at);
                    scopes.extend(context.scopes);
                }
                let resources =
                    crate::connection_control::intent_resources(c, &meta.actor, intent)?;
                if resources.iter().any(|id| !meta.actor.permits_recipient(id)) {
                    return Err(Error::forbidden());
                }
                scopes.extend(crate::authority_admission::conversation_scopes(
                    c,
                    &intent.conversation_id,
                    AuthorityMode::Read,
                )?);
                // Dormant slot preparation uses a configured verified endpoint
                // and cannot change authorization. Existing media readers must
                // continue during the bounded endpoint confirmation exchange.
                scopes.push(AuthorityScope::identity(
                    &meta.actor.identity_id,
                    AuthorityMode::Read,
                )?);
                if recover_due {
                    scopes.extend(crate::transitions::native_offer_replay_scopes(
                        store,
                        c,
                        &meta.actor,
                        intent,
                    )?);
                }
            }
            PeerCommand::RecordReadyRead(intent) => {
                scopes.extend(crate::records::readiness::scopes(c, &meta.actor, intent)?);
                if let Some(until) = crate::records::readiness::expiry(c, intent)? {
                    expires_at = expires_at.min(until);
                }
            }
            PeerCommand::RecordFetch(intent) => {
                scopes.extend(crate::records::read::scopes(c, &meta.actor, intent)?);
            }
            PeerCommand::SessionControl(request) => {
                scopes.extend(crate::authority_admission::operation_scopes(
                    c,
                    &meta.actor,
                    &connect_protocol::Operation::SessionControl {
                        request: request.clone(),
                    },
                    store,
                )?)
            }
            PeerCommand::SessionDecision(request) => {
                scopes.extend(crate::authority_admission::operation_scopes(
                    c,
                    &meta.actor,
                    &connect_protocol::Operation::SessionDecision {
                        request: request.clone(),
                    },
                    store,
                )?)
            }
            PeerCommand::Membership(request) => {
                scopes.extend(crate::membership::control::scopes(c, &meta.actor, request)?)
            }
            PeerCommand::Conversation(command) => {
                scopes.extend(conversation_scopes(store, c, &meta.actor, command)?)
            }
            PeerCommand::Data {
                conversation_id,
                command,
            } => {
                meta.actor.require(command.scope())?;
                crate::conversations::authorized_conversation(c, &meta.actor, conversation_id)?;
                scopes.extend(crate::authority_admission::conversation_scopes(
                    c,
                    conversation_id,
                    AuthorityMode::Read,
                )?);
            }
            PeerCommand::Operation(claim) => {
                let source = if recover_due {
                    crate::transitions::peer_operation_scopes(store, c, &meta.actor, claim)?
                } else {
                    crate::transitions::operation_source_scopes(c, &meta.actor, claim, true)?
                };
                scopes.extend(source);
            }
            PeerCommand::Transition(command) => {
                scopes.extend(crate::transitions::transition_admission_scopes(
                    store,
                    c,
                    &meta.actor,
                    &command.with_expiry(1),
                )?)
            }
        }
        result = Some((meta, key));
    }
    let (meta, key) = result.ok_or_else(Error::forbidden)?;
    Ok(Checked {
        credential_sources,
        metadata: meta,
        key,
        scopes: AuthorityScope::merged(&scopes)?,
        expires_at,
        membership,
    })
}
impl Store {
    /// Bind the exact snapshot request and revalidate current credentials,
    /// devices and keys. The snapshot executor independently recomputes and
    /// checks projection scopes before and after reading in its one immediate
    /// transaction. For one credential those are exactly this actor's scopes;
    /// repeating full topology capture here adds no authority check. Multiple
    /// credentials still require each credential's snapshot admission below.
    pub(crate) fn require_peer_snapshot_source(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        cid: &str,
        query: &connect_protocol::events::SnapshotQuery,
    ) -> Result<()> {
        self.require_peer_source(c, proof, credential)?;
        if !matches!(&proof.request.command,PeerCommand::Snapshot{conversation_id,query:q} if conversation_id==cid && q==query)
        {
            return Err(Error::forbidden());
        }
        if proof.request.credentials.len() != 1 {
            let (_, _, scopes, _) = checked(self, c, &proof.request)?;
            if !self.authority_covers(&proof._scopes, &scopes) {
                return Err(crate::events::admission::changed());
            }
        }
        Ok(())
    }
    pub(crate) fn require_peer_subscription(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        command: &PeerSubscriptionCommand,
    ) -> Result<()> {
        self.require_peer_source(c, proof, credential)?;
        if !matches!(&proof.request.command,PeerCommand::Subscription(bound) if bound==command) {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(crate::events::admission::changed());
        }
        Ok(())
    }
    pub(crate) fn require_peer_authority(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        cid: &str,
        scope: &str,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        if !Arc::ptr_eq(&owner, &proof._owner)
            || !proof.current()
            || proof.request.credentials.last().map(String::as_str) != Some(credential)
            || !matches!(&proof.request.command,PeerCommand::Data {conversation_id, command} if conversation_id==cid && command.scope()==scope)
        {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn require_peer_source(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
    ) -> Result<()> {
        self.require_peer_binding(c, proof, credential).map(|_| ())
    }
    /// Use the credential that was rechecked under this proof. A caller
    /// cannot change a write address by editing its public metadata view.
    fn require_peer_binding(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
    ) -> Result<CredentialMetadata> {
        let owner = self.require_runtime_owner()?;
        if !Arc::ptr_eq(&owner, &proof._owner)
            || !proof.current()
            || proof.request.credentials.last().map(String::as_str) != Some(credential)
        {
            return Err(Error::forbidden());
        }
        let request = &proof.request;
        let binding = PeerAuthorityRequest {
            credentials: request.credentials.clone(),
            device: request.device.clone(),
            key_id: request.key_id.clone(),
            algorithm: request.algorithm.clone(),
            command: PeerCommand::Binding,
        };
        let (metadata, _, scopes, _) = checked(self, c, &binding)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(metadata)
    }
    pub(crate) fn require_peer_operation(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        action: &OperationAction,
    ) -> Result<()> {
        self.require_peer_source(c, proof, credential)?;
        let PeerCommand::Operation(claim) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if proof.replacement_record.is_some()
            || proof.offer_record.is_some()
            || &claim.action != action
        {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn require_peer_transition(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        command: &connect_protocol::transitions::TransitionCommand,
    ) -> Result<()> {
        self.require_peer_source(c, proof, credential)?;
        if proof.replacement_record.is_some()
            || proof.offer_record.is_some()
            || proof.membership.is_some()
            || !matches!(&proof.request.command, PeerCommand::Transition(bound) if bound == command)
        {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn require_peer_conversation(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        operation: &connect_protocol::Operation,
    ) -> Result<()> {
        self.require_peer_source(c, proof, credential)?;
        let PeerCommand::Conversation(command) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if &command.operation != operation {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn require_peer_control(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        operation: &connect_protocol::Operation,
    ) -> Result<()> {
        if let connect_protocol::Operation::ConnectionPrepare { request } = operation {
            self.require_peer_source(c, proof, credential)?;
            if !matches!(&proof.request.command,PeerCommand::NativeConnectionOffer(expected) if expected==&request.intent)
            {
                return Err(Error::forbidden());
            }
            let transport = request.intent.endpoint_transport()?;
            let endpoint:bool=c.query_row_cached("SELECT EXISTS(SELECT 1 FROM endpoints WHERE id=?1 AND identity_id=?2 AND device_id=?3 AND transport=?4 AND verification_state='verified')", params![request.endpoint_id,proof.metadata.actor.identity_id,proof.key.device_id,transport.as_str()],|r|r.get(0)).map_err(|_|Error::storage())?;
            if !endpoint {
                return Err(Error::forbidden());
            }
            let (_, _, scopes, _) = checked(self, c, &proof.request)?;
            if !self.authority_covers(&proof._scopes, &scopes) {
                return Err(Error::forbidden());
            }
            Ok(())
        } else if let connect_protocol::Operation::SessionControl { request } = operation {
            self.require_peer_source(c, proof, credential)?;
            if !matches!(&proof.request.command,PeerCommand::SessionControl(expected) if expected==request)
            {
                return Err(Error::forbidden());
            }
            let (_, _, scopes, _) = checked(self, c, &proof.request)?;
            if !self.authority_covers(&proof._scopes, &scopes) {
                return Err(Error::forbidden());
            }
            Ok(())
        } else if let connect_protocol::Operation::SessionDecision { request } = operation {
            self.require_peer_source(c, proof, credential)?;
            if !matches!(&proof.request.command,PeerCommand::SessionDecision(expected) if expected==request)
            {
                return Err(Error::forbidden());
            }
            let (_, _, scopes, _) = checked(self, c, &proof.request)?;
            if !self.authority_covers(&proof._scopes, &scopes) {
                return Err(Error::forbidden());
            }
            Ok(())
        } else if let connect_protocol::Operation::Membership { request } = operation {
            self.require_peer_source(c, proof, credential)?;
            if !matches!(&proof.request.command,PeerCommand::Membership(expected) if expected==request)
            {
                return Err(Error::forbidden());
            }
            let (_, _, scopes, _) = checked(self, c, &proof.request)?;
            if !self.authority_covers(&proof._scopes, &scopes) {
                return Err(Error::forbidden());
            }
            Ok(())
        } else if let PeerCommand::ReadReceipt(command) = &proof.request.command {
            if &command.operation() != operation {
                return Err(Error::forbidden());
            }
            self.require_peer_read_receipt(c, proof, credential, command)
        } else {
            self.require_peer_conversation(c, proof, credential, operation)
        }
    }
    pub fn execute_membership_with_peer(
        &self,
        credential: &str,
        request: connect_protocol::membership::MembershipRequest,
        peer: &PeerAuthorityGuard,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        let operation = connect_protocol::Operation::Membership {
            request: request.clone(),
        };
        self.execute_runtime_composed(
            credential,
            &operation,
            &crate::DiscoveryRuntime::default(),
            Some(Self::peer_scopes(peer)),
            Some(peer),
        )?;
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        self.require_peer_source(&tx, peer, credential)?;
        let actor = crate::identity::actor_from_connection(&tx, credential)?;
        let record =
            crate::transitions::current_control_record(&tx, &actor, &request.operation_id)?;
        self.require_peer_source(&tx, peer, credential)?;
        Ok(record)
    }
    pub(crate) fn peer_scopes(proof: &PeerAuthorityGuard) -> &Arc<AuthorityGuardSet> {
        &proof._scopes
    }
    /// Read-only identity/Device facts. A mapping alone is not an I/O grant.
    pub fn inspect_peer_device(
        &self,
        credential: &str,
        claim: &PeerDeviceClaim,
    ) -> Result<CredentialMetadata> {
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| {
            let meta = crate::peer_credentials::credential_metadata(tx, credential)?;
            device(tx, &meta, claim)?;
            Ok(meta)
        })
    }
    /// Current facts for negative lifetime hints, never a reusable permission.
    pub fn check_peer_authority(&self, request: &PeerAuthorityRequest) -> Result<()> {
        self.require_runtime_owner()?;
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| checked(self, tx, request).map(|_| ()))
    }
    /// Select the Session grant only at the production signed dispatcher.
    /// A private preparation or an adapter still using the ledger must retain
    /// its own independent checks through its original writer.
    pub fn admit_session_offer_peer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        if let PeerCommand::NativeConnectionOffer(intent) = &request.command {
            if connection_projection::Issuer::session_route(self, intent)? {
                return self.admit_peer_authority_scoped(request, wait, PeerAdmissionMode::SessionOffer);
            }
        }
        self.admit_peer_authority(request, wait)
    }

    pub fn admit_peer_authority(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        // Only the original replacement-media admission opts into the existing
        // bounded refusal-stage diagnostic. Clone the SAME wait/cancellation
        // owner: no deadline, permission, retry or acquisition behavior changes.
        let replacement_start = matches!(&request.command, PeerCommand::NativeConnectionOffer(intent)
            if intent.offer["replacement_preparation"]["profile"].as_str()
                == Some("connect-replacement-media-v1"));
        let observed_wait = replacement_start.then(|| wait.clone().observe_projection());
        self.admit_peer_authority_scoped(
            request,
            observed_wait.as_ref().unwrap_or(wait),
            PeerAdmissionMode::Read,
        )
    }
    pub(crate) fn admit_peer_authority_mode(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        mutation: bool,
    ) -> Result<PeerAuthorityGuard> {
        let mode = if mutation {
            PeerAdmissionMode::Write
        } else {
            PeerAdmissionMode::Read
        };
        self.admit_peer_authority_scoped(request, wait, mode)
    }
    pub(crate) fn admit_native_offer_preflight_refusal_authority(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        self.admit_peer_authority_scoped(
            request,
            wait,
            PeerAdmissionMode::NativeOfferPreflightRefusal,
        )
    }
    // These exact original replacement resource/readiness profiles reuse
    // current source/retained Reads. Ready does not acquire a resource-Begin
    // SQL permit; that separate constructor still accepts Allocate/Start only.
    // Explicit mutation callers keep their actual Write mode.
    fn admit_peer_authority_scoped(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        mode: PeerAdmissionMode,
    ) -> Result<PeerAuthorityGuard> {
        self.admit_peer_scoped(request, wait, mode, None)
    }
    fn admit_peer_scoped(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        mode: PeerAdmissionMode,
        replacement: Option<runtime_replacement::Subject<'_>>,
    ) -> Result<PeerAuthorityGuard> {
        let replacement_resource = replacement.is_none()
            && matches!(&request.command, PeerCommand::NativeConnectionOffer(intent)
            if matches!(intent.offer["replacement_preparation"]["profile"].as_str(),
                Some("connect-replacement-preparation-v1" | "connect-replacement-media-v1" | "connect-replacement-ready-v1" | "connect-replacement-public-video-ready-v1" | "connect-replacement-public-video-bridge-ready-v1")));
        #[cfg(feature = "test-support")]
        let observed_wait = self.peer_read_waits.wait(request, wait)?;
        #[cfg(feature = "test-support")]
        let wait = &observed_wait;
        let current = |c: &Connection| -> Result<_> {
            let Checked {
                credential_sources,
                metadata,
                key,
                mut scopes,
                expires_at,
                membership,
            } = checked_for_admission(
                self, c, request, true, replacement, matches!(mode, PeerAdmissionMode::SessionOffer),
            )?;
            if replacement_resource {
                let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
                    return Err(Error::forbidden());
                };
                let record = intent.offer["replacement_preparation"]["operation_record_id"]
                    .as_str()
                    .ok_or_else(Error::forbidden)?;
                let (cid, _, _) = self.native_replacement_bookkeeping_scopes(c, record)?;
                if !matches!(
                    intent.offer["replacement_preparation"]["profile"].as_str(),
                    Some(
                        "connect-replacement-preparation-v1"
                            | "connect-replacement-media-v1"
                            | "connect-replacement-ready-v1"
                            | "connect-replacement-public-video-ready-v1"
                            | "connect-replacement-public-video-bridge-ready-v1"
                    )
                ) || cid != intent.conversation_id
                {
                    return Err(Error::forbidden());
                }
                scopes.extend(self.native_replacement_resource_begin_scopes(c, record)?);
                if intent.offer["replacement_preparation"]["profile"]
                    == connect_protocol::webrtc_public_video_bridge::READY_PROFILE
                {
                    // This signed continuation records DecodedReady in the
                    // same transaction. Hold its exact journal Record Read
                    // alongside the original source/retained media Reads.
                    scopes.push(AuthorityScope::record(record, AuthorityMode::Read)?);
                }
                scopes = AuthorityScope::merged(&scopes)?;
            }
            match mode {
                PeerAdmissionMode::Read | PeerAdmissionMode::SessionOffer => {}
                PeerAdmissionMode::Write => {
                    scopes = scopes.iter().map(AuthorityScope::write_scope).collect();
                }
                PeerAdmissionMode::NativeOfferActivation => {
                    let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
                        return Err(Error::forbidden());
                    };
                    // Readiness mutates this Connection. Conversation membership
                    // and the other checked dependencies remain read-fenced.
                    scopes.extend(native_offer_activation_scopes(intent)?);
                }
                PeerAdmissionMode::NativeOfferPreflightRefusal => {
                    let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
                        return Err(Error::forbidden());
                    };
                    scopes.extend([
                        AuthorityScope::conversation(
                            &intent.conversation_id,
                            AuthorityMode::Write,
                        )?,
                        AuthorityScope::connection(&intent.connection_id, AuthorityMode::Write)?,
                    ]);
                }
            }
            Ok(Checked {
                credential_sources,
                metadata,
                key,
                scopes,
                expires_at,
                membership,
            })
        };
        let owner = self.require_runtime_owner()?;
        let bounded_read = match (&mode, &request.command) {
            _ if replacement.is_some() => Some("runtime-replacement"),
            (
                PeerAdmissionMode::NativeOfferPreflightRefusal,
                PeerCommand::NativeConnectionOffer(_),
            ) => Some("native-offer-preflight-refusal"),
            (PeerAdmissionMode::Read, PeerCommand::Binding) => Some("binding"),
            (
                PeerAdmissionMode::Read,
                PeerCommand::Operation(PeerOperationClaim {
                    action: OperationAction::Get { .. },
                    ..
                }),
            ) => Some("operation.get"),
            _ => None,
        };
        let read_sql = || {
            if replacement.is_some() {
                return crate::transitions::OperationSql::snapshot(self, Some(wait));
            }
            if let (
                Some("operation.get"),
                PeerCommand::Operation(crate::PeerOperationClaim {
                    action: OperationAction::Get { operation_id },
                    ..
                }),
                Some(credential),
            ) = (bounded_read, &request.command, request.credentials.last())
            {
                return crate::transitions::OperationSql::get_metadata(
                    self,
                    credential,
                    operation_id,
                    wait,
                );
            }
            self.try_connection_with_wait(wait)
                .map(crate::transitions::OperationSql::Command)
        };
        loop {
            wait.check()?;
            let guard = if let Some(command) = bounded_read {
                let scopes = observe_peer_read_admission(command, "initial-metadata-sql", || {
                    let c = read_sql()?;
                    current(&c).map(|admission| admission.scopes)
                })?;
                observe_peer_read_admission(command, "file-authority", || {
                    self.acquire_authority(&scopes, wait)
                })?
            } else {
                // Plan once to learn which fences to hold, then check once more
                // under them below. A plan that went stale in between retries.
                let scopes = {
                    let c = self.connection()?;
                    current(&c).map(|admission| admission.scopes)?
                };
                self.acquire_authority(&scopes, wait)?
            };
            let c = match bounded_read {
                Some(command) => {
                    observe_peer_read_admission(command, "final-metadata-sql", read_sql)?
                }
                None => crate::transitions::OperationSql::Command(self.connection()?),
            };
            // Every fact below belongs to one committed state.
            let admitted = crate::authority_facts::steady(&c, |tx| {
                self.require_runtime_owner()?;
                let Checked {
                    credential_sources,
                    metadata,
                    key,
                    scopes,
                    expires_at,
                    membership,
                } = match bounded_read {
                    Some(command) => observe_peer_read_admission(command, "exact-recheck", || {
                        let facts = current(tx)?;
                        wait.check()?;
                        Ok(facts)
                    })?,
                    None => current(tx)?,
                };
                if !self.authority_covers(&guard, &scopes) {
                    return Ok(None);
                }
                let creation_id = match &request.command {
                    PeerCommand::Conversation(PeerConversationCommand {
                        operation:
                            connect_protocol::Operation::Create {
                                request_id,
                                request: input,
                            },
                        candidate_cid: Some(candidate),
                    }) => Some(
                        crate::conversation_control::create_plan(
                            tx,
                            &metadata.actor,
                            request_id,
                            input,
                            candidate,
                            self,
                        )?
                        .0,
                    ),
                    _ => None,
                };
                if let PeerCommand::NativeConnectionOffer(intent) = &request.command {
                    // Unswitched adapters still own their public preparations.
                    // Test that namespace once, under the final Connection fence.
                    if replacement.is_none()
                        && connection_projection::Issuer::session_route(self, intent)?
                        && crate::connection_control::ledger_name_taken(tx, &intent.connection_id)?
                    {
                        return Err(Error::new("conflict", "Connection name is already reserved"));
                    }
                }
                let native_cid = match &request.command {
                    PeerCommand::NativeConnectionOffer(intent) => Some(&intent.conversation_id),
                    PeerCommand::NativeStream(intent) => Some(&intent.conversation_id),
                    _ => None,
                };
                let native_member = if let (Some(original), Some(_)) =
                    (replacement.and_then(|r| r.original()), native_cid)
                {
                    // The signed target proved this exact epoch above.
                    Some((original.participant.clone(), original.epoch))
                } else if let (Some(runtime_replacement::Subject::Control(origin)),Some(_)) = (replacement,native_cid) {
                    Some((origin.participant_id().to_owned(),origin.membership_epoch()))
                } else if let (Some(runtime_replacement::Subject::Offer(o)),Some(_)) = (replacement,native_cid) {
                    Some((o.participant.clone(),o.epoch))
                } else if let Some(cid) = native_cid {
                    let member =
                        crate::audience::member(tx, &metadata.actor.identity_id, cid, true)?;
                    Some((member.participant_id, member.membership_epoch))
                } else {
                    None
                };
                Ok(Some((
                    metadata,
                    key,
                    expires_at,
                    creation_id,
                    native_member,
                    membership,
                    credential_sources.pin(&owner, expires_at)?,
                )))
            })?;
            let Some((
                metadata,
                key,
                expires_at,
                creation_id,
                native_member,
                membership,
                credential_witness,
            )) = admitted
            else {
                drop(guard);
                continue;
            };
            let offer_record = match replacement {
                Some(runtime_replacement::Subject::Offer(o)) => Some(o.record.clone()),
                Some(runtime_replacement::Subject::Control(origin)) => Some(origin.offer_record_id().to_owned()),
                _ => None,
            };
            let control_audience=match replacement {
                Some(runtime_replacement::Subject::Offer(o)) if matches!(&request.command,PeerCommand::NativeStream(_)) =>
                    o.audience.as_ref().map(Arc::downgrade),
                _=>None,
            };
            let replacement = replacement.and_then(|r| r.original());
            let successor = connection_media::SignedSuccessor::capture(
                replacement,
                request,
                &metadata,
                &key,
                credential_witness.as_ref(),
                &owner,
                &guard,
            )?;
            let proof = PeerAuthorityGuard {
                offer_issuer: connection_projection::Issuer::capture(request, &metadata, &key),
                successor,
                credential_witness,
                membership,
                replacement_record: replacement.map(|r| r.record.clone()),
                offer_record,
                control_audience,
                native_member,
                _owner: owner,
                _scopes: guard,
                metadata,
                key,
                expires_at,
                request: request.clone(),
                creation_id,
            };
            if !proof.current() {
                return Err(Error::forbidden());
            }
            return Ok(proof);
        }
    }
}

fn observe_peer_read_admission<T>(
    command: &'static str,
    stage: &'static str,
    run: impl FnOnce() -> Result<T>,
) -> Result<T> {
    if !tracing::enabled!(target: "connect_store::peer_admission", tracing::Level::DEBUG) {
        return run();
    }
    static SAMPLES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    use std::sync::atomic::Ordering;
    let started = std::time::Instant::now();
    let result = run();
    let elapsed_us = started.elapsed().as_micros() as u64;
    if (elapsed_us >= 20_000 || result.is_err())
        && SAMPLES
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < 256).then_some(n + 1)
            })
            .is_ok()
    {
        let code = result
            .as_ref()
            .err()
            .map_or("ok", |error| error.code.as_str());
        tracing::debug!(target: "connect_store::peer_admission",
            command, stage, elapsed_us, code, "Peer read admission stage");
    }
    result
}

#[cfg(test)]
mod tests;

impl Store {
    pub fn peer_record_origin(
        &self,
        proof: &PeerAuthorityGuard,
        credential: &str,
    ) -> Result<crate::records::RecordViewOrigin> {
        let c = self.connection()?;
        self.require_peer_source(&c, proof, credential)?;
        let PeerCommand::RecordFetch(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let (meta, _, scopes, _) = checked(self, &c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        crate::records::read::origin(&c, &meta.actor, intent)
    }
    pub fn peer_record_sources(
        &self,
        proof: &PeerAuthorityGuard,
        credential: &str,
        binding: &crate::records::RecordViewBinding,
    ) -> Result<std::collections::BTreeSet<String>> {
        let c = self.connection()?;
        self.require_peer_source(&c, proof, credential)?;
        let PeerCommand::RecordFetch(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let (meta, _, scopes, _) = checked(self, &c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        crate::records::read::sources(&c, &meta.actor, intent, binding)
    }
}

impl Store {
    pub fn peer_record_policy(
        &self,
        proof: &PeerAuthorityGuard,
        credential: &str,
    ) -> Result<Option<crate::records::RecordPolicySnapshot>> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        self.require_peer_source(&tx, proof, credential)?;
        let PeerCommand::RecordFetch(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let (meta, _, scopes, _) = checked(self, &tx, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        crate::records::read::policy(&tx, &meta.actor, intent)
    }
}

pub(crate) use connection_media::ReplacementActivationInput;
