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
pub(crate) use connection_media::legacy_connection_counts;
pub(crate) use connection_media::register_assistant_ready;
pub(crate) use connection_media::SessionOffers;
pub(crate) use connection_media::{
    appearance, connection_participant, held_by, held_connection, held_port_ended, held_port_live,
    held_port_took_part, hidden_preparation,
};
pub(crate) mod credential_witness;
mod held_credential;
mod telephone_route;
pub(crate) use connection_media::consultation_sip::SipSnapshot;
pub(crate) use connection_media::NativeInstalledHandoffSeal;
pub(crate) use connection_media::OwnerSealFacts;
pub(crate) use connection_media::{
    attach_credential_keys, attach_physical_bindings, handed_phone_pair, is_phone,
    moved_telephone_stays, same_origin, EstablishedSipPeer,
};
pub use connection_media::{
    AnsweredOffer, ControlSlot, NativeSessionOwner, NativeSessionReservation, PreparedControl,
    RuntimeCandidate, RuntimeCodecTarget, SessionLifetime, SessionOfferLease,
};
pub(crate) use connection_media::{NativeReplacementPacketFacts, SceneFacts};
pub use credential_witness::RuntimeCredentialWitness;
pub(crate) mod connection_projection;

enum PeerAdmissionMode {
    Read,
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
    MoveOrigin, RetainedOrigin, RuntimeConnectionCommand, RuntimeController,
    RuntimeControllerMembership, RuntimeEndRecord, RuntimeOffer, RuntimeOperationGuard,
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
    AssistantProviderMediaRoute, AssistantProviderRead, AssistantProviderRejected,
    AssistantProviderTiming, AssistantProviderUpdate, AssistantProviderUpdateApplied,
    AssistantProviderUpdateExport, AssistantProviderUpdateRejected, AssistantProviderUpdateStatus,
    ConsultationMediaOrigin, EstablishedRtpFootprint, EstablishedRtpFormat, HandoffSilenceEpoch,
    NativeAssistantContextRead, NativeCommittedSuccessorProjection, NativeConnectionFlowFact,
    NativeConnectionFlowObservation, NativeConnectionLifetimeSnapshot,
    NativeConnectionLifetimeStamp, NativeConsultationRead, NativeConsultationSelection,
    NativeCredentialRefreshApplied, NativeCredentialRefreshAttempt, NativeCredentialRefreshPlan,
    NativeCredentialRefreshTarget, NativeDataRead, NativeDataWriter, NativeEstablishedMedia,
    NativeEstablishedMediaFacts, NativeEstablishedReplacementPermit, NativeEstablishedRouteRequest,
    NativeHandoffRead, NativeHandoffSelection, NativeMediaOrigin, NativeMediaRead,
    NativeMediaSnapshot, NativeMediaSnapshotEpoch, NativeMediaSnapshotStamp,
    NativePrivateConsultationSeal, NativePrivateReplacement, NativeReconciliationRead,
    NativeReplacementActivation, NativeReplacementInstallationGuard,
    NativeReplacementInstallationObservation, NativeReplacementPacketProjection,
    NativeReplacementPreparationRead, NativeReplacementSelection, NativeReplacementSourceOrigin,
    NativeReplacementSourceRead, NativeReturnRead, NativeReturnSelection, NativeSessionCodecRead,
    NativeSignalRead, NativeVideoRestoreRead, PendingOfferActivation, PublicAudienceClosed,
    SessionRoleMediaRead, SipAudienceOrigin, SipAudienceRead,
};
pub use native_data::NativeDataProjection;
pub use native_streams::{NativeIceOrigin, NativeStreamProjection};
mod read_receipts;
pub use connection_projection::{OfferAudience, PeerConnectionProjection, PreparedOffer};
mod session_admission;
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
    RecordFetch(crate::records::RecordFetchIntent),
    SessionControl(connect_protocol::session_control::Request),
    /// The runtime determines the exact visible invitation or lifecycle
    /// projection. This proof only covers its currently bound participants.
    RuntimeSessionDelivery {
        conversation_id: String,
        identities: Vec<String>,
    },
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
/// A fresh command holds the exact registered physical origin. A receipt
/// is only a status read or continuation of its own reserved selection.
enum OfferAccess {
    SessionEnd(String),
    Fresh(Arc<crate::NativeMediaOrigin>),
    // Verified conflict only. No operation status, replay or media grant.
    Conflict,
    Receipt {
        record: String,
        audience: Option<std::sync::Weak<OfferAudience>>,
    },
}

pub struct PeerAuthorityGuard {
    session_admission: Option<Box<session_admission::Signed>>,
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
    controller_pair: Option<Box<RuntimeController>>,
    replacement_record: Option<String>,
    offer_access: Option<OfferAccess>,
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
        match self.offer_access.as_ref()? {
            OfferAccess::Fresh(origin) => Some(origin.offer_record_id()),
            OfferAccess::Conflict | OfferAccess::SessionEnd(_) => None,
            OfferAccess::Receipt { record, .. } => Some(record),
        }
    }
    pub fn session_end_record(&self) -> Option<&str> {
        match &self.offer_access {
            Some(OfferAccess::SessionEnd(record)) => Some(record),
            _ => None,
        }
    }
    pub fn rejected_session_control(&self) -> bool {
        matches!(self.offer_access, Some(OfferAccess::Conflict))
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
            && self.session_admission.as_ref().is_none_or(|s| s.current())
            && self
                .credential_witness
                .as_ref()
                .is_none_or(RuntimeCredentialWitness::current)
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
    /// Whether the readers of this admission also protect these facts.
    pub(crate) fn covers(&self, store: &Store, scopes: &[AuthorityScope]) -> bool {
        store.authority_covers(&self._scopes, scopes)
    }
}
impl std::fmt::Debug for PeerAuthorityGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PeerAuthorityGuard(redacted)")
    }
}

mod admission;
mod binding;
pub(crate) use admission::checked;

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
