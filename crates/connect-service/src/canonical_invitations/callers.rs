//! Transient caller correlations. Decisions are stored in the journal; a process
//! restart cannot preserve a physical caller, so replay registers a new one.
use super::*;
use rvoip_uctp::v2::{
    auth_dispatch::AuthorizedEnvelope, reachability::RouteHandle, Identifier, Scope,
};
use std::collections::{BTreeMap, BTreeSet};
#[derive(Clone)]
pub(crate) struct Caller {
    peer: Arc<rvoip_core::peer_admission::PeerAdmission>,
    owner: rvoip_auth_core::PrincipalOwnershipKey,
    request: String,
    operation: String,
    conversation: String,
    session: String,
}
impl Caller {
    pub(crate) fn capture(a: &AuthorizedEnvelope) -> Result<Self> {
        let e = a.envelope();
        if e.kind() != "session.invite" || e.scope(Scope::Reply).is_some() {
            return Err(Error::forbidden());
        }
        Ok(Self {
            peer: a.peer_admission().ok_or_else(Error::forbidden)?.clone(),
            owner: a.principal().ownership_key(),
            request: e.id().into(),
            operation: e
                .scope(Scope::Operation)
                .ok_or_else(Error::forbidden)?
                .into(),
            conversation: e
                .scope(Scope::Conversation)
                .ok_or_else(Error::forbidden)?
                .into(),
            session: e.scope(Scope::Session).ok_or_else(Error::forbidden)?.into(),
        })
    }
}
struct Registration {
    route: RouteHandle,
    request: String,
    operation: String,
    conversation: String,
    session: String,
    expires: tokio::time::Instant,
    attempted: BTreeSet<String>,
    /// Everybody whom this request invited.
    invited: Arc<[Source]>,
}
#[derive(Default)]
pub(crate) struct Callers {
    sources: BTreeMap<String, Vec<Registration>>,
}
impl Callers {
    fn prune(&mut self) {
        let now = tokio::time::Instant::now();
        self.sources.retain(|_, entries| {
            entries.retain(|e| e.expires > now && e.route.physical_is_live());
            !entries.is_empty()
        });
    }
    pub(crate) fn register(
        &mut self,
        registry: &ReachabilityRegistry,
        invited: &Arc<[Source]>,
        caller: &Caller,
        capacity: usize,
    ) -> Result<()> {
        self.prune();
        let source = invited.first().ok_or_else(Error::forbidden)?;
        if caller.owner.subject != source.offer.issuer.identity
            || caller.operation != source.offer.operation
            || caller.conversation != source.offer.conversation_id
            || caller.session != source.offer.session_id
        {
            return Err(Error::forbidden());
        }
        let identity =
            Identifier::try_from(caller.owner.subject.clone()).map_err(|_| Error::forbidden())?;
        let route = registry
            .routes_for(&caller.owner, &identity)
            .map_err(|_| Error::forbidden())?
            .into_iter()
            .find(|route| route.matches_peer(&caller.peer))
            .ok_or_else(Error::forbidden)?;
        let count: usize = self.sources.values().map(Vec::len).sum();
        let entries = self
            .sources
            .entry(source.invitation_id().into())
            .or_default();
        if let Some(old) = entries
            .iter_mut()
            .find(|e| e.route.same_physical_peer(&route))
        {
            if old.request == caller.request {
                return Ok(());
            }
            *old = Registration {
                route,
                request: caller.request.clone(),
                operation: caller.operation.clone(),
                conversation: caller.conversation.clone(),
                session: caller.session.clone(),
                expires: tokio::time::Instant::now() + Duration::from_secs(60),
                attempted: Default::default(),
                invited: invited.clone(),
            };
        } else {
            if count >= capacity.saturating_mul(16) || entries.len() >= 64 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Invitation caller capacity exceeded",
                ));
            }
            entries.push(Registration {
                route,
                request: caller.request.clone(),
                operation: caller.operation.clone(),
                conversation: caller.conversation.clone(),
                session: caller.session.clone(),
                expires: tokio::time::Instant::now() + Duration::from_secs(60),
                attempted: Default::default(),
                invited: invited.clone(),
            });
        }
        Ok(())
    }
    pub(crate) fn owns_cancellation(&mut self, a: &AuthorizedEnvelope) -> bool {
        self.prune();
        let e = a.envelope();
        let Some(peer) = a.peer_admission() else {
            return false;
        };
        self.sources.values().flatten().any(|entry| {
            e.scope(Scope::Reply) == Some(entry.request.as_str())
                && e.scope(Scope::Conversation) == Some(entry.conversation.as_str())
                && e.scope(Scope::Session) == Some(entry.session.as_str())
                && entry.route.same_physical_admission(peer)
        })
    }
    /// Decisions that some waiting request has not heard of yet.
    pub(crate) fn unheard(&mut self) -> Vec<Source> {
        self.prune();
        let mut found = BTreeMap::new();
        for entry in self.sources.values().flatten() {
            for source in entry.invited.iter() {
                let target = source.target_participant_id();
                if !entry.attempted.contains(target)
                    && matches!(source.resolved().as_deref(), Some(Resolution::Decided(_)))
                {
                    let key = (source.invitation_id().to_owned(), target.to_owned());
                    found.entry(key).or_insert_with(|| source.clone());
                }
            }
        }
        found.into_values().collect()
    }
    fn claim(&mut self, source: &Source) -> Vec<(RouteHandle, String, String)> {
        self.prune();
        let Some(entries) = self.sources.get_mut(source.invitation_id()) else {
            return vec![];
        };
        entries
            .iter_mut()
            .filter(|entry| entry.route.is_current())
            .filter_map(|entry| {
                entry
                    .attempted
                    .insert(source.target_participant_id().into())
                    .then(|| {
                        (
                            entry.route.clone(),
                            entry.request.clone(),
                            entry.operation.clone(),
                        )
                    })
            })
            .collect()
    }
}
impl crate::canonical_runtime::Runtime {
    /// Tell everyone who made this invitation how it was decided, wherever
    /// that happened: in an app, over HTTP or on a phone. Each request hears
    /// of each invited person once.
    pub(crate) async fn relay_session_decision(&self, source: &Source) -> Result<()> {
        let decided = source.resolved();
        let Some(Resolution::Decided(outcome)) = decided.as_deref() else {
            return Err(Error::forbidden());
        };
        let delivery = &self.membership_writer()?.delivery;
        let attempts = self
            .invitation_callers
            .lock()
            .map_err(|_| Error::storage())?
            .claim(source);
        for (route, reply_to, operation) in attempts {
            if self.stop.is_cancelled() {
                return Err(Error::forbidden());
            }
            let (kind, payload) = match outcome {
                Action::Accept { capabilities, .. } => (
                    "session.accept",
                    json!({"by":source.target.participant,"capabilities_answer":capabilities}),
                ),
                Action::Reject {
                    reason_code,
                    reason,
                    ..
                } => (
                    "session.reject",
                    json!({"by":source.target.participant,"reason_code":reason_code,"reason":reason}),
                ),
                _ => return Err(Error::forbidden()),
            };
            let envelope=Envelope::from_value(json!({"v":2,"type":kind,"id":format!("env_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"cid":source.offer.conversation_id,"sid":source.offer.session_id,"operation_id":operation,"in_reply_to":reply_to,"payload":payload})).map_err(|_|Error::storage())?;
            // One attempt per caller request/target. Uncertain notification IO
            // never retries a mutation; logical replay gets a new correlation.
            let _flight = delivery.flight(
                &source.offer.issuer.identity,
                &envelope,
                Visibility::Relay(source.clone()),
            )?;
            let _ = route
                .submit(
                    envelope,
                    tokio::time::Instant::now() + Duration::from_secs(2),
                )
                .await;
        }
        Ok(())
    }
}
