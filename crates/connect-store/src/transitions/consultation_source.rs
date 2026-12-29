//! Immutable consultation origin; every planning/control interval needs fresh authority.
use super::*;
use std::sync::Weak;
mod join;
mod target;
pub use join::RuntimeConsultationJoin;
pub(crate) use join::{admission_revision, effective_revision};
pub use target::NativeConsultationTarget;

/// Metadata only. It contains neither a bearer, an owned command nor a reader.
#[derive(Clone)]
pub struct NativeConsultationOrigin {
    pub(crate) owner: Weak<crate::InstallationOwnership>,
    pub(crate) record: String,
    pub(crate) credential: String,
    pub(crate) digest: String,
    pub(crate) request: TransitionRequest,
    pub(crate) runtime: String,
}
impl std::fmt::Debug for NativeConsultationOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeConsultationOrigin(redacted)")
    }
}
impl NativeConsultationOrigin {
    pub(crate) fn from_private_leg(
        store: &Store,
        c: &Connection,
        record: String,
        credential: String,
        digest: String,
        runtime: String,
    ) -> Result<(Self, Actor, Vec<crate::AuthorityScope>)> {
        let owner = store.require_runtime_owner()?;
        // This is an authorization input, never a public operation page.
        let row = rows::unlisted(c, &record)?;
        let origin = Self {
            request: rows::request(&row)?,
            owner: Arc::downgrade(&owner),
            record,
            credential,
            digest,
            runtime,
        };
        let (actor, scopes) = origin.require_row(store, c, None, &row)?;
        Ok((origin, actor, scopes))
    }
    pub fn record_id(&self) -> &str {
        &self.record
    }
    pub fn request(&self) -> &TransitionRequest {
        &self.request
    }
    pub(crate) fn require(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<(Actor, Vec<crate::AuthorityScope>)> {
        self.require_at(store, c, None)
    }

    fn require_at(
        &self,
        store: &Store,
        c: &Connection,
        join: Option<u64>,
    ) -> Result<(Actor, Vec<crate::AuthorityScope>)> {
        let row = rows::unlisted(c, &self.record)?;
        self.require_row(store, c, join, &row)
    }

    fn require_row(
        &self,
        store: &Store,
        c: &Connection,
        join: Option<u64>,
        row: &rows::Saved,
    ) -> Result<(Actor, Vec<crate::AuthorityScope>)> {
        let owner = store.require_runtime_owner()?;
        if self.runtime != store.runtime_epoch()
            || !self
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&owner, &p))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        let actor = actor_from_connection(c, &self.credential)?;
        actor.require("session.consult")?;
        if row.record.record_id != self.record
            || !matches!(
                row.record.state,
                OperationState::Accepted | OperationState::Preparing | OperationState::Ready
            )
            || row.digest != self.digest
            || rows::request(row)? != self.request
        {
            return Err(Error::forbidden());
        }
        authority::execution_at_revision(c, &actor, row, store, join)?;
        let mut scopes = vec![
            crate::AuthorityScope::identity(&actor.identity_id, crate::AuthorityMode::Read)?,
            crate::AuthorityScope::conversation(
                &self.request.conversation_id,
                crate::AuthorityMode::Read,
            )?,
        ];
        for identity in crate::transitions::handoff_control::identities(c, &self.record)? {
            scopes.push(crate::AuthorityScope::identity(
                &identity,
                crate::AuthorityMode::Read,
            )?);
        }
        Ok((actor, crate::AuthorityScope::merged(&scopes)?))
    }
}
/// For an installed original, the same physical evidence used at settlement
/// accounts for provider submission, a private attempt and its SIP child.
/// A pending allocation cannot be declared failed until cleanup is observed.
fn initialization_outstanding(c: &Connection, record: &str, mounted: bool) -> Result<bool> {
    if mounted {
        return Ok(private_execution::physical(c, record)?.is_some_and(|state| state.spent));
    }
    rows::unsettled(c, record)
}

/// The media attempt decides this original. A preparation that was stopped
/// before its switch leaves only the provider, whose owner then reports.
fn media_attempted(c: &Connection, row: &rows::Saved) -> Result<bool> {
    Ok((row.native_consultation || !row.record.effects.is_empty())
        && !(super::native_control::ending(c, &row.record.record_id)?
            && row.record.effects.iter().all(|effect| effect.attempt == 0)))
}

/// Who reports that an accepted consultation ended before its media attempt.
#[derive(Clone, Copy)]
enum Unstarted<'a> {
    /// The worker, which could not start it.
    Preflight,
    /// The installed Session lost a named party before switching.
    PartyGone(&'a native_control::Parent),
    /// The provider's owner, after it observed the provider's end.
    ProviderEnded,
    /// The provider's owner, at its cleanup limit without that observation.
    ProviderUnconfirmed,
}
impl Unstarted<'_> {
    /// Only the provider's owner may report for a preparation that was stopped
    /// before its switch. A worker leaves every begun attempt alone.
    fn attempted(self, c: &Connection, row: &rows::Saved) -> Result<bool> {
        match self {
            Self::Preflight | Self::PartyGone(_) => {
                Ok(row.native_consultation || !row.record.effects.is_empty())
            }
            Self::ProviderEnded | Self::ProviderUnconfirmed => media_attempted(c, row),
        }
    }
    fn source(self) -> &'static str {
        match self {
            Self::Preflight | Self::PartyGone(_) => "native-consultation",
            _ => "native-consultation-initialization",
        }
    }
}

/// What the live Session owner holds under the linked private Connection.
#[derive(Clone, Copy)]
struct HeldLeg<'a> {
    parent: Option<&'a str>,
    endpoint: &'a str,
    participant: &'a str,
    epoch: u64,
    identity: &'a str,
    withdrawn: bool,
}
impl HeldLeg<'_> {
    /// Only the leg that this consultation linked, for the member it admitted.
    fn is(
        &self,
        record: &str,
        endpoint: &str,
        member: (&str, u64),
        admitted: Option<(&str, u64)>,
    ) -> bool {
        self.parent == Some(record)
            && self.endpoint == endpoint
            && (self.participant, self.epoch) == member
            && admitted == Some((self.identity, self.epoch))
            && !self.withdrawn
    }
}

impl Store {
    /// Settle only an intention with no native audience attempt and no possible
    /// provider left outstanding. Actual provider termination must be captured
    /// first. Preserve requested cancellation; other initialization refusal is
    /// failed. A captured origin permits recording, never new IO.
    pub fn fail_native_consultation_initialization(
        &self,
        origin: &NativeConsultationOrigin,
        code: &str,
    ) -> Result<bool> {
        self.end_native_consultation_initialization(origin, code, Unstarted::ProviderEnded)
    }
    /// The provider's owner reached its cleanup limit without observing the
    /// provider's end. The original finishes unknown; a later close cannot
    /// change it. Returns false when nothing is left to settle.
    pub fn abandon_native_consultation_initialization(
        &self,
        origin: &NativeConsultationOrigin,
    ) -> Result<bool> {
        self.end_native_consultation_initialization(
            origin,
            "provider-end-unconfirmed",
            Unstarted::ProviderUnconfirmed,
        )
    }
    fn end_native_consultation_initialization(
        &self,
        origin: &NativeConsultationOrigin,
        code: &str,
        end: Unstarted<'_>,
    ) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        if origin.runtime != self.runtime_epoch()
            || !origin
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&p, &owner))
        {
            return Err(Error::forbidden());
        }
        self.settle_unstarted_consultation(
            &origin.record,
            |row| Ok(row.digest == origin.digest && rows::request(row)? == origin.request),
            code,
            end,
        )
    }
    /// The worker of an accepted original could not start it. The refusal names
    /// the original record and its exact command, never the caller's credential:
    /// that one may be the very reason, and recording needs no permission.
    pub fn fail_native_consultation_preflight(
        &self,
        record: &str,
        command: &TransitionCommand,
        code: &str,
    ) -> Result<bool> {
        let mut command = command.clone();
        command.normalize()?;
        self.settle_unstarted_consultation(
            record,
            |row| {
                let original = rows::request(row)?;
                Ok(row.record.command_type == "session.consult"
                    && original == command.with_expiry(original.expires_at))
            },
            code,
            Unstarted::Preflight,
        )
    }
    /// Carry the Session chart's pre-switch party loss. Only its installed
    /// owner can do this. This is for a background worker, never the writer's
    /// decision callback. The writer holds the control lock from before
    /// decide() through publication, so a loss while reserving observes either
    /// the committed original or its absence after rollback.
    pub fn settle_departed_consultation(
        &self,
        caller: &Arc<dyn crate::ConsultationOwner>,
        record: &str,
    ) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        if !owner.current()
            || !owner
                .consultation_owner
                .get()
                .is_some_and(|installed| Arc::ptr_eq(installed, caller))
        {
            return Err(Error::forbidden());
        }
        let Some(parent) = native_control::session_parent(&owner, record)? else {
            return Ok(false);
        };
        let original = &parent.progress;
        if original.record != record
            || original.command != "session.consult"
            || parent.admission.runtime != self.runtime_epoch()
            || original.state.terminal()
        {
            return Ok(false);
        }
        self.settle_unstarted_consultation(
            record,
            |row| {
                Ok(row.record.command_type == original.command
                    && row.record.record_id == original.record
                    && row.digest == original.original_digest
                    && owner.current())
            },
            "private-leg-ended",
            Unstarted::PartyGone(&parent),
        )
    }

    /// Never settles an original whose audience attempt, effect or provider may
    /// still act. Those keep their own evidence and recovery.
    fn settle_unstarted_consultation(
        &self,
        record: &str,
        original: impl Fn(&rows::Saved) -> Result<bool>,
        code: &str,
        end: Unstarted<'_>,
    ) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        if !owner.current()
            || code.is_empty()
            || code.len() > 64
            || !code
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(Error::forbidden());
        }
        let held = if let Unstarted::PartyGone(parent) = end {
            // The signed original already binds its issuer and room. Take
            // their writer once and recheck the actual row under that guard.
            let p = &parent.progress;
            self.acquire_authority(
                &admission::scopes(&p.issuer, Some(&p.conversation))?,
                &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
            )?
        } else {
            {
                let c = self.connection()?;
                let row = rows::by_record(&c, record)?;
                // These facts are monotonic; ordinary completed media must not
                // acquire a new Conversation writer merely to reject settlement.
                if row.record.state.terminal() || end.attempted(&c, &row)? {
                    return Ok(false);
                }
            }
            self.stable_authority(
                &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
                || {
                    let c = self.connection()?;
                    let row = rows::by_record(&c, record)?;
                    admission::scopes(&row.owner, row.record.conversation_id.as_deref())
                },
            )?
        };
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = if matches!(end, Unstarted::PartyGone(_)) {
            // Never search another journal for a missing Session original.
            native_control::row(&tx, record, false)?.ok_or_else(Error::forbidden)?
        } else {
            rows::by_record(&tx, record)?
        };
        if !self.authority_covers(
            &held,
            &admission::scopes(&row.owner, row.record.conversation_id.as_deref())?,
        ) || !original(&row)?
        {
            return Err(Error::forbidden());
        }
        let mounted = super::native_control::admission(&tx, record)?.is_some();
        if !mounted && matches!(end, Unstarted::PartyGone(_)) {
            return Err(Error::forbidden());
        }
        if row.record.state.terminal()
            || end.attempted(&tx, &row)?
            || initialization_outstanding(&tx, record, mounted)?
                != matches!(end, Unstarted::ProviderUnconfirmed)
        {
            return Ok(false);
        }
        if matches!(end, Unstarted::ProviderUnconfirmed) {
            let recorded = super::native_control::state(&owner, record)?;
            if !mounted || recorded == Some(OperationState::Unknown) {
                return Ok(false);
            }
            super::native_control::abandon(self, &tx, &row)?.commit(self, tx, || Ok(()))?;
            return Ok(true);
        }
        let (state, code) = if row.record.cancel_requested {
            (OperationState::Cancelled, "cancelled")
        } else {
            (OperationState::Failed, code)
        };
        if mounted {
            let pending = super::native_control::settle(
                self,
                &tx,
                &row,
                Some(serde_json::json!({"code":code,"source":end.source()})),
                None,
            )?;
            pending.commit(self, tx, || Ok(()))?;
            return Ok(true);
        }
        rows::change(&tx, &row, state, None, self)?;
        tx.execute(
            "UPDATE operations SET problem_json=?2 WHERE record_id=?1",
            params![
                record,
                serde_json::json!({"code":code,"source":end.source()}).to_string()
            ],
        )
        .map_err(|_| Error::storage())?;
        workers::invalidate(&tx, record)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(true)
    }
    /// A scheduling hint, never an IO permit or a replacement source grant.
    pub fn native_consultation_has_ready_leg(
        &self,
        credential: &str,
        record: &str,
    ) -> Result<bool> {
        let c = self.connection()?;
        let actor = actor_from_connection(&c, credential)?;
        actor.require("session.consult")?;
        let row = rows::by_record(&c, record)?;
        authority::read(&c, &actor, &row)?;
        if row.record.command_type != "session.consult" {
            return Ok(false);
        }
        if let Some(admission) = native_control::admission(&c, record)? {
            let runtime = self.runtime_epoch();
            if admission.runtime != runtime {
                return Ok(false);
            }
            let link = match private_execution::links::media::provider_binding(&c, record, runtime)
            {
                Ok(leg) => leg,
                Err(error) if error.code == "not-ready" => return Ok(false),
                Err(error) => return Err(error),
            };
            // A link is immutable and names exactly one private Connection.
            // Resolve only that transport. A public sibling cannot supply
            // the private answer or lend an unrelated native lifetime.
            let slot = if link.native {
                // A signed Session offer never installs a Store preparation.
                // Its live owner names the exact private parent.
                match crate::peer_authority::held_connection(&c, &link.session, &link.connection) {
                    Ok(Some(held)) => {
                        let port = held.origin();
                        let owner = self.require_runtime_owner()?;
                        return Ok(HeldLeg {
                            parent: held.private_parent()?,
                            endpoint: held.endpoint(),
                            participant: port.participant_id(),
                            epoch: port.membership_epoch(),
                            identity: held.identity()?,
                            withdrawn: crate::runtime_membership::topology::withdrawn(
                                &owner,
                                &link.connection,
                                port.generation(),
                            )?,
                        }
                        .is(
                            record,
                            &link.endpoint,
                            (&link.participant, link.epoch),
                            admission
                                .members
                                .get(&link.participant)
                                .map(|(identity, epoch)| (identity.as_str(), *epoch)),
                        ));
                    }
                    Ok(None) => {}
                    // Held, but not published or no longer live.
                    Err(error) if error.code == "forbidden" => return Ok(false),
                    Err(error) => return Err(error),
                }
                let Some(prepared) =
                    crate::connection_control::preparation::get(&c, &link.connection)?
                else {
                    return Ok(false);
                };
                native_command::issued_connection(&c, &prepared, runtime)?
            } else {
                // The SIP fold binds this reservation to one private child,
                // acceptance and connected call. Its Ready step checked the
                // root, private audio flag, runtime call ID and generation.
                let Some(phone) =
                    private_execution::sip::issued_connection(&c, &link.connection, runtime)?
                else {
                    return Ok(false);
                };
                phone
            };
            let owner = self.require_runtime_owner()?;
            return Ok(owner.current()
                && slot.retained
                && slot.runtime.as_deref() == Some(runtime)
                && matches!(slot.state.as_str(), "ready" | "active")
                && (link.native || slot.generation == 1)
                && slot.session == link.session
                && slot.endpoint == link.endpoint
                && slot.participant == link.participant
                && slot.epoch == link.epoch
                && slot.tenant == admission.tenant
                && admission
                    .members
                    .get(&slot.participant)
                    .is_some_and(|(identity, epoch)| {
                        identity == &slot.identity && *epoch == slot.epoch
                    }));
        }
        c.query_row(
            "SELECT EXISTS(SELECT 1 FROM consultation_candidate_bindings b
             JOIN current_native_connections v ON v.id=b.connection_id
             WHERE b.operation_record_id=?1 AND b.runtime_epoch=?2
             AND v.observed_runtime_id=?2 AND v.state IN ('ready','active')
             AND ((b.candidate_kind='native' AND EXISTS(
               SELECT 1 FROM current_native_lifetimes n WHERE n.connection_id=v.id
               AND n.generation=v.generation AND n.runtime_epoch=?2 AND n.retired=0))
             OR (b.candidate_kind='sip' AND v.generation=1 AND EXISTS(
               SELECT 1 FROM issued_initial_telephone_operations n
               JOIN private_execution_operations child ON child.record_id=n.operation_record_id AND child.connection_id=v.id AND child.state='completed' AND child.cancel_requested=0
               JOIN issued_private_external_effects observed ON observed.id=n.effect_id AND observed.state='confirmed'
               JOIN issued_initial_telephone_answers a ON a.operation_record_id=n.operation_record_id
               JOIN issued_initial_telephone_private_acceptances own ON own.operation_record_id=n.operation_record_id
               WHERE n.parent_kind='consultation' AND n.parent_record_id=b.operation_record_id
               AND n.attempt_runtime=?2 AND n.signaling_started=1
               AND a.accepted=1 AND a.acceptance_kind='private-connection' AND a.acceptance_record_id=n.operation_record_id
               AND a.connected_at IS NOT NULL AND a.retired_at IS NULL
               AND own.consultation_record_id=b.operation_record_id AND own.endpoint_id=b.endpoint_id
               AND own.participant_id=v.participant_id AND own.membership_epoch=v.membership_epoch
               AND json_extract(a.connected_json,'$.private_audio')=1
               AND json_extract(a.connected_json,'$.private_consultation_record_id')=b.operation_record_id
               AND json_extract(v.readiness_json,'$.private_audio')=1
               AND json_extract(v.readiness_json,'$.private_consultation_record_id')=b.operation_record_id
               AND json_extract(v.readiness_json,'$.runtime_connection_id')=n.runtime_connection_id
               AND json_extract(v.readiness_json,'$.call_id')=n.sip_call_id))))",
            params![record,self.runtime_epoch()], |r|r.get(0),
        ).map_err(|_|Error::storage())
    }
    /// Trusted coordinator composition after durable admission. The complete
    /// original command and current named grant must match; an operation ID or
    /// a copied result alone cannot manufacture this origin. Issuance performs
    /// no native action and owns no idle reader after return.
    pub fn native_consultation_origin(
        &self,
        credential: &str,
        mut command: TransitionCommand,
    ) -> Result<NativeConsultationOrigin> {
        command.normalize()?;
        if !matches!(command.intent, TransitionIntent::Consult { .. }) {
            return Err(Error::forbidden());
        }
        let _authority = self.transition_operation_authority(
            credential,
            &command.operation_id,
            &["session.consult"],
            None,
        )?;
        let c = self.connection()?;
        let actor = actor_from_connection(&c, credential)?;
        let row = rows::find(
            &c,
            &authority::tenant(&c, &actor)?,
            &actor.identity_id,
            &command.operation_id,
        )?
        .ok_or_else(Error::forbidden)?;
        let expiry = row.record.expires_at.ok_or_else(Error::forbidden)?;
        if row.record.cancel_requested
            || !(row.record.state == OperationState::Accepted
                || (row.record.state == OperationState::Preparing
                    && row.native_provider
                    && !row.native_consultation))
            || rows::request(&row)? != command.with_expiry(expiry)
        {
            return Err(Error::forbidden());
        }
        authority::execution(&c, &actor, &row, self)?;
        let owner = self.require_runtime_owner()?;
        let result = NativeConsultationOrigin {
            owner: Arc::downgrade(&owner),
            record: row.record.record_id.clone(),
            credential: credential.into(),
            digest: row.digest.clone(),
            request: rows::request(&row)?,
            runtime: self.runtime_epoch().into(),
        };
        result.require(self, &c)?;
        Ok(result)
    }
}

pub(crate) fn ready(store: &Store, c: &Connection, id: &str, state: &str) -> Result<bool> {
    authority::retained_ready(c, id, state, store)
}

#[cfg(test)]
mod held_leg_tests {
    use super::HeldLeg;

    #[test]
    fn a_held_private_leg_must_match_every_linked_fact() {
        let leg = HeldLeg {
            parent: Some("consult"),
            endpoint: "device",
            participant: "consultant",
            epoch: 3,
            identity: "human",
            withdrawn: false,
        };
        let is =
            |leg: HeldLeg<'_>| leg.is("consult", "device", ("consultant", 3), Some(("human", 3)));
        assert!(is(leg));
        for (name, other) in [
            (
                "another consultation",
                HeldLeg {
                    parent: Some("other"),
                    ..leg
                },
            ),
            (
                "a public connection",
                HeldLeg {
                    parent: None,
                    ..leg
                },
            ),
            (
                "another endpoint",
                HeldLeg {
                    endpoint: "sibling",
                    ..leg
                },
            ),
            (
                "another member",
                HeldLeg {
                    participant: "owner",
                    ..leg
                },
            ),
            ("a stale membership", HeldLeg { epoch: 2, ..leg }),
            (
                "another identity",
                HeldLeg {
                    identity: "robot",
                    ..leg
                },
            ),
            (
                "a withdrawn generation",
                HeldLeg {
                    withdrawn: true,
                    ..leg
                },
            ),
        ] {
            assert!(!is(other), "{name}");
        }
        assert!(!leg.is("consult", "device", ("consultant", 3), None));
        assert!(!leg.is("consult", "device", ("consultant", 3), Some(("human", 4))));
    }
}
