//! A private invitation is immutable. Every media use must still check the
//! current publication, including a cut or return observed before settlement.
use super::*;
use crate::runtime_membership::topology::attempts::occupancy::{self, Lookup};

pub(crate) fn invitation(c: &Connection, connection: &str) -> Result<Option<(String, Candidate)>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let state = writer.private_executions.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(state
        .links
        .issued_candidate(connection)
        .filter(|(_, leg)| leg.offer.is_some())
        .map(|(origin, leg)| (origin.id.clone(), leg.clone())))
}

/// Unscoped access cannot see private history. A committed registration
/// survives restoration and retirement. A pending reservation grants nothing.
pub(crate) fn requires_context(c: &Connection, session: &str) -> Result<Option<bool>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(writer) = owner.session_writer.get() else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    let registered = {
        let state = writer.private_executions.0.read().map_err(err)?;
        state.links.phones.has_session(session) || state.links.native_sessions.contains(session)
    };
    let private = registered
        || writer.sdp.preparations.private_session(session)?
        || writer.originals.routing.physical.private_session(session)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(Some(private))
}

/// The initializer needs only the kind of the original reservation. Never
/// copy the offer, lend an unrelated participant's link or infer a kind
/// from a live public connection. A discarded link remains registered.
pub(in crate::transitions) fn target_kind(
    c: &Connection,
    parent: &Parent,
    participant: &str,
    epoch: u64,
) -> Result<Option<String>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let state = writer.private_executions.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    if !owner.current() || parent.progress.command != "session.consult" {
        return Err(Error::forbidden());
    }
    let Some((origin, issued, leg)) = state.links.binding(&parent.progress.record) else {
        return Ok(None);
    };
    if *origin != control_origin(parent)
        || issued != parent.admission.runtime
        || Some(&leg.primary) != parent.admission.connection.as_ref()
        || leg.participant != participant
        || leg.epoch != epoch
    {
        return Err(Error::forbidden());
    }
    match (leg.offer.is_some(), leg.sip_policy.is_some()) {
        (true, false) => Ok(Some("native".into())),
        (false, true) => Ok(Some("sip".into())),
        _ => Err(Error::forbidden()),
    }
}

/// A missing candidate for a mounted parent is a negative match, never
/// permission to consult a different registration or its execution authority.
pub(crate) fn candidate_matches(
    c: &Connection,
    parent: &crate::NativeConsultationOrigin,
    connection: &str,
    sip: bool,
) -> Result<Option<bool>> {
    if native_control::admission(c, parent.record_id())?.is_none() {
        return Ok(None);
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let state = writer.private_executions.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(Some(state.links.binding(parent.record_id()).is_some_and(
        |(origin, issued, leg)| {
            !origin.restore
                && origin.id == parent.record_id()
                && origin.session == parent.request().session_id
                && origin.hash == parent.digest
                && issued == parent.runtime
                && leg.connection == connection
                && leg.credential == parent.credential
                && Some(&leg.primary) == parent.request().connection_id.as_ref()
                && leg.sip_policy.is_some() == sip
                && leg.offer.is_some() != sip
        },
    )))
}

/// Only the small set of fields needed for provider admission. Never
/// clone an unbounded SDP offer while checking participant authority.
pub(crate) struct ProviderBinding {
    pub session: String,
    pub connection: String,
    pub participant: String,
    pub epoch: u64,
    pub endpoint: String,
    pub audience: String,
    pub native: bool,
}

pub(crate) fn provider_binding(
    c: &Connection,
    record: &str,
    runtime: &str,
) -> Result<ProviderBinding> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let state = writer.private_executions.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let (origin, issued, leg) = state
        .links
        .binding(record)
        .ok_or_else(|| Error::new("not-ready", "A fresh private candidate must be registered"))?;
    if origin.restore || issued != runtime || origin.id != record {
        return Err(Error::forbidden());
    }
    Ok(ProviderBinding {
        session: origin.session.clone(),
        connection: leg.connection.clone(),
        participant: leg.participant.clone(),
        epoch: leg.epoch,
        endpoint: leg.endpoint.clone(),
        audience: leg.audience.clone(),
        native: leg.offer.is_some(),
    })
}

pub(crate) struct Registration {
    pub candidate: Candidate,
    pub digest: String,
    active: Option<Arc<Plan>>,
    applied: bool,
}

impl Registration {
    pub(crate) fn selected(&self) -> Option<String> {
        self.active
            .as_ref()
            .filter(|_| self.applied)
            .map(|plan| plan.selection.clone())
    }

    pub(crate) fn require_route(
        &self,
        c: &Connection,
        record: &str,
        attempt: &str,
        effect: &str,
        digest: &str,
        selection: &str,
        audience: &str,
    ) -> Result<()> {
        use connect_protocol::transitions::EffectState;
        let plan = self.active.as_ref().ok_or_else(Error::forbidden)?;
        let root = native_control::row(c, record, false)?.ok_or_else(Error::forbidden)?;
        let op = &root.record;
        if root.digest != self.digest
            || root.tombstoned
            || op.record_id != record
            || op.command_type != "session.consult"
            || !(matches!(
                op.state,
                OperationState::Preparing
                    | OperationState::Ready
                    | OperationState::Committing
                    | OperationState::Completed
            ) && !op.cancel_requested
                // The caller separately checks that a recorded switch stands.
                || self.applied && op.state != OperationState::Cancelled)
            || plan.attempt != attempt
            || plan.effect != effect
            || plan.digest != digest
            || plan.selection != selection
            || self.candidate.audience != audience
            || !op.effects.iter().any(|e| {
                e.id == effect
                    && e.provider == "native-consultation"
                    && e.attempt == 1
                    && e.submission_generation == 1
                    && matches!(e.state, EffectState::Submitting | EffectState::Confirmed)
            })
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

pub(crate) fn require_unconsumed(
    c: &Connection,
    session: &str,
    runtime: &str,
    record: &str,
) -> Result<()> {
    if consumed(c, session, runtime, record)? {
        return Err(Error::forbidden());
    }
    Ok(())
}

pub(crate) fn consumed(c: &Connection, session: &str, runtime: &str, record: &str) -> Result<bool> {
    Ok(match occupancy::consumed(c, runtime, session, record)? {
        Lookup::Mounted(value) => value,
        Lookup::Historical => c.query_row(
            "SELECT EXISTS(SELECT 1 FROM issued_native_handoffs n
              JOIN handoff_operations o ON o.record_id=n.operation_record_id
              JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id
              AND e.state='confirmed' WHERE n.applied_json IS NOT NULL
              AND json_extract(o.intent_json,'$.payload_extensions.consultation_record_id')=?1)",
            [record], |r| r.get(0)).map_err(err)?,
    })
}

fn checked_registration(
    state: &State,
    record: &str,
    runtime: &str,
) -> Result<(String, Registration)> {
    let (origin, issued, leg) = state.links.binding(record).ok_or_else(Error::forbidden)?;
    let attempt = state.attempt(record);
    if issued != runtime
        || origin.id != record
        || origin.restore
        || attempt.is_some_and(|a| a.origin != *origin || a.runtime != issued)
        || state.returned(record)
        || state.providers.get(record).is_some_and(|p| p.unavailable())
    {
        return Err(Error::forbidden());
    }
    Ok((
        origin.session.clone(),
        Registration {
            candidate: leg.clone(),
            digest: origin.hash.clone(),
            active: attempt
                .filter(|a| a.submitted())
                .and_then(|a| a.plan.clone()),
            applied: attempt.is_some_and(|a| a.applied.is_some()),
        },
    ))
}

/// The connection name alone selects the candidate. A supplied marker cannot
/// bypass a reservation, choose another original or borrow a SIP slot.
pub(crate) fn session_invitation(
    owner: &InstallationOwnership,
    runtime: &str,
    connection: &str,
) -> Result<Option<(String, Registration)>> {
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let (record, session, registration) = {
        let state = writer.private_executions.0.read().map_err(err)?;
        let Some((origin, _)) = state.links.issued_candidate(connection) else {
            return Ok(None);
        };
        if state.shut_off.contains(&origin.id) {
            return Err(Error::forbidden());
        }
        let (session, registration) = checked_registration(&state, &origin.id, runtime)?;
        if registration.candidate.connection != connection || registration.candidate.offer.is_none()
        {
            return Err(Error::forbidden());
        }
        (origin.id.clone(), session, registration)
    };
    occupancy::require_unconsumed(owner, runtime, &session, &record)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(Some((record, registration)))
}

pub(crate) fn registration(
    c: &Connection,
    record: &str,
    runtime: &str,
) -> Result<Option<Registration>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(writer) = owner.session_writer.get() else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let (session, registration) = {
        let state = writer.private_executions.0.read().map_err(err)?;
        if state.links.binding(record).is_none() {
            drop(state);
            if native_control::admission(c, record)?.is_some() {
                return Err(Error::forbidden());
            }
            return Ok(None);
        };
        checked_registration(&state, record, runtime)?
    };
    // Never hold the private execution lock when consulting the handoff owner.
    require_unconsumed(c, &session, runtime, record)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(Some(registration))
}

#[test]
fn mounted_private_floor_withdraws_on_observed_return_without_sql() {
    use crate::connection_control::private_consultation::{for_connection, Purpose};
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let mut c = store.connection().unwrap();
    let owner = crate::authority_facts::active_owner(&c).unwrap();
    let index = owner.private_executions.get().unwrap();
    let runtime = store.runtime_epoch();
    let origin = Origin {
        tenant: 1,
        actor: 2,
        room: 3,
        id: "root".into(),
        hash: "digest".into(),
        restore: false,
        session: "call".into(),
    };
    index.0.write().unwrap().links.publish(Arc::new(Step {
        origin: origin.clone(),
        runtime: runtime.into(),
        at: 1,
        link: Link::Candidate(Candidate {
            connection: "phone".into(),
            tenant: Some("tenant".into()),
            credential: "key".into(),
            primary: "main".into(),
            endpoint: "endpoint".into(),
            revision: 4,
            device: "phone".into(),
            participant: "callee".into(),
            epoch: 8,
            audience: json!([["host", "caller", 3], ["guest", "callee", 8]]).to_string(),
            offer: None,
            sip_policy: Some("{}".into()),
        }),
    }));
    let mut returning = Attempt {
        origin: Origin {
            id: "return".into(),
            restore: true,
            ..origin
        },
        version: 3,
        at: 3,
        credential: "key".into(),
        runtime: runtime.into(),
        expires: 50,
        target: Some(Arc::new(Target {
            source: "root".into(),
            context: "{}".into(),
            audience: "[]".into(),
        })),
        plan: None,
        remote: None,
        started: true,
        unchanged: false,
        handed_out: Default::default(),
        cut: Default::default(),
        uncertain: true,
        applied: None,
        decoded: false,
        failure: None,
        ended: None,
        events: vec![],
    };
    index
        .0
        .write()
        .unwrap()
        .publish(Arc::new(returning.clone()));
    thread_local! {static READS:std::cell::Cell<u32>=const{std::cell::Cell::new(0)};}
    c.trace(Some(|_| READS.set(READS.get() + 1)));
    READS.set(0);
    assert!(registration(&c, "root", "another-boot").is_err());
    let original = registration(&c, "root", runtime).unwrap().unwrap();
    assert!(original.selected().is_none());
    assert!(original
        .require_route(&c, "root", "attempt", "effect", "digest", "{}", "[]")
        .is_err());
    returning.applied = Some(Arc::new("{}".into()));
    let observed = Arc::new(returning);
    index.0.write().unwrap().staged = Some((std::thread::current().id(), observed.clone()));
    assert!(registration(&c, "root", runtime).is_err());
    index.0.write().unwrap().staged = None;
    assert!(registration(&c, "root", runtime).unwrap().is_some());
    index.0.write().unwrap().publish(observed);
    for purpose in [
        Purpose::Media,
        Purpose::InstalledMedia,
        Purpose::CurrentMedia,
        Purpose::Signal,
        Purpose::Presence,
    ] {
        let Err(e) = for_connection(&store, &c, "phone", purpose) else {
            panic!("a returned consultation retained its private grant");
        };
        assert_eq!(e.code, "forbidden");
    }
    c.trace(None);
    assert_eq!(READS.get(), 0);
}
