//! The live Session decides every consultation, its return and its handoff.
//! The Store asks here right before it commits one of these commands. The
//! workers say here what Core did, before they record it. What a decision
//! asks for comes back through [`LiveConsultations::carry`].
//!
//! `decide`, `recorded` and `ended` run on the writer's thread and under its
//! locks. They take one turn of the Session and never read the Store.
use super::*;
use crate::session_runtime::SessionRuntime;
use connect_session_runtime::{
    Command, Consult, ConsultationHandoff, ConsultationLeg as Leg, ConsultationReport as Report,
    ConsultationRequest, Effect, OriginalId, ParticipantId, RowRefusal, RuntimeError, Session,
    SessionConsultation as At, SessionEngagement, SessionKey, SlotRef,
};
use connect_store::{ConsultationCommand, ConsultationRecord, ConsultationTurn};

type LiveId = connect_session_runtime::ConnectionId;

/// One decision of the Session that somebody has to carry out.
pub(crate) struct Decided<'a> {
    pub slot: SlotRef,
    pub original: &'a OriginalId,
    /// The chart row that decided it.
    pub row: &'static str,
    pub effects: &'static [Command],
    /// Set when the Session newly asks for a shut-off or a restore. The answer
    /// names it, once.
    pub request: Option<ConsultationRequest>,
}

/// The way from the Session's decisions back to the server. Empty in a test
/// that runs the Session without a server.
#[derive(Default)]
pub(crate) struct LiveConsultations(Option<crate::back_reference::BackRef<Runtime>>);

impl LiveConsultations {
    pub(crate) fn of(runtime: &Arc<Runtime>) -> Self {
        Self(Some(Arc::downgrade(runtime).into()))
    }

    /// Runs on the media lane, so it only starts work.
    pub(crate) fn carry(&self, decided: Decided<'_>) {
        if let Some(runtime) = self.0.as_ref().and_then(|r| r.upgrade()) {
            runtime.carry_consultation(decided);
        }
    }
}

/// A consultant who has not answered yet has no private attachment to
/// lose. Their departure advances the membership epoch, so the chart
/// withdraws the invitation without waiting for its preparation deadline.
fn lost_before_switch(row: &str) -> bool {
    matches!(
        row,
        "ORCH-CONSULT/anyone-gone-reserving"
            | "ORCH-CONSULT/anyone-gone-preparing"
            | "ORCH-CONSULT/withdrawn-reserving"
            | "ORCH-CONSULT/withdrawn-preparing"
    )
}

fn refusal(refused: RowRefusal) -> Error {
    match refused {
        RowRefusal::GuardRejected("currentRevision") => {
            Error::new("conflict", "The Session changed since this command")
        }
        _ => Error::forbidden(),
    }
}

/// The tick of a wall time. The Store compares whole seconds, so the timer
/// must not come before the second has begun.
fn deadline(owner: &SessionRuntime, expires_at: i64) -> u64 {
    let left = expires_at.saturating_mul(1000) - chrono::Utc::now().timestamp_millis();
    owner.now() + u64::try_from(left).map_or(0, |left| left + 2)
}

/// Some Sessions learn their revision from the Store. This command was checked
/// against the newest one.
fn project(s: &mut Session, turn: &ConsultationTurn) -> Vec<Effect> {
    if s.has_membership_owner() {
        return Vec::new();
    }
    s.project_topology(&turn.conversation, turn.revision)
        .unwrap_or_default()
}

struct Owner {
    runtime: crate::back_reference::BackRef<Runtime>,
    installation: String,
}

impl Runtime {
    pub(crate) fn install_consultation_owner_of_store(self: &Arc<Self>) -> Result<()> {
        let store = &self.media.store;
        let owner: Arc<dyn connect_store::ConsultationOwner> = Arc::new(Owner {
            runtime: Arc::downgrade(self).into(),
            installation: store.installation_id()?,
        });
        self.consultation_owner
            .set(owner.clone())
            .map_err(|_| Error::forbidden())?;
        store.install_consultation_owner(owner)
    }

    fn live_session(&self) -> Result<Arc<SessionRuntime>> {
        self.media
            .session_owner
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
            .ok_or_else(Error::forbidden)
    }

    /// Where the person on this public connection is.
    fn consultation_leg(&self, owner: &SessionRuntime, session: &str, public: &str) -> Result<Leg> {
        if let Some(attached) = owner.attached(public) {
            return Ok(Leg::Attached(attached.runtime));
        }
        let calls = self.media.scene_sip_origins(session).map_err(denied)?;
        let call = calls
            .iter()
            .find(|call| call.connection_id() == public)
            .ok_or_else(Error::forbidden)?;
        call_leg(call)
    }

    /// Tell the Session what Core or the preparation did.
    pub(crate) fn report_consultation(
        &self,
        session: &str,
        consultation: &str,
        report: Report,
    ) -> Result<()> {
        let owner = self.live_session()?;
        let slot = owner
            .resolve(&self.consultation_session(session)?)
            .map_err(denied)?;
        report_to(&owner, slot, consultation, report)
    }

    /// The consultant's muted leg is ready and the record is reserved. Core
    /// may be asked only if the Session agrees.
    pub(super) fn consultation_prepared(
        &self,
        session: &str,
        consultation: &str,
        leg: Leg,
    ) -> Result<()> {
        let owner = self.live_session()?;
        let slot = owner
            .resolve(&self.consultation_session(session)?)
            .map_err(denied)?;
        let id = original(consultation)?;
        let connection = match &leg {
            Leg::Attached(connection) | Leg::Call { connection, .. } => connection.clone(),
        };
        owner
            .turn(slot, |s| {
                let generation = s.attachment(&connection).map_or(0, |a| a.generation);
                answer(s.report_consultation(&id, Report::Prepared { leg, generation }))
            })
            .map_err(denied)?
            .map_err(refusal)
    }

    /// Where the live Session has this consultation. `None` once it is over.
    pub(super) fn live_consultation(&self, session: &str, consultation: &str) -> Option<At> {
        let owner = self.live_session().ok()?;
        let slot = owner
            .resolve(&self.consultation_session(session).ok()?)
            .ok()?;
        let id = original(consultation).ok()?;
        owner.read(slot, |s| s.consultation(&id)).ok()?
    }

    /// Asked right before Core: the record may have come too late, or for
    /// people who changed since.
    pub(super) fn consultation_may_switch(&self, session: &str, consultation: &str) -> bool {
        let ask = || {
            let owner = self.live_session()?;
            let slot = owner
                .resolve(&self.consultation_session(session)?)
                .map_err(denied)?;
            let id = original(consultation)?;
            owner
                .turn(slot, |s| (s.consultation_may_switch(&id), Vec::new()))
                .map_err(denied)
        };
        ask().unwrap_or(false)
    }

    /// The state in which the live Session holds a consultation, and its three
    /// people: on hold, agent, consultant. `None` once it is over.
    #[cfg(feature = "test-support")]
    pub(crate) fn live_consultation_for_test(
        &self,
        session: &str,
        consultation: &str,
    ) -> Result<Option<(&'static str, [String; 3])>> {
        let owner = self.live_session()?;
        let slot = owner
            .resolve(&self.consultation_session(session)?)
            .map_err(denied)?;
        let id = original(consultation)?;
        owner
            .read(slot, |s| {
                let people = s.consultation_people(&id)?;
                Some((
                    s.consultation(&id)?.name(),
                    people.map(|p| p.as_str().into()),
                ))
            })
            .map_err(denied)
    }

    /// A telephone call is over: nothing of it is heard or said in Connect any
    /// more. A Session without an attachment for it learns this only here.
    pub(crate) fn consultation_call_ended(
        &self,
        source: &connect_store::InitialTelephoneSource,
        call: &rvoip_core::ids::ConnectionId,
    ) -> Result<()> {
        let session = &source.session_id;
        let person = &source.target.participant_id;
        // A finished move has put the person on another public device. The
        // consulted person's private device can't be moved.
        let now = if source.is_private_candidate() {
            None
        } else {
            let phones = self.media.scene_sip_origins(session).map_err(denied)?;
            let phone = phones
                .iter()
                .find(|o| o.participant_id() == person)
                .map(|o| o.runtime_connection_id().to_owned());
            phone.or_else(|| {
                let devices = self.media.scene_origins(session).ok()?;
                let device = devices.iter().find(|o| o.participant_id() == person)?;
                Some(device.runtime_connection_id().to_owned())
            })
        };
        let now = now.map(LiveId::new).transpose().map_err(denied)?;
        let call = LiveId::new(call.as_str()).map_err(denied)?;
        let owner = self.live_session()?;
        let slot = match owner.resolve(&self.consultation_session(session)?) {
            // Nobody has ever been in a consultation there.
            Err(RuntimeError::UnknownSession) => return Ok(()),
            known => known.map_err(denied)?,
        };
        owner
            .turn(slot, |s| {
                (s.consultation_call_ended(&call, now.as_ref()), Vec::new())
            })
            .map_err(denied)
    }

    fn consultation_session(&self, session: &str) -> Result<SessionKey> {
        let installation = self.media.store.installation_id()?;
        crate::session_runtime::session_key(Some(&installation), session)
            .ok_or_else(Error::forbidden)
    }

    fn carry_consultation(self: &Arc<Self>, decided: Decided<'_>) {
        tracing::debug!(target: "connect_service::canonical_consultation",
            original = %decided.original.as_str(), row = decided.row,
            asked = decided.request.is_some(), "The Session decided");
        let record = decided.original.as_str().to_owned();
        if !answering::keeps_open(decided.effects) {
            self.close_invitation(&record);
        }
        if settle_here(decided.effects) {
            // The original may still be committing. No invitation or caller
            // is required for the Session to record its own decision.
            self.settle_consultation_row(record, lost_before_switch(decided.row));
        }
        self.run_consultation_row(&decided);
    }

    fn settle_consultation_row(self: &Arc<Self>, record: String, party_gone: bool) {
        let runtime = self.clone();
        let Ok(mut work) = self.work.lock() else {
            return;
        };
        work.spawn(async move {
            let settled = retry_metadata(&runtime.media.store, &runtime.stop, || {
                let (store, record) = (runtime.media.store.clone(), record.clone());
                let owner = runtime.consultation_owner.get().cloned();
                store_call(move || {
                    if party_gone {
                        store.settle_departed_consultation(
                            owner.as_ref().ok_or_else(Error::forbidden)?,
                            &record,
                        )
                    } else {
                        store.settle_expired_consultation(&record)
                    }
                })
            })
            .await;
            if let Err(error) = settled {
                tracing::warn!(target: "connect_service::canonical_consultation",
                    original = %record, code = %error.code,
                    "The end of a consultation is not recorded yet");
            }
        });
    }
}

pub(super) fn call_leg(call: &connect_store::SipAudienceOrigin) -> Result<Leg> {
    if matches!(call, connect_store::SipAudienceOrigin::Installed(_)) {
        // The Session itself moved the call there, so it is attached.
        return Ok(Leg::Attached(
            LiveId::new(call.runtime_connection_id()).map_err(denied)?,
        ));
    }
    Ok(Leg::Call {
        connection: LiveId::new(call.runtime_connection_id()).map_err(denied)?,
        participant: ParticipantId::new(call.participant_id()).map_err(denied)?,
    })
}

pub(super) fn leg(origin: &ConsultationMediaOrigin) -> Result<Leg> {
    match origin {
        ConsultationMediaOrigin::Native(native) => Ok(Leg::Attached(
            LiveId::new(native.runtime_connection_id()).map_err(denied)?,
        )),
        ConsultationMediaOrigin::Sip(call) => call_leg(call),
    }
}

pub(crate) fn original(id: &str) -> Result<OriginalId> {
    OriginalId::new(id).map_err(denied)
}

type Answer = std::result::Result<(), RowRefusal>;

fn answer(done: std::result::Result<Vec<Effect>, RowRefusal>) -> (Answer, Vec<Effect>) {
    match done {
        Ok(effects) => (Ok(()), effects),
        Err(refused) => (Err(refused), Vec::new()),
    }
}

fn report_to(
    owner: &SessionRuntime,
    slot: SlotRef,
    consultation: &str,
    report: Report,
) -> Result<()> {
    let id = original(consultation)?;
    owner
        .turn(slot, |s| answer(s.report_consultation(&id, report)))
        .map_err(denied)?
        .map_err(refusal)
}

impl Owner {
    fn slot(&self, owner: &SessionRuntime, turn: &ConsultationTurn) -> Result<SlotRef> {
        let key = crate::session_runtime::session_key(Some(&self.installation), &turn.session)
            .ok_or_else(Error::forbidden)?;
        match owner.resolve(&key) {
            // Everyone in it is on the telephone.
            Err(RuntimeError::UnknownSession)
                if matches!(turn.command, ConsultationCommand::Consult { .. }) =>
            {
                owner.open(key.clone()).or_else(|_| owner.resolve(&key))
            }
            known => known,
        }
        .map_err(denied)
    }

    fn report(&self, turn: &ConsultationTurn, report: Report) -> Result<()> {
        let runtime = self.runtime.upgrade().ok_or_else(Error::forbidden)?;
        let owner = runtime.live_session()?;
        report_to(&owner, self.slot(&owner, turn)?, &turn.consultation, report)
    }

    fn note(&self, turn: &ConsultationTurn, report: Report) {
        if let Err(error) = self.report(turn, report) {
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %turn.record, code = %error.code,
                "The Session had already left this step");
        }
    }
}

impl connect_store::ConsultationOwner for Owner {
    fn decide(&self, turn: &ConsultationTurn) -> Result<()> {
        let runtime = self
            .runtime
            .upgrade()
            .filter(|r| !r.stop.is_cancelled())
            .ok_or_else(Error::forbidden)?;
        let owner = runtime.live_session()?;
        let slot = self.slot(&owner, turn)?;
        let id = original(&turn.consultation)?;
        let deadline = deadline(&owner, turn.expires_at);
        let decided = match &turn.command {
            ConsultationCommand::Consult {
                agent,
                remote,
                private,
            } => {
                let agent = runtime.consultation_leg(&owner, &turn.session, agent)?;
                let remote = runtime.consultation_leg(&owner, &turn.session, remote)?;
                owner.turn(slot, |s| {
                    let mut effects = project(s, turn);
                    let speaking = match &agent {
                        Leg::Attached(c) => s.attachment(c).map(|a| a.participant.clone()),
                        Leg::Call { participant, .. } => Some(participant.clone()),
                    };
                    // The other one of the two people in the private talk.
                    let consultant = speaking.and_then(|agent| {
                        let mut others = private.iter().filter(|p| *p != agent.as_str());
                        let one = others.next().filter(|_| others.next().is_none())?;
                        ParticipantId::new(one).ok()
                    });
                    let Some(consultant) = consultant else {
                        return (Err(RowRefusal::GuardRejected("privateScope")), effects);
                    };
                    let (done, more) = answer(s.begin_consultation(Consult {
                        original: id,
                        remote,
                        agent,
                        consultant,
                        revision: turn.revision,
                        deadline,
                        durable: true,
                        authorized: true,
                        capacity: true,
                    }));
                    effects.extend(more);
                    (done, effects)
                })
            }
            ConsultationCommand::Return => {
                let report = Report::Return {
                    original: original(&turn.record)?,
                    revision: turn.revision,
                    authorized: true,
                };
                owner.turn(slot, |s| {
                    let mut effects = project(s, turn);
                    let (done, more) = answer(s.report_consultation(&id, report));
                    effects.extend(more);
                    (done, effects)
                })
            }
            ConsultationCommand::Handoff { from, to, heard } => {
                let report = Report::Handoff(ConsultationHandoff {
                    original: original(&turn.record)?,
                    from: ParticipantId::new(from).map_err(denied)?,
                    to: ParticipantId::new(to).map_err(denied)?,
                    // The same transaction has checked that the Session is
                    // active, that the overlap is allowed and that it fits.
                    engagement: SessionEngagement::Active,
                    overlap: true,
                    capacity: true,
                    revision: turn.revision,
                    deadline,
                    durable: true,
                    authorized: true,
                    heard: *heard,
                });
                owner.turn(slot, |s| {
                    let mut effects = project(s, turn);
                    let (done, more) = answer(s.report_consultation(&id, report));
                    effects.extend(more);
                    (done, effects)
                })
            }
        };
        decided.map_err(denied)?.map_err(|refused| {
            tracing::debug!(target: "connect_service::canonical_consultation",
                original = %turn.record, ?refused, "The Session refused the command");
            refusal(refused)
        })
    }

    fn recorded(&self, turn: &ConsultationTurn, record: ConsultationRecord) {
        let report = match (&turn.command, record) {
            // Its deadline ends the waiting. No later answer exists, because
            // the journal takes nothing more until a restart.
            (_, ConsultationRecord::Uncertain) => return,
            (ConsultationCommand::Consult { .. }, ConsultationRecord::Kept) => Report::Reserved,
            (_, ConsultationRecord::Kept) => return,
            (ConsultationCommand::Consult { .. }, ConsultationRecord::Absent) => {
                Report::ReservationAbsent
            }
            (_, ConsultationRecord::Absent) => match self.not_applied(turn) {
                Ok(report) => report,
                Err(_) => return,
            },
        };
        self.note(turn, report);
    }

    fn cancel_asked(&self, turn: &ConsultationTurn) {
        if let (ConsultationCommand::Consult { .. }, Some(runtime)) =
            (&turn.command, self.runtime.upgrade())
        {
            runtime.switch_waits.cancel_asked(&turn.record);
        }
    }

    fn ended(&self, turn: &ConsultationTurn, cancelled: bool) {
        let report = match &turn.command {
            ConsultationCommand::Consult { .. } => {
                // Once Core may have been asked, only its answer counts.
                let waiting = || {
                    let runtime = self.runtime.upgrade()?;
                    let owner = runtime.live_session().ok()?;
                    let id = original(&turn.consultation).ok()?;
                    let slot = self.slot(&owner, turn).ok()?;
                    owner.read(slot, |s| s.consultation(&id)).ok()?
                };
                if !matches!(waiting(), Some(At::Reserving | At::Preparing)) {
                    return;
                }
                if cancelled {
                    Report::Cancel { authorized: true }
                } else {
                    Report::Refused
                }
            }
            _ => match self.not_applied(turn) {
                Ok(report) => report,
                Err(_) => return,
            },
        };
        self.note(turn, report);
    }

    fn invitation(&self, session: &str, consultation: &str, person: &str) -> Option<String> {
        self.runtime
            .upgrade()
            .filter(|r| !r.stop.is_cancelled())?
            .invitation_for(session, consultation, person)
    }

    fn moved_telephone(
        &self,
        session: &str,
        connection: &str,
    ) -> Result<Option<Arc<connect_store::InstalledTelephoneOrigin>>> {
        self.runtime
            .upgrade()
            .filter(|r| !r.stop.is_cancelled())
            .ok_or_else(Error::forbidden)?
            .moved_telephone(session, connection)
    }

    fn moved_telephones(
        &self,
        session: &str,
    ) -> Result<Vec<Arc<connect_store::InstalledTelephoneOrigin>>> {
        self.runtime
            .upgrade()
            .filter(|r| !r.stop.is_cancelled())
            .ok_or_else(Error::forbidden)?
            .moved_telephones_named(session, None)
    }
}

impl Runtime {
    /// The one published line under this name, as the Session has it now.
    fn moved_telephone(
        &self,
        session: &str,
        connection: &str,
    ) -> Result<Option<Arc<connect_store::InstalledTelephoneOrigin>>> {
        Ok(self
            .moved_telephones_named(session, Some(connection))?
            .pop())
    }

    fn moved_telephones_named(
        &self,
        session: &str,
        connection: Option<&str>,
    ) -> Result<Vec<Arc<connect_store::InstalledTelephoneOrigin>>> {
        let lines = self
            .live_session()?
            .published_telephones(session)?
            .into_iter()
            .filter(|line| connection.is_none_or(|id| line.target.connection_id == id))
            // It ended for good. Its entry goes when the end is recorded.
            .filter(|line| !line.line.ended().is_cancelled())
            .collect::<Vec<_>>();
        let names = lines
            .iter()
            .map(|line| line.target.connection_id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        // Right after a move a person can have two lines. Never pick one. It
        // passes, so the answer is the one that is worth asking again.
        if names.len() != lines.len() {
            return Err(Error::new(
                "authority-busy",
                "The telephone is being replaced",
            ));
        }
        lines
            .iter()
            .map(|line| {
                let route = line.line.route_reference().ok_or_else(Error::forbidden)?;
                let (_, account) = self.telephone_account(route)?;
                line.line.signal_origin(
                    &self.media.store,
                    &line.conversation,
                    &line.identity,
                    &line.target,
                    &account.route.credential_id,
                )
            })
            .collect()
    }

    /// Everybody on a phone in this Session, however the phone got there.
    pub(crate) fn scene_phones(
        &self,
        session: &str,
    ) -> Result<Vec<connect_store::SipAudienceOrigin>> {
        let mut phones = self.media.scene_sip_origins(session).map_err(denied)?;
        phones.extend(
            self.moved_telephones_named(session, None)?
                .into_iter()
                .map(connect_store::SipAudienceOrigin::Installed),
        );
        Ok(phones)
    }

    /// A consultant whom the server itself would call or start is not reached
    /// while somebody's call is on a telephone that they moved it to. Neither a
    /// talk with both kinds of telephone nor one between such a telephone and a
    /// hosted assistant is supported yet.
    pub(super) async fn require_answerable(
        &self,
        origin: &connect_store::NativeConsultationOrigin,
    ) -> Result<()> {
        let session = &origin.request().session_id;
        let moved = super::retry_metadata(&self.media.store, &self.stop, || {
            std::future::ready(self.moved_telephones_named(session, None))
        })
        .await?;
        if moved.is_empty() {
            return Ok(());
        }
        let target = super::retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let origin = origin.clone();
            super::store_call(move || store.native_consultation_target(&origin))
        })
        .await?;
        let started = target.kind == "ai" && self.consultation_initializer.get().is_some();
        let called = target.candidate_kind.as_deref() != Some("native")
            && self
                .initial_telephone_host
                .get()
                .and_then(crate::back_reference::BackRef::upgrade)
                .is_some_and(|host| host.calls(&target.identity_id));
        if started || called {
            return Err(Error::new(
                "native-consultation-not-applied",
                "Nobody is called or started for a private talk beside a telephone that a call moved to",
            ));
        }
        Ok(())
    }
}

impl Owner {
    /// A return or a handoff that never reached Core.
    fn not_applied(&self, turn: &ConsultationTurn) -> Result<Report> {
        let id = original(&turn.record)?;
        Ok(match turn.command {
            ConsultationCommand::Handoff { .. } => Report::HandoffUnpublished(id),
            _ => Report::ReturnRefused(id),
        })
    }
}

/// Seed 8. The public device is still attached when the invited consultant
/// leaves. Both sides of the admission commit need the unexpired original.
#[test]
fn leaving_before_answer_settles_the_withdrawn_original_once() {
    use connect_session_runtime::Permit;

    for (reserved, expected) in [
        (false, "ORCH-CONSULT/withdrawn-reserving"),
        (true, "ORCH-CONSULT/withdrawn-preparing"),
    ] {
        let mut session = Session::new(16);
        let participant = |name: &str| ParticipantId::new(name).unwrap();
        let connection = |name: &str| LiveId::new(name).unwrap();
        for name in ["remote", "agent", "consultant"] {
            let who = participant(name);
            let _ = session.permit_for_test(
                &who,
                Some(Permit {
                    epoch: 1,
                    may_send: true,
                    may_receive: true,
                }),
            );
            session.attach(connection(name), who).unwrap();
        }
        let id = original("unanswered").unwrap();
        let consultant = participant("consultant");
        let _ = session
            .begin_consultation(Consult {
                original: id.clone(),
                remote: Leg::Attached(connection("remote")),
                agent: Leg::Attached(connection("agent")),
                consultant: consultant.clone(),
                revision: session.topology_revision(),
                deadline: 100,
                durable: true,
                authorized: true,
                capacity: true,
            })
            .unwrap();
        if reserved {
            let _ = session.report_consultation(&id, Report::Reserved).unwrap();
        }
        assert!(session.consultations_changed().is_empty());
        let _ = session.permit_for_test(&consultant, None);
        let work = session.consultations_changed();
        let [Effect::Consultation {
            original,
            row,
            effects,
            ..
        }] = work.as_slice()
        else {
            panic!("expected one consultation decision")
        };
        assert_eq!(original, &id);
        assert_eq!(*row, expected);
        assert!(effects.contains(&Command::JournalSettleOriginal));
        assert!(lost_before_switch(row));
        assert!(session.consultations_changed().is_empty());
    }
    for other in [
        "ORCH-CONSULT/prepare-deadline-preparing",
        "ORCH-CONSULT/cancel-reserving",
        "ORCH-CONSULT/handoff-revoked-at-cut",
    ] {
        assert!(!lost_before_switch(other));
    }
}

/// The physical handoff owner settles a revoked publication. A refused
/// return still needs its original settled here even when it fences a party.
fn settle_here(effects: &[Command]) -> bool {
    use Command::{AuthorityFenceCandidate, JournalSettleOriginal, NotifyRemoteAlone};
    effects.contains(&JournalSettleOriginal)
        && !matches!(
            effects,
            [AuthorityFenceCandidate, JournalSettleOriginal]
                | [
                    AuthorityFenceCandidate,
                    JournalSettleOriginal,
                    NotifyRemoteAlone
                ]
        )
}

#[test]
fn a_refused_return_settles_here_but_a_fenced_publication_has_one_physical_owner() {
    use Command::{
        AdapterDiscardCandidate, AuthorityFenceCandidate, JournalSettleOriginal, NotifyRemoteAlone,
    };
    assert!(settle_here(&[
        JournalSettleOriginal,
        AuthorityFenceCandidate,
        AdapterDiscardCandidate
    ]));
    assert!(settle_here(&[JournalSettleOriginal]));
    assert!(!settle_here(&[
        AuthorityFenceCandidate,
        JournalSettleOriginal
    ]));
    assert!(!settle_here(&[
        AuthorityFenceCandidate,
        JournalSettleOriginal,
        NotifyRemoteAlone
    ]));
    assert!(!settle_here(&[
        AuthorityFenceCandidate,
        AdapterDiscardCandidate
    ]));
}
