//! The live Session decides a consultation, its return and its handoff. The
//! Store records them. Every admission and every settlement of the three goes
//! through one commit, and that commit asks here first and answers afterwards.
//!
//! A Store without an installed owner has no live Session. It keeps deciding
//! from its own record alone.
use super::*;
use crate::runtime_membership::topology::Progress;
use std::sync::Arc;

/// One command that the live Session has to decide, or an outcome that the
/// journal now holds. `consultation` is the record of the consultation, for a
/// return and a handoff as well.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsultationTurn {
    pub consultation: String,
    /// The record of the command itself.
    pub record: String,
    pub conversation: String,
    pub session: String,
    /// The Session revision that this command was checked against.
    pub revision: u64,
    pub expires_at: i64,
    pub command: ConsultationCommand,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConsultationCommand {
    /// Public connection IDs of the agent and the held remote. The two people
    /// of the private talk are the agent and the consultant.
    Consult {
        agent: String,
        remote: String,
        private: Vec<String>,
    },
    Return,
    Handoff {
        from: String,
        to: String,
        /// Whether somebody has heard the consultant in private.
        heard: bool,
    },
}

/// What became of a command that the Session had decided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConsultationRecord {
    /// It is in the journal.
    Kept,
    /// It never reached the journal.
    Absent,
    /// Nobody can tell. The journal accepts nothing more until a restart.
    Uncertain,
}

/// Implemented by the host of the live Sessions. Both calls come from the
/// thread of the writer, so neither may wait or read the Store.
pub trait ConsultationOwner: Send + Sync {
    /// Decide and hold the people. An error refuses the command, and nothing
    /// is written. This is the last check before the commit: the rights and
    /// the capacity have passed in the same transaction.
    fn decide(&self, turn: &ConsultationTurn) -> Result<()>;
    /// The write that followed `decide` was answered.
    fn recorded(&self, turn: &ConsultationTurn, record: ConsultationRecord);
    /// The journal ended the command, or a phone that was being called for it
    /// will not join any more. The Session knows whether it already switched.
    fn ended(&self, turn: &ConsultationTurn, cancelled: bool);
    /// The credential that asked for this consultation, while the Session
    /// waits for `person` to answer it with their own device. `None` before and
    /// after that, and when the server reaches that person in another way. It
    /// does not say whom the consultation asks for. It reads only live state
    /// and never waits.
    fn invitation(&self, session: &str, consultation: &str, person: &str) -> Option<String>;
    /// The live telephone that a completed move put on the call under this
    /// public connection. `None` when there is no such line now: it was never
    /// one, its move is not recorded yet, or it has ended. It reads only live
    /// state and never waits. The Store proves every right of the line itself.
    fn moved_telephone(
        &self,
        _session: &str,
        _connection: &str,
    ) -> Result<Option<Arc<crate::InstalledTelephoneOrigin>>> {
        Ok(None)
    }
    /// Every such telephone of this Session, as `moved_telephone` gives one.
    fn moved_telephones(
        &self,
        _session: &str,
    ) -> Result<Vec<Arc<crate::InstalledTelephoneOrigin>>> {
        Ok(Vec::new())
    }
    /// A cancel was recorded for a consultation that may have asked the
    /// media engine already, so the record keeps waiting for that answer.
    /// Whoever still waits to ask can stop waiting.
    fn cancel_asked(&self, _turn: &ConsultationTurn) {}
}

impl Store {
    /// Installed once, before the host accepts a command.
    pub fn install_consultation_owner(&self, owner: Arc<dyn ConsultationOwner>) -> Result<()> {
        self.require_runtime_owner()?
            .consultation_owner
            .set(owner)
            .map_err(|_| Error::forbidden())
    }
}

pub(crate) enum Moment {
    Admitted,
    Ended { cancelled: bool },
    CancelAsked,
}

/// The Session's part in one commit of the control journal.
pub(crate) struct Decision {
    owner: Arc<dyn ConsultationOwner>,
    turn: ConsultationTurn,
    moment: Moment,
}

impl Decision {
    /// `None` when no live Session is concerned.
    pub(crate) fn of(
        c: &Connection,
        owner: &crate::InstallationOwnership,
        p: &Progress,
        a: &native_control::Admission,
        moment: Moment,
    ) -> Result<Option<Self>> {
        let Some(live) = owner.consultation_owner.get() else {
            return Ok(None);
        };
        let intent: serde_json::Value =
            serde_json::from_str(&a.intent).map_err(|_| Error::storage())?;
        let text = |v: &serde_json::Value| {
            v.as_str()
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
                .ok_or_else(Error::storage)
        };
        let wire = &intent["intent"];
        let (consultation, command) = match p.command.as_str() {
            "session.consult" => (
                p.record.clone(),
                ConsultationCommand::Consult {
                    agent: a.connection.clone().ok_or_else(Error::forbidden)?,
                    remote: text(&wire["retained_connid"])?,
                    private: wire["private_participants"]
                        .as_array()
                        .ok_or_else(Error::storage)?
                        .iter()
                        .map(text)
                        .collect::<Result<_>>()?,
                },
            ),
            "session.consult.return" => (
                text(&wire["consultation_record_id"])?,
                ConsultationCommand::Return,
            ),
            _ => {
                let named = &intent["payload_extensions"]["consultation_record_id"];
                let Ok(consultation) = text(named) else {
                    return Ok(None);
                };
                // Only a decision asks for it. What became of one needs no read.
                let heard = match moment {
                    Moment::Admitted => private_execution::standing::named(c, &consultation)?
                        .is_some_and(|standing| standing.heard),
                    Moment::Ended { .. } | Moment::CancelAsked => false,
                };
                (
                    consultation,
                    ConsultationCommand::Handoff {
                        from: text(&wire["source_participant"])?,
                        to: text(&wire["target_participant"])?,
                        heard,
                    },
                )
            }
        };
        let revision = match moment {
            Moment::Admitted => {
                crate::runtime_membership::adapters::live(c, &p.session)?
                    .session
                    .topology_revision
            }
            Moment::Ended { .. } | Moment::CancelAsked => a.expected,
        };
        Ok(Some(Self {
            owner: live.clone(),
            turn: ConsultationTurn {
                consultation,
                record: p.record.clone(),
                conversation: p.conversation.clone(),
                session: p.session.clone(),
                revision,
                expires_at: a.expires,
                command,
            },
            moment,
        }))
    }

    /// An ending only takes away. It is told once it is recorded, because a
    /// failed write has to leave the consultation as it was.
    pub(crate) fn decide(&self) -> Result<()> {
        match self.moment {
            Moment::Admitted => self.owner.decide(&self.turn),
            Moment::Ended { .. } | Moment::CancelAsked => Ok(()),
        }
    }

    pub(crate) fn kept(&self) {
        #[cfg(feature = "test-support")]
        self.untold_for_test();
        match self.moment {
            Moment::Admitted => self.owner.recorded(&self.turn, ConsultationRecord::Kept),
            Moment::Ended { cancelled } => self.owner.ended(&self.turn, cancelled),
            Moment::CancelAsked => self.owner.cancel_asked(&self.turn),
        }
    }

    /// The commit failed after the Session had decided. Another reader of the
    /// same file sees whether the entry is there.
    pub(crate) fn failed(&self, present: Result<bool>) {
        if matches!(self.moment, Moment::Admitted) {
            self.owner.recorded(
                &self.turn,
                match present {
                    Ok(false) => ConsultationRecord::Absent,
                    Ok(true) | Err(_) => ConsultationRecord::Uncertain,
                },
            );
        }
    }
}

/// Stop only the synchronous admission under test, after the real Session
/// decided and before its actual journal transaction is committed. No test
/// can publish a result or inject a Session report through this seam.
#[cfg(feature = "test-support")]
mod reservation_fixture {
    use super::*;
    use std::cell::Cell;

    type BeforeCommit = Box<dyn FnOnce(&str) -> bool>;
    type BeforeKept = Box<dyn FnOnce(&str)>;
    thread_local! {
        static BEFORE_COMMIT: Cell<Option<BeforeCommit>> = const { Cell::new(None) };
        static BEFORE_KEPT: Cell<Option<BeforeKept>> = const { Cell::new(None) };
    }

    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            BEFORE_COMMIT.take();
            BEFORE_KEPT.take();
        }
    }

    impl Store {
        /// The callback receives the reservation ID. Returning true rolls
        /// back this admission. The writer still has to prove absence.
        pub fn admit_consultation_with_reservation_for_test(
            &self,
            credential: &str,
            request: TransitionRequest,
            before_commit: impl FnOnce(&str) -> bool + 'static,
        ) -> Result<OperationRecord> {
            if !matches!(request.intent, TransitionIntent::Consult { .. }) {
                return Err(Error::forbidden());
            }
            assert!(BEFORE_COMMIT
                .replace(Some(Box::new(before_commit)))
                .is_none());
            let _reset = Reset;
            self.admit_transition(credential, request)
        }

        /// The callback receives the reservation ID after its COMMIT, when
        /// other writers are free again and the Session is still to be told.
        pub fn admit_consultation_untold_for_test(
            &self,
            credential: &str,
            request: TransitionRequest,
            before_kept: impl FnOnce(&str) + 'static,
        ) -> Result<OperationRecord> {
            if !matches!(request.intent, TransitionIntent::Consult { .. }) {
                return Err(Error::forbidden());
            }
            assert!(BEFORE_KEPT.replace(Some(Box::new(before_kept))).is_none());
            let _reset = Reset;
            self.admit_transition(credential, request)
        }
    }

    impl Decision {
        pub(super) fn untold_for_test(&self) {
            if matches!(self.moment, Moment::Admitted)
                && matches!(self.turn.command, ConsultationCommand::Consult { .. })
            {
                if let Some(hold) = BEFORE_KEPT.take() {
                    hold(&self.turn.record);
                }
            }
        }

        pub(crate) fn roll_back_reservation_for_test(&self) -> bool {
            matches!(self.moment, Moment::Admitted)
                && matches!(self.turn.command, ConsultationCommand::Consult { .. })
                && BEFORE_COMMIT.take().is_some_and(|f| f(&self.turn.record))
        }
    }
}
