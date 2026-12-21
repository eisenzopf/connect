//! One immutable SIP Call-ID is committed before the INVITE. A separate
//! device attempt authorizes the cut. Never treat dial custody as a cut.
use super::*;

const BAD: Error = Error::Invalid("inconsistent telephone movement evidence");

pub(super) fn disposition(state: OperationState) -> EffectState {
    match state {
        OperationState::Succeeded => EffectState::Confirmed,
        OperationState::Unknown => EffectState::Unknown,
        _ => EffectState::Failed,
    }
}

impl Original {
    pub(super) fn telephone(&self) -> bool {
        self.row
            .source
            .as_ref()
            .and_then(|s| s.replacement())
            .and_then(|r| r.transport)
            == Some(ReplacementTransport::Telephone)
    }

    pub(super) fn dial(&self) -> Option<EffectKey> {
        match &self.setup {
            Some(SetupState::Dial(key)) => Some(*key),
            _ => None,
        }
    }

    pub(super) fn device_signal(&self) -> Option<EffectKey> {
        self.active.filter(|key| Some(*key) != self.dial())
    }

    /// A cancelled or uncertain call can end before the cut. In that
    /// case the ordinary finish settles the single dial attempt directly.
    pub(super) fn dial_answer(
        &self,
        ledger: &Ledger,
        settlements: &mut HashMap<EffectKey, EffectState>,
        row: &OperationRecord,
    ) -> Result<Option<(Fact, Change)>> {
        let Some(key) = self.dial().filter(|_| self.device_signal().is_some()) else {
            return Ok(None);
        };
        let state = disposition(row.state);
        if settlements.remove(&key) != Some(state) {
            return Err(Error::Conflict("missing SIP dial settlement"));
        }
        let (seq, _) = ledger.attempts.get(&key).ok_or(BAD)?;
        let phase = answer_phase(self.seq, *seq, state);
        let fact = self.fact(row.updated_at, self.row.revision, phase)?;
        Ok(Some((fact, Change::DialAnswer { state })))
    }

    pub(super) fn observe_dial_answer(
        &self,
        ledger: &Ledger,
        f: &Fact,
        state: EffectState,
    ) -> Result<(i64, EffectRecord)> {
        let dial = self.dial().ok_or(BAD)?;
        let (seq, mut record) = ledger.attempts.get(&dial).cloned().ok_or(BAD)?;
        if self.device_signal().is_none()
            || !f.deliveries.is_empty()
            || record.op != self.row.op
            || record.provider != Provider::SipReplace
            || record.state != EffectState::Submitting
            || state == EffectState::Submitting
            || f.phase != answer_phase(self.seq, seq, state)
        {
            return Err(BAD);
        }
        record.state = state;
        record.settled_at = (state != EffectState::Unknown).then_some(f.occurred_ms);
        Ok((seq, record))
    }
}

fn answer_phase(original_seq: i64, attempt_seq: i64, state: EffectState) -> Phase {
    if state == EffectState::Unknown {
        Phase::Unknown {
            original_seq,
            attempt_seq,
        }
    } else {
        Phase::Settlement {
            original_seq,
            attempt_seq,
            terminal: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opened() -> (Ledger, Fact) {
        let mut ledger = Ledger::default();
        let mut f = Fact {
            tenant_k: 1,
            actor_k: 2,
            conversation_k: Some(9),
            session_k: Some(session_address(1, 9, "call")),
            subject_kind: SUBJECT_MOVEMENT,
            subject_k: 1,
            revision: Some(1),
            occurred_ms: 1000,
            body: vec![],
            deliveries: vec![],
            phase: Phase::Admission {
                mutation_id: "move".into(),
                digest: [1; 32],
            },
        };
        ledger
            .apply(
                1,
                &f,
                Change::Admit {
                    owner_epoch: 1,
                    reserve: 1,
                    expires_at: None,
                    conversation: "room".into(),
                    session: "call".into(),
                    expected_revision: Some(1),
                    authority: Box::new(ReplacementAuthority {
                        private_consultation: None,
                        transport: Some(ReplacementTransport::Telephone),
                        actor_participant_id: "member".into(),
                        actor_epoch: 9,
                        initiator_identity: "owner".into(),
                        retained_identity: "peer".into(),
                        source_connection_id: "old".into(),
                        retained_connection_id: "retained".into(),
                        candidate_connection_id: None,
                        video: None,
                    }),
                },
                &[0; 16],
            )
            .unwrap();
        f.phase = Phase::Attempt { original_seq: 1 };
        f.revision = Some(2);
        (ledger, f)
    }

    fn dial(id: &str) -> Change {
        Change::Dial {
            effect: 5,
            call_id: id.into(),
        }
    }

    fn finish(state: OperationState) -> Change {
        let status = if state == OperationState::Succeeded {
            "completed"
        } else {
            "unknown"
        };
        Change::Finish {
            state,
            code: None,
            payload: (state == OperationState::Succeeded).then(|| vec![1]),
            projection: Box::new(Projection {
                event_id: "rt-record-3-0".into(),
                kind: "operation_updated".into(),
                recipient: "owner".into(),
                participant: "member".into(),
                conversation_id: "room".into(),
                revision: 3,
                epoch: 9,
                data_json: serde_json::json!({
                    "runtime_operation":true, "record_id":"record", "operation_id":"move",
                    "command_type":"connection.replace","state":status, "session_id":"call",
                    "connection_id":"old","replacement_subjects":["owner","peer"]
                })
                .to_string(),
            }),
        }
    }

    fn answer(f: &Fact, attempt_seq: i64, state: OperationState) -> Fact {
        let mut result = f.clone();
        result.phase = if state == OperationState::Unknown {
            Phase::Unknown {
                original_seq: 1,
                attempt_seq,
            }
        } else {
            Phase::Settlement {
                original_seq: 1,
                attempt_seq,
                terminal: true,
            }
        };
        result.revision = Some(3);
        result.deliveries.push(Delivery {
            recipient_k: 2,
            membership_epoch: Some(9),
            projection: 1,
        });
        result
    }

    #[test]
    fn telephone_needs_a_dial_then_one_cut_and_both_correlated_answers() {
        let (mut ledger, mut fact) = opened();
        let install = &[0; 16];
        let success = OperationState::Succeeded;
        assert!(ledger
            .apply(2, &fact, Change::Issue { effect: 6 }, install)
            .is_err());
        assert!(ledger.apply(2, &fact, dial(""), install).is_err());
        ledger.apply(2, &fact, dial("one@phone"), install).unwrap();
        let attempt = ledger.effect(EffectKey(5)).unwrap();
        assert_eq!(attempt.provider_ref.as_deref(), Some("one@phone"));
        assert_eq!(attempt.provider, Provider::SipReplace);
        assert!(ledger
            .apply(
                3,
                &fact,
                Change::Dial {
                    effect: 7,
                    call_id: "two@phone".into()
                },
                install
            )
            .is_err());
        assert!(ledger
            .apply(3, &answer(&fact, 2, success), finish(success), install)
            .is_err());
        ledger
            .apply(3, &fact, Change::Issue { effect: 6 }, install)
            .unwrap();
        assert!(ledger
            .apply(4, &fact, Change::Issue { effect: 7 }, install)
            .is_err());
        let terminal = answer(&fact, 3, success);
        assert!(ledger
            .apply(4, &terminal, finish(success), install)
            .is_err());
        let closed = || Change::DialAnswer {
            state: EffectState::Confirmed,
        };
        fact.phase = answer_phase(1, 3, EffectState::Confirmed);
        assert!(ledger.apply(4, &fact, closed(), install).is_err());
        fact.phase = answer_phase(1, 2, EffectState::Confirmed);
        let prior = ledger.apply(4, &fact, closed(), install).unwrap();
        assert!(ledger
            .apply(6, &terminal, finish(success), install)
            .is_err());
        assert!(ledger
            .apply(
                5,
                &answer(&fact, 3, OperationState::Unknown),
                finish(OperationState::Unknown),
                install
            )
            .is_err());
        ledger.undo(prior);
        assert_eq!(ledger.unfinished_effects().count(), 2);
        ledger.apply(4, &fact, closed(), install).unwrap();
        ledger
            .apply(5, &terminal, finish(success), install)
            .unwrap();
        for key in [EffectKey(5), EffectKey(6)] {
            assert_eq!(ledger.effect(key).unwrap().state, EffectState::Confirmed);
        }
        assert_eq!(ledger.unfinished_effects().count(), 0);
    }

    #[test]
    fn telephone_recovery_preserves_every_unknown_effect_without_redial() {
        for cut in [false, true] {
            let (mut ledger, mut f) = opened();
            let install = &[0; 16];
            ledger.apply(2, &f, dial("one@phone"), install).unwrap();
            if cut {
                ledger
                    .apply(3, &f, Change::Issue { effect: 6 }, install)
                    .unwrap();
                f.phase = answer_phase(1, 2, EffectState::Unknown);
                ledger
                    .apply(
                        4,
                        &f,
                        Change::DialAnswer {
                            state: EffectState::Unknown,
                        },
                        install,
                    )
                    .unwrap();
            }
            let final_fact = answer(&f, if cut { 3 } else { 2 }, OperationState::Unknown);
            ledger
                .apply(
                    if cut { 5 } else { 3 },
                    &final_fact,
                    finish(OperationState::Unknown),
                    install,
                )
                .unwrap();
            let pending = ledger.unfinished_effects().collect::<Vec<_>>();
            assert_eq!(pending.len(), 1 + usize::from(cut));
            assert!(pending
                .iter()
                .all(|e| e.state == EffectState::Unknown && e.settled_at.is_none()));
            assert_eq!(
                ledger.effect(EffectKey(5)).unwrap().provider_ref.as_deref(),
                Some("one@phone")
            );
            f.phase = Phase::Attempt { original_seq: 1 };
            assert!(ledger
                .apply(
                    6,
                    &f,
                    Change::Dial {
                        effect: 7,
                        call_id: "two@phone".into()
                    },
                    install
                )
                .is_err());
        }
    }
}
