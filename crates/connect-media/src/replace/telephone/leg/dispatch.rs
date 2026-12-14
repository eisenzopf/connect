//! Exactly one dispatch follows the corresponding durable begin.
use super::*;

impl Leg {
    /// Consume only the matching write result. A cut also requires the
    /// original attempt issued by the Session owner.
    pub fn recorded(
        &mut self,
        begun: &Begun,
        recorded: bool,
    ) -> Result<(Dispatch, Option<Progress>), Refusal> {
        if self.pending.as_ref() != Some(begun) {
            return Err(Refusal::Forbidden);
        }
        match begun {
            Begun::Dial { call_id, .. } => {
                self.pending = None;
                if recorded && self.ending.is_none() && !self.finished {
                    self.invited = true;
                    return Ok((
                        Dispatch::Invite {
                            call_id: call_id.clone(),
                        },
                        None,
                    ));
                }
                // A cancellation can win before the write completes.
                // No INVITE has left, so no dialog needs tearing down.
                let ending = self.ending.unwrap_or(Ending {
                    stage: Stage::Submission,
                    finish: EndAs::Failed(FinishProblem::Uncertain),
                });
                if let Some(s @ Status::Begun) = self.steps.get_mut(&Stage::Submission) {
                    *s = Status::Uncertain;
                }
                self.ending = Some(ending);
                self.abandoned = true;
                if !self.finished {
                    self.finish(ending.finish());
                }
                Ok((
                    Dispatch::Nothing,
                    Some(Progress::TelephoneUncertain {
                        stage: Stage::Submission,
                    }),
                ))
            }
            Begun::Cut { .. } => {
                if self.status(Stage::Commit) != Some(Status::Begun)
                    || self.finished
                    || self.ending.is_some()
                    || self.cut.attempt.is_none()
                {
                    return Err(Refusal::Forbidden);
                }
                self.pending = None;
                if recorded {
                    self.cut_dispatched = true;
                    return Ok((Dispatch::Cut, None));
                }
                self.settle(Stage::Commit, Status::Uncertain)?;
                self.ending = Some(Ending {
                    stage: Stage::Commit,
                    finish: EndAs::Failed(FinishProblem::NotPublished),
                });
                Ok((Dispatch::Nothing, Some(self.abandon()?)))
            }
        }
    }

    /// The INVITE was released to the adapter, so teardown must use its Call-ID.
    pub fn invite_sent(&self) -> bool {
        self.invited
    }

    pub fn dial_pending(&self) -> bool {
        matches!(self.pending, Some(Begun::Dial { .. }))
    }
}
