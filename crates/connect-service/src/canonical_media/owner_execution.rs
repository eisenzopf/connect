//! Custody of one native switch from the issued Session token through
//! physical publication and installation. No task can send a second cut
//! because it lost an answer to the first.
use super::{owner_move::NativeMove, owner_turn::Outcome, *};
use crate::session_runtime::{replace::ProjectionResult, replace_wiring::ServiceReplacer};
use connect_session_runtime::{AttachmentState, CutOutcome, CutPlan};
use std::sync::atomic::Ordering;

struct Completion {
    owner: Arc<ServiceReplacer>,
    root: Arc<NativeMove>,
    plan: CutPlan,
    possible: bool,
    answered: bool,
}

impl Drop for Completion {
    fn drop(&mut self) {
        self.root.watch.finish();
        if self.answered {
            return;
        }
        let root = &self.root;
        let owner = self.owner.owner();
        let attempt = &self.plan.attempt;
        if self.possible {
            self.owner
                .complete_cut(root.slot, attempt, CutOutcome::Uncertain);
            return;
        }
        // Definite pre-publication refusal. Close only this issued attempt
        // and abandon the inaccessible preparation in the same owner turn.
        let now = owner.now();
        let _ = owner.turn(root.slot, |session| {
            let Ok(mut effects) = session.complete_cut(attempt, CutOutcome::Unpublished, now)
            else {
                return ((), vec![]);
            };
            effects.extend(session.prepare_refused(&attempt.original));
            ((), effects)
        });
    }
}

impl Completion {
    async fn run(mut self) {
        let root = &self.root;
        let Ok(prepared) = root.prepare_cut(&self.plan).await else {
            tracing::warn!(stage = "private-preparation", "Replacement cut refused");
            return;
        };
        let Ok(successor) = prepared.successor() else {
            tracing::warn!(stage = "successor", "Replacement cut refused");
            return;
        };
        let runtime = prepared.runtime.clone();
        let attempt = &self.plan.attempt;
        // Core may close OLD inside commit. Protect only its Session
        // entry until we project the answer, never its physical route.
        let Some(_projection) = root.source.physical_retirement.before_projection() else {
            tracing::warn!(stage = "incumbent-retirement", "Replacement cut refused");
            return;
        };
        let Some((accepted, external)) = self.owner.begin_native(root, attempt).await else {
            tracing::warn!(stage = "external-attempt", "Replacement cut refused");
            return;
        };
        #[cfg(feature = "test-support")]
        if self
            .owner
            .refuse_native_send_for_test(&accepted.record_id, root.deadline)
            .await
        {
            return;
        }
        self.possible = true;
        let outcome = prepared
            .commit(&self.plan, &successor.entry, &accepted.record_id, &external)
            .await;
        let published = match outcome {
            Ok(Outcome::Moved(moved)) => moved,
            Ok(Outcome::Uncertain) => return,
            Ok(Outcome::Unpublished) => {
                self.possible = false;
                return;
            }
            Err(_) => {
                tracing::warn!(stage = "pre-publication", "Replacement cut refused");
                self.possible = false;
                return;
            }
        };

        // Capture the physical result before any delayed projection. No
        // later absence can reconstruct this witness or justify a retry.
        let observed = root.observation(&published, &successor.entry.origin);
        #[cfg(feature = "test-support")]
        if root.private.is_some() {
            runtime
                .media
                .await_private_successor_for_test(
                    &accepted.record_id,
                    &successor.entry,
                    false,
                    root.deadline,
                    &runtime.stop,
                )
                .await;
        }

        let unobserved = |stage: &'static str| {
            runtime.retirement_failed.store(true, Ordering::Release);
            tracing::warn!(stage, "Replacement publication could not be sealed");
            self.owner
                .unobserved_publication(root.slot, &self.plan, &successor.id);
            root.retire_source();
        };
        let Ok(mut physical) = observed else {
            unobserved("observation");
            self.answered = true;
            return;
        };
        // Preserve the exact private registry entry while its custodian can
        // receive a physical End. Packet denial and Core retirement remain
        // immediate. Only removal of this Arc waits for the projection.
        let target_guard = root
            .private
            .as_ref()
            .and_then(|_| successor.entry.physical_retirement.before_projection());
        let installed = (root.private.is_none() || target_guard.is_some())
            && successor.install(&runtime, root, &published).is_ok();
        if installed {
            #[cfg(feature = "test-support")]
            if root.private.is_some() {
                runtime
                    .media
                    .await_private_successor_for_test(
                        &accepted.record_id,
                        &successor.entry,
                        true,
                        root.deadline,
                        &runtime.stop,
                    )
                    .await;
            }
            if let Some(video) = root.video.as_ref().filter(|v| v.requires_public()) {
                // After physical publication this cannot be retried as a new
                // cut. The same verified release remains in the durable receipt.
                if video.publish_release(root, &external.id).is_err() {
                    runtime.retirement_failed.store(true, Ordering::Release);
                }
            }
            let mut retire = false;
            let result = self.owner.publish_while_current(
                root.slot,
                attempt,
                physical.to_string(),
                || successor.private_custody_current(root),
                |session| {
                    retire = session
                        .attachment(&successor.old)
                        .is_some_and(|a| matches!(a.state, AttachmentState::Retired));
                    successor.project(self.owner.owner(), root, session, &published)
                },
            );
            match result {
                ProjectionResult::Sealed => {
                    if retire {
                        root.retire_source();
                    }
                    self.answered = true;
                    return;
                }
                ProjectionResult::Unobserved => {
                    unobserved("projection");
                    self.answered = true;
                    return;
                }
                // The owner's cut is still in flight. Settle exactly the
                // captured observation only after confirmed physical absence.
                ProjectionResult::CustodyLost => {}
            }
        }

        if !successor
            .stopped_after_loss(&runtime, root, &published, installed)
            .await
        {
            unobserved("installation");
            self.answered = true;
            return;
        }
        physical["activation_state"] = "stopped".into();
        physical["readiness"] = serde_json::Value::Null;
        physical["retired_connection_ids"] = serde_json::json!([
            root.source.origin.connection_id(),
            successor.entry.origin.connection_id()
        ]);
        let recorded = self.owner.stopped_publication(
            root.slot,
            &self.plan,
            &successor.id,
            physical.to_string(),
            |session| {
                self.owner.owner().project_stopped_successor(
                    root.slot,
                    session,
                    &successor.id,
                    &root.source.original_view,
                    &successor.entry.original_view,
                    &successor.entry.origin,
                    published.observed.media.receiver_revisions[&root.candidate],
                )
            },
        );
        if recorded {
            root.retire_source();
        } else {
            unobserved("retirement");
        }
        self.answered = true;
    }
}

impl NativeMove {
    pub(crate) fn dispatch_cut(self: Arc<Self>, owner: Arc<ServiceReplacer>, plan: CutPlan) {
        let task = Completion {
            owner,
            root: self.clone(),
            plan,
            possible: false,
            answered: false,
        };
        if let Ok(runtime) = self.current() {
            // A rejected submission drops the same completion guard.
            if let Err(error) = runtime.spawn_native_control(task.run()) {
                tracing::warn!(code = %error.code, "Native replacement worker refused");
            }
        }
    }
}
