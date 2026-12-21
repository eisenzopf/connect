//! Custody of one native switch from the issued Session token through
//! physical publication and installation. No task can send a second cut
//! because it lost an answer to the first.
use super::{owner_move::NativeMove, owner_turn::Outcome, *};
use crate::session_runtime::{replace::ProjectionResult, replace_wiring::ServiceReplacer};
use connect_session_runtime::{CutOutcome, CutPlan};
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
    // Return custody only for a known physical move. Dropping this
    // invocation releases both projection guards before the original
    // control worker proceeds with the old source's physical End.
    async fn run(mut self) -> Option<Arc<NativeMove>> {
        let root = &self.root;
        let Ok(prepared) = root.prepare_cut(&self.plan).await else {
            tracing::warn!(stage = "private-preparation", "Replacement cut refused");
            return None;
        };
        let Ok(successor) = prepared.successor() else {
            tracing::warn!(stage = "successor", "Replacement cut refused");
            return None;
        };
        let runtime = prepared.runtime.clone();
        let attempt = &self.plan.attempt;
        // Core may close OLD inside commit. Protect only its Session
        // entry until we project the answer, never its physical route.
        let Some(_projection) = root.source.physical_retirement.before_projection() else {
            tracing::warn!(stage = "incumbent-retirement", "Replacement cut refused");
            return None;
        };
        let Some((accepted, external)) = self.owner.begin_native(root, attempt).await else {
            tracing::warn!(stage = "external-attempt", "Replacement cut refused");
            return None;
        };
        #[cfg(feature = "test-support")]
        if self
            .owner
            .refuse_native_send_for_test(&accepted.record_id, root.deadline)
            .await
        {
            return None;
        }
        self.possible = true;
        let outcome = prepared
            .commit(&self.plan, &successor.entry, &accepted.record_id, &external)
            .await;
        let published = match outcome {
            Ok(Outcome::Moved(moved)) => moved,
            Ok(Outcome::Uncertain) => return None,
            Ok(Outcome::Unpublished) => {
                self.possible = false;
                return None;
            }
            Err(_) => {
                tracing::warn!(stage = "pre-publication", "Replacement cut refused");
                self.possible = false;
                return None;
            }
        };

        // Capture the physical result before any delayed projection. No
        // later absence can reconstruct this witness or justify a retry.
        let observed = root.observation(&published, &successor.entry.origin);
        #[cfg(feature = "test-support")]
        runtime
            .media
            .await_cut_successor_for_test(
                &accepted.record_id,
                &successor.entry,
                false,
                root.deadline,
                &runtime.stop,
            )
            .await;

        let unobserved = |stage: &'static str| {
            runtime.retirement_failed.store(true, Ordering::Release);
            tracing::warn!(stage, "Replacement publication could not be sealed");
            self.owner
                .unobserved_publication(root.slot, &self.plan, &successor.id);
        };
        let Ok(mut physical) = observed else {
            unobserved("observation");
            self.answered = true;
            return Some(root.clone());
        };
        // Hold the same incarnation for public and private successors. The
        // custodian can still deny packets, close the driver and report its
        // physical join. Only removal of this Arc waits for projection.
        let target_guard = successor.entry.physical_retirement.before_projection();
        let installed =
            target_guard.is_some() && successor.install(&runtime, root, &published).is_ok();
        if installed {
            #[cfg(feature = "test-support")]
            runtime
                .media
                .await_cut_successor_for_test(
                    &accepted.record_id,
                    &successor.entry,
                    true,
                    root.deadline,
                    &runtime.stop,
                )
                .await;
            let result = self.owner.publish_while_current(
                root.slot,
                attempt,
                physical.to_string(),
                || successor.custody_current(root),
                |session| successor.project(self.owner.owner(), root, session, &published),
            );
            match result {
                ProjectionResult::Sealed => {
                    // The immutable release was captured with the physical
                    // cut. Deliver it only after the target wins the owner
                    // fence. A stopped projection is never renderable.
                    if let Some(video) = root.video.as_ref().filter(|v| v.requires_public()) {
                        if video.publish_release(root, &external.id).is_err() {
                            runtime.retirement_failed.store(true, Ordering::Release);
                        }
                    }
                    self.answered = true;
                    return Some(root.clone());
                }
                ProjectionResult::Unobserved => {
                    unobserved("projection");
                    self.answered = true;
                    return Some(root.clone());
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
            return Some(root.clone());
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
        if !recorded {
            unobserved("retirement");
        }
        self.answered = true;
        Some(root.clone())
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
            if let Err(error) = runtime.spawn_native_control(async move {
                if let Some(published) = task.run().await {
                    published.retire_source().await;
                }
            }) {
                tracing::warn!(code = %error.code, "Native replacement worker refused");
            }
        }
    }
}
