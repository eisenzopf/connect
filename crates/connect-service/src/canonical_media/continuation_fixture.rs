//! Owned bounded pause of an original already-committed replacement worker.
//! Test support only: no fake media, domain reader, writer, or completion.
use super::*;
use rvoip_core::{ids::ConversationId, staged_streams::MediaParticipantSource};
use tokio_util::sync::CancellationToken;

impl crate::Service {
    /// Hold only this original's successful consultation or restore report.
    pub fn pause_consultation_report_for_test(
        &self,
        original: &str,
        returning: bool,
    ) -> connect_protocol::Result<ReplacementProjectionPause> {
        self.pause_canonical_replacement_projection_for_test(&report_key(original, returning))
    }

    /// Put two connections of a running call into a private talk until this is
    /// dropped. It registers the real group, which never reached a Core cut.
    pub fn private_talk_for_test(
        &self,
        pair: [&str; 2],
    ) -> connect_protocol::Result<Box<dyn Any + Send>> {
        let refused = connect_protocol::Error::forbidden;
        let policy = &self.canonical_runtime.get().ok_or_else(refused)?.media;
        let entries = policy.entries.snapshot().map_err(|_| refused())?;
        let find = |id: &str| {
            entries
                .values()
                .find(|entry| entry.origin.connection_id() == id)
                .cloned()
                .ok_or_else(refused)
        };
        let [a, b] = [find(pair[0])?, find(pair[1])?];
        policy.consult_for_test([&a, &b]).map_err(|_| refused())
    }

    /// Check the already issued private packet epoch, without admitting new
    /// media or keeping the replacement or either connection alive.
    pub fn private_preroll_epoch_for_test(
        &self,
        record: &str,
        parent: &str,
        held: &str,
    ) -> Option<Box<dyn Fn() -> bool + Send + Sync>> {
        use rvoip_core::staged_streams::PacketEpoch;
        let runtime = self.canonical_runtime.get()?;
        let plan = runtime.replacer.get()?.native_plan(record)?;
        if plan.private_consultation()? != parent || plan.prepared.get()?.is_committed() {
            return None;
        }
        plan.private
            .as_ref()?
            .held_controller(&ConnectionId::from_string(held))?;
        let epoch = plan.started.get()?.start.private.get()?.clone();
        Some(Box::new(move || epoch.current()))
    }

    /// Borrow the four owners of the paused, already committed Core move.
    /// A later request for the same participant cannot satisfy this probe.
    pub fn private_replacement_owners_for_test(
        &self,
        pause: &ReplacementProjectionPause,
        record: &str,
        parent: &str,
    ) -> Option<Vec<std::sync::Weak<dyn std::any::Any + Send + Sync>>> {
        let runtime = self.canonical_runtime.get()?;
        let plan = runtime.replacer.get()?.native_plan(record)?;
        let successor = pause.pause.successor.get()?.upgrade()?;
        let prepared = plan.prepared.get()?.clone();
        let started = plan.started.get()?.clone();
        if pause.pause.left.is_cancelled()
            || plan.private_consultation()? != parent
            || plan.candidate.as_str() != successor.origin.runtime_connection_id()
            || !prepared.is_committed()
            || started.start.record != record
            || successor.origin.offer_record_id() != record
            || !Arc::ptr_eq(&started.start.routes, &successor.routes)
        {
            return None;
        }
        // Check the actual owner at the requested interleaving. A pause
        // at the earlier point cannot satisfy the after-install test.
        let entries = runtime.media.entries.snapshot().ok()?;
        let installed = entries.get(&plan.candidate);
        let staged = runtime.media.staged_targets.get(&plan.candidate).ok()?;
        let correct = if pause.pause.after_capture {
            installed.is_some_and(|e| Arc::ptr_eq(e, &successor)) && staged.is_none()
        } else {
            installed.is_none() && staged.is_some_and(|s| Arc::ptr_eq(&s, &started.start))
        };
        if !correct || successor.owner_attachment.get().is_some() {
            return None;
        }
        let owners: Vec<Arc<dyn std::any::Any + Send + Sync>> =
            vec![plan, prepared, started, successor];
        Some(owners.iter().map(Arc::downgrade).collect())
    }

    /// Observe the actual held-controller and media membership checks
    /// independently of the selected pair in the consultation receipt.
    pub fn private_replacement_roles_for_test(
        &self,
        record: &str,
        connection: &str,
    ) -> Option<(bool, bool)> {
        let runtime = self.canonical_runtime.get()?;
        let plan = runtime.replacer.get()?.native_plan(record)?;
        let id = ConnectionId::from_string(connection);
        Some((
            plan.private.as_ref()?.held_controller(&id).is_some(),
            plan.native_media_member(&id),
        ))
    }

    /// Observe only the original private move's monotonic media deadline.
    /// Neither the journal retention window nor a retry extends preparation.
    pub fn private_replacement_deadline_for_test(
        &self,
        record: &str,
        operation: &str,
        source_runtime: &str,
        retained_runtime: &str,
        consultation: &str,
    ) -> Option<tokio::time::Instant> {
        let runtime = self.canonical_runtime.get()?;
        let plan = runtime.replacer.get()?.native_plan(record)?;
        (plan.operation == operation
            && source_runtime != retained_runtime
            && plan.source.origin.runtime_connection_id() == source_runtime
            && plan.retained.origin.runtime_connection_id() == retained_runtime
            && plan.private.as_ref()?.grant.consultation() == consultation)
            .then_some(plan.deadline)
    }
}

pub(crate) struct Pause {
    after_capture: bool,
    entered: CancellationToken,
    release: CancellationToken,
    left: CancellationToken,
    sip: std::sync::OnceLock<Arc<SipReaders>>,
    /// What Core's cut itself sets. Of the latest attempt, known before the cut.
    publication:
        std::sync::Mutex<Option<rvoip_core::orchestrator::participant_control::PeerCutPublication>>,
    muted: std::sync::OnceLock<MutedActivation>,
    successor: std::sync::OnceLock<std::sync::Weak<Connection>>,
    movement: std::sync::OnceLock<std::sync::Weak<owner_move::NativeMove>>,
}
/// Two already-issued packet epochs. Keeping an epoch alive retains
/// neither the physical connection nor its grants.
pub(crate) struct SipReaders {
    pub(super) retained: String,
    pub(super) record: String,
    pub(super) to_phone: Arc<dyn rvoip_core::staged_streams::PacketEpoch>,
    pub(super) to_native: Arc<dyn rvoip_core::staged_streams::PacketEpoch>,
    pub(super) dormant: bool,
    pub(super) detaching: CancellationToken,
    pub(super) lost: CancellationToken,
    pub(super) recovered: CancellationToken,
}
impl SipReaders {
    pub(crate) fn finish_reply(&self, record: &str) -> bool {
        if self.record != record {
            return false;
        }
        assert!(self.to_phone.current() && self.to_native.current());
        if !self.lost.is_cancelled() {
            self.lost.cancel();
            return true;
        }
        self.recovered.cancel();
        false
    }
}

/// The actual control that Core is about to consult for a muted phone leg.
pub(crate) struct MutedActivation {
    policy: Arc<Policy>,
    scene: owner_telephone::scene::Scene,
    plan: rvoip_core::staged_streams::audience::AudioAudiencePlan,
}
impl MutedActivation {
    pub(super) fn new(
        policy: &Arc<Policy>,
        scene: &owner_telephone::scene::Scene,
        plan: &rvoip_core::staged_streams::audience::AudioAudiencePlan,
    ) -> Self {
        Self {
            policy: policy.clone(),
            scene: scene.clone(),
            plan: plan.clone(),
        }
    }
    fn known(&self, connection: &str) -> Option<Arc<Connection>> {
        self.policy
            .entries
            .snapshot()
            .expect("media registry")
            .values()
            .find(|entry| entry.origin.connection_id() == connection)
            .cloned()
    }
    fn entry(&self, connection: &str) -> Arc<Connection> {
        self.known(connection)
            .unwrap_or_else(|| panic!("{connection} has no media entry"))
    }
    fn ask(
        &self,
        member: &Connection,
        credential: &Connection,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let scope = MediaScope {
            conversation: &ConversationId::from_string(member.origin.conversation_id()),
            session: &SessionId::from_string(member.origin.session_id()),
            connection: &ConnectionId::from_string(member.origin.runtime_connection_id()),
            principal: &credential.principal,
            purpose: MediaPurpose::Control,
            paused: None,
        };
        let intent = MediaControlIntent::AudioAudience { plan: &self.plan };
        self.scene.lease(&self.policy, &scope, &intent)
    }
}
pub struct ReplacementProjectionPause {
    pause: Arc<Pause>,
}
impl ReplacementProjectionPause {
    /// The move that reached this pause and the connection it installs. The
    /// fixture checks that both are gone once the call has ended.
    pub fn owners(&self) -> Vec<Weak<dyn Any + Send + Sync>> {
        let movement = self.pause.movement.get().expect("a move reached the pause");
        let successor = self.pause.successor.get().expect("its successor");
        vec![movement.clone(), successor.clone()]
    }

    /// When the preparation of the paused move runs out.
    pub fn deadline(&self) -> tokio::time::Instant {
        let movement = self.pause.movement.get().expect("a move reached the pause");
        movement.upgrade().expect("the paused move").deadline
    }

    /// Inspect the installed candidate's own publisher and its queued epoch.
    /// The returned probe retains no Connection, Registry reader or Writer.
    pub fn check_independent_sip_publisher(
        &self,
        record: &str,
        retired: &str,
    ) -> Box<dyn Fn() -> bool + Send + Sync> {
        let entry = self.pause.successor.get().unwrap().upgrade().unwrap();
        assert_eq!(entry.origin.offer_record_id(), record);
        entry
            .routes
            .check_independent_sip_publisher(&ConnectionId::from_string(retired))
    }

    pub fn retained_sip_evidence(&self, record: &str) -> Option<serde_json::Value> {
        let entry = self.pause.successor.get()?.upgrade()?;
        if entry.origin.offer_record_id() != record {
            return None;
        }
        entry.routes.retained_sip_evidence()
    }

    /// Return the exact incoming and outgoing directions of the staged
    /// physical pair. Never look up the current programme by participant.
    pub fn sip_readers(&self, retained: &str) -> Option<(bool, bool)> {
        let probe = self.pause.sip.get()?;
        assert!(
            probe.dormant,
            "a SIP direction admitted before the physical cut"
        );
        (retained == probe.retained).then(|| (probe.to_phone.current(), probe.to_native.current()))
    }
    /// Whether Core has published the cut: the very flag that lets the first
    /// packet through. The pause behind the cut may be reached some packets later.
    pub fn sip_cut_published(&self) -> bool {
        let publication = self.pause.publication.lock().unwrap();
        publication.as_ref().is_some_and(|cut| cut.is_published())
    }
    pub async fn sip_detach_pending(&self) {
        let probe = self.pause.sip.get().expect("no physical SIP cut");
        probe.detaching.cancelled().await;
    }
    pub async fn sip_recovered(&self) {
        let probe = self.pause.sip.get().expect("no physical SIP cut");
        probe.lost.cancelled().await;
        probe.recovered.cancelled().await;
    }
    pub async fn entered(&self) {
        self.pause.entered.cancelled().await;
    }
    pub fn release(&self) {
        self.pause.release.cancel();
    }
    /// Inspect the exact public successor between Core and Session publication.
    /// Loss of the handle, a different phase or an already-published attachment
    /// cannot serve as evidence of a credential fence.
    pub fn pending_public_target_current(
        &self,
        record: &str,
        candidate: &str,
        installed: bool,
    ) -> Option<bool> {
        let entry = self.pause.successor.get()?.upgrade()?;
        if self.pause.left.is_cancelled()
            || self.pause.after_capture != installed
            || entry.origin.offer_record_id() != record
            || entry.origin.connection_id() != candidate
            || entry.origin.private_successor_capture().is_some()
            || entry.owner_attachment.get().is_some()
        {
            return None;
        }
        entry.origin.runtime_successor_current()
    }

    /// Read both live packet directions from the exact post-Core programme.
    /// No test attachment or grant is installed. A dead handle is an error,
    /// never evidence that an unauthorized receiver was excluded.
    pub fn pending_private_pair(
        &self,
        candidate: &str,
        record: &str,
        parent: &str,
        runtime_peer: &str,
    ) -> connect_protocol::Result<(String, bool)> {
        let deny = connect_protocol::Error::forbidden;
        let entry = self
            .pause
            .successor
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(deny)?;
        if self.pause.left.is_cancelled()
            || entry.origin.connection_id() != candidate
            || entry.origin.offer_record_id() != record
            || entry
                .origin
                .private_successor_capture()
                .is_none_or(|v| v["consultation_record_id"] != parent)
        {
            return Err(deny());
        }
        let target = entry.origin.runtime_connection_id();
        let granted = entry.routes.pending_private_pair(target, runtime_peer)?;
        Ok((target.to_owned(), granted))
    }

    /// Inspect the same private programme in both directions, including
    /// after an independent signing key has been withdrawn.
    pub fn private_directions(&self, record: &str, peer: &str) -> Option<(bool, bool)> {
        let entry = self.pause.successor.get()?.upgrade()?;
        if self.pause.left.is_cancelled() || entry.origin.offer_record_id() != record {
            return None;
        }
        entry
            .routes
            .private_directions(entry.origin.runtime_connection_id(), peer)
    }

    fn muted(&self) -> &MutedActivation {
        self.pause
            .muted
            .get()
            .expect("paused at a muted activation")
    }
    /// Would the activation answer for this public connection now, if Core
    /// held the credential of `credential`?
    pub fn answers(&self, connection: &str, credential: &str) -> bool {
        let held = self.muted();
        // A connection that has already gone, as a revoked member's may
        // have, is answered for by nobody.
        let (Some(member), Some(credential)) = (held.known(connection), held.known(credential))
        else {
            return false;
        };
        held.ask(&member, &credential)
            .and_then(|lease| lease.control_owner().map(drop))
            .is_ok()
    }
    /// Would it let `listener` keep hearing `speaker`?
    pub fn keeps_hearing(&self, listener: &str, speaker: &str) -> bool {
        let held = self.muted();
        let (to, from) = (held.entry(listener), held.entry(speaker));
        let Ok(lease) = held.ask(&to, &to) else {
            return false;
        };
        let member = &from.original_view.session.actor;
        let source = MediaParticipantSource {
            conversation: ConversationId::from_string(from.origin.conversation_id()),
            session: SessionId::from_string(from.origin.session_id()),
            connection: ConnectionId::from_string(from.origin.runtime_connection_id()),
            participant: rvoip_core::ids::ParticipantId::from_string(from.origin.participant_id()),
            membership_epoch: from.origin.membership_epoch(),
            identity: IdentityId::from_string(member.identity_id.clone()),
            principal: Arc::new(from.principal.clone()),
            medium: Medium::Audio,
        };
        lease.control_participant_receive(&source).is_ok()
    }
    /// Put two connections into a private consultation until this is dropped.
    pub fn consult(&self, pair: [&str; 2]) -> Box<dyn Any + Send> {
        let held = self.muted();
        let [a, b] = pair.map(|id| held.entry(id));
        held.policy
            .consult_for_test([&a, &b])
            .expect("private consultation")
    }
    pub async fn left(&self) {
        self.pause.left.cancelled().await;
    }
}
impl Drop for ReplacementProjectionPause {
    fn drop(&mut self) {
        self.pause.release.cancel();
    }
}
struct Leaving(Arc<Pause>);
impl Drop for Leaving {
    fn drop(&mut self) {
        self.0.left.cancel();
    }
}

fn report_key(original: &str, returning: bool) -> String {
    format!("consultation-report:{returning}:{original}")
}

/// Keep the actual report, never a reader, an invocation or an authority
/// guard. An early error or cancellation must still deliver Core's answer.
pub(crate) struct HeldReport<F: FnOnce()> {
    pause: Arc<Pause>,
    deliver: Option<F>,
}

impl<F: FnOnce()> Drop for HeldReport<F> {
    fn drop(&mut self) {
        if let Some(deliver) = self.deliver.take() {
            deliver();
        }
        self.pause.left.cancel();
    }
}

impl<F: FnOnce()> HeldReport<F> {
    pub(crate) async fn after_readers_drop(self, stop: &CancellationToken) {
        self.pause.entered.cancel();
        tokio::select! {
            _ = stop.cancelled() => (),
            _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => (),
            _ = self.pause.release.cancelled() => (),
        }
        drop(self);
    }
}

impl Policy {
    /// An unarmed report runs inline, at exactly the normal call site.
    pub(crate) fn hold_report_for_test<F: FnOnce()>(
        &self,
        original: &str,
        returning: bool,
        deliver: F,
    ) -> Option<HeldReport<F>> {
        let pause = self
            .replacement_projection_pauses
            .lock()
            .unwrap()
            .remove(&report_key(original, returning));
        if let Some(pause) = pause {
            Some(HeldReport {
                pause,
                deliver: Some(deliver),
            })
        } else {
            deliver();
            None
        }
    }

    /// Observe the actual installed pending policy at the paused boundary.
    /// This performs no packet IO and returns no authority capability. The
    /// fixture independently checks actual Core ownership, then exercises both
    /// packet directions after observing this fresh domain refusal.
    pub(crate) fn replacement_continuation_refusal_for_test(
        &self,
        record: &str,
    ) -> connect_protocol::Result<String> {
        let target = self
            .replacement_targets
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?
            .values()
            .filter_map(crate::back_reference::BackRef::upgrade)
            .find(|target| target.pending.intent().operation_id == record)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let continuation = target
            .public_continuation
            .get()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        if continuation.ordinary()
            || target
                .root
                .upgrade()
                .is_none_or(|root| !root.handle.is_committed())
        {
            return Err(connect_protocol::Error::forbidden());
        }
        match self.store.try_native_replacement_continuation_media_read(
            continuation.metadata.origin(),
            Some(&continuation.metadata),
            None,
            None,
        ) {
            Err(error) => Ok(error.code),
            Ok(_) => Err(connect_protocol::Error::new(
                "fixture-expected-refusal",
                "Actual pending continuation unexpectedly admitted this context",
            )),
        }
    }

    pub(crate) fn replacement_weak_owners_for_test(
        &self,
        record: &str,
    ) -> connect_protocol::Result<Vec<Weak<dyn Any + Send + Sync>>> {
        let target = self
            .replacement_targets
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?
            .values()
            .filter_map(crate::back_reference::BackRef::upgrade)
            .find(|target| target.pending.intent().operation_id == record)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let root = target
            .root
            .upgrade()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let mut owners: Vec<Arc<dyn Any + Send + Sync>> = vec![target.clone(), root];
        let continuation = target
            .public_continuation
            .get()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        owners.push(continuation.clone());
        owners.push(continuation.entry.clone());
        Ok(owners.iter().map(Arc::downgrade).collect())
    }
    pub(crate) fn pause_replacement_projection_for_test(
        &self,
        record: &str,
        after_capture: bool,
    ) -> connect_protocol::Result<ReplacementProjectionPause> {
        let mut pauses = self
            .replacement_projection_pauses
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        if pauses.len() >= self.capacity || pauses.contains_key(record) {
            return Err(connect_protocol::Error::forbidden());
        }
        let pause = Arc::new(Pause {
            after_capture,
            entered: CancellationToken::new(),
            release: CancellationToken::new(),
            left: CancellationToken::new(),
            sip: Default::default(),
            publication: Default::default(),
            muted: Default::default(),
            successor: Default::default(),
            movement: Default::default(),
        });
        pauses.insert(record.into(), pause.clone());
        Ok(ReplacementProjectionPause { pause })
    }
    /// True once for a transfer whose test armed "Core hangs up first".
    pub(crate) fn core_ends_phone_first_for_test(&self, operation: &str) -> bool {
        self.replacement_projection_pauses
            .lock()
            .map(|mut pauses| {
                pauses
                    .remove(&format!("telephone-core-ends-first:{operation}"))
                    .is_some()
            })
            .unwrap_or(false)
    }
    pub(super) async fn await_cut_successor_for_test(
        &self,
        record: &str,
        entry: &Arc<Connection>,
        installed: bool,
        root: &Arc<owner_move::NativeMove>,
        stop: &CancellationToken,
    ) {
        let successor = Some((root, entry));
        let _ = self
            .await_pause_for_test(record, installed, root.deadline, stop, None, successor)
            .await;
    }

    pub(crate) async fn await_replacement_projection_for_test(
        &self,
        record: &str,
        after_capture: bool,
        deadline: tokio::time::Instant,
        stop: &CancellationToken,
    ) -> connect_protocol::Result<()> {
        self.await_pause_for_test(record, after_capture, deadline, stop, None, None)
            .await
    }
    pub(super) fn stage_sip_readers_for_test(
        &self,
        root: &owner_move::NativeMove,
        pair: &owner_program::Pair,
        record: &str,
    ) -> Option<Arc<SipReaders>> {
        let key = format!("sip-cut:{}", root.operation);
        let pauses = self.replacement_projection_pauses.lock().unwrap();
        let pause = pauses.get(&key)?;
        let readers = pair.sip_readers(root, record);
        *pause.publication.lock().unwrap() = Some(pair.publication.clone());
        readers
    }

    pub(super) async fn await_sip_cut_for_test(
        &self,
        root: &owner_move::NativeMove,
        readers: Arc<SipReaders>,
    ) {
        let key = format!("sip-cut:{}", root.operation);
        {
            let pauses = self.replacement_projection_pauses.lock().unwrap();
            let pause = pauses.get(&key).expect("armed SIP cut");
            assert!(pause.sip.set(readers).is_ok());
        }
        let _ = self
            .await_replacement_projection_for_test(&key, false, root.deadline, &root.cancel)
            .await;
    }

    /// The same stop beside a called phone, which has no such readers.
    pub(super) async fn await_cut_beside_phone_for_test(&self, root: &owner_move::NativeMove) {
        let key = format!("sip-cut:{}", root.operation);
        let _ = self
            .await_replacement_projection_for_test(&key, false, root.deadline, &root.cancel)
            .await;
    }

    /// Stop a move just before it looks at Core's participants.
    pub(super) async fn await_core_reservation_for_test(
        &self,
        operation: &str,
        deadline: tokio::time::Instant,
        stop: &CancellationToken,
    ) -> connect_protocol::Result<()> {
        let key = format!("core-reservation:{operation}");
        self.await_replacement_projection_for_test(&key, false, deadline, stop)
            .await
    }

    /// Stop between the muted phone leg and its activation.
    pub(super) async fn await_muted_activation_for_test(
        &self,
        operation: &str,
        held: MutedActivation,
        deadline: tokio::time::Instant,
        stop: &CancellationToken,
    ) -> connect_protocol::Result<()> {
        let key = format!("telephone-muted-activation:{operation}");
        self.await_pause_for_test(&key, false, deadline, stop, Some(held), None)
            .await
    }
    async fn await_pause_for_test(
        &self,
        record: &str,
        after_capture: bool,
        deadline: tokio::time::Instant,
        stop: &CancellationToken,
        muted: Option<MutedActivation>,
        successor: Option<(&Arc<owner_move::NativeMove>, &Arc<Connection>)>,
    ) -> connect_protocol::Result<()> {
        let pause = {
            let mut pauses = self
                .replacement_projection_pauses
                .lock()
                .map_err(|_| connect_protocol::Error::storage())?;
            if pauses
                .get(record)
                .is_some_and(|pause| pause.after_capture == after_capture)
            {
                pauses.remove(record)
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            let _leaving = Leaving(pause.clone());
            if let Some(muted) = muted {
                let _ = pause.muted.set(muted);
            }
            if let Some((root, entry)) = successor {
                let _ = pause.successor.set(Arc::downgrade(entry));
                let _ = pause.movement.set(Arc::downgrade(root));
            }
            pause.entered.cancel();
            tokio::select! { biased;
                _=stop.cancelled()=>(),
                _=tokio::time::sleep_until(deadline)=>(),
                _=pause.release.cancelled()=>(),
            }
            // This pause must not discard the already-observed movement.
            // Cancellation/expiry release it into the original capture/cleanup.
            Ok(())
        } else {
            Ok(())
        }
    }
}
