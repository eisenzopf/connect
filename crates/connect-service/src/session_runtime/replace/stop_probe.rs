//! Test-only observations on the installed replacement owner. The only
//! injected failures are an unsent Core call and a refused finish write.
//! Neither test code nor this probe settles an operation or retries it.
use super::{Effect, ReplaceLive};
use crate::session_runtime::replace_wiring::ServiceReplacer;
use connect_durable as d;
use connect_store::{AuthorityMode, AuthorityScope, NativeMediaRead, Store};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio_util::sync::CancellationToken;

pub struct NativeStopProbe {
    operation: String,
    conversation: String,
    store: Weak<Store>,
    writer: Weak<d::Durable>,
    original: OnceLock<(String, String, String)>,
    installed: OnceLock<String>,
    effects: Mutex<Vec<&'static str>>,
    discarded: CancellationToken,
    begun: CancellationToken,
    refuse: CancellationToken,
    inject: CancellationToken,
    committed: CancellationToken,
    busy: CancellationToken,
    rollback: CancellationToken,
    released: CancellationToken,
}

impl crate::Service {
    pub fn watch_native_stop_for_test(
        &self,
        operation: &str,
        conversation: &str,
    ) -> Arc<NativeStopProbe> {
        let runtime = self.canonical_runtime.get().unwrap();
        let replacer = runtime.replacer.get().unwrap();
        let probe = Arc::new(NativeStopProbe {
            operation: operation.to_owned(),
            conversation: conversation.to_owned(),
            store: Arc::downgrade(&self.store),
            writer: Arc::downgrade(&runtime.durable),
            original: Default::default(),
            installed: Default::default(),
            effects: Default::default(),
            discarded: Default::default(),
            begun: Default::default(),
            refuse: Default::default(),
            inject: Default::default(),
            committed: Default::default(),
            busy: Default::default(),
            rollback: Default::default(),
            released: Default::default(),
        });
        let mut slot = replacer.carriers.sink.stop_probe.lock().unwrap();
        assert!(slot.upgrade().is_none());
        *slot = Arc::downgrade(&probe);
        probe
    }

    pub fn replacement_sibling_for_test(
        &self,
        record: &str,
        source: &str,
        retained: &str,
    ) -> NativeMediaRead {
        let runtime = self.canonical_runtime.get().unwrap();
        let plan = runtime.replacer.get().unwrap().native_plan(record).unwrap();
        let first = plan.source.origin.device().unwrap();
        assert_eq!(first.connection_id(), source);
        assert_eq!(plan.retained.origin.connection_id(), retained);
        assert_ne!(
            first.runtime_connection_id(),
            plan.retained.origin.runtime_connection_id()
        );
        let reader = self.store.try_native_media_read(first, None).unwrap();
        assert!(reader.current());
        let target = reader.target();
        assert_eq!(target.runtime_connection_id, first.runtime_connection_id());
        assert_eq!(target.connection.generation, first.generation());
        assert_eq!(target.connection.membership_epoch, first.membership_epoch());
        reader
    }
}

impl ServiceReplacer {
    pub(super) fn observe_stop_media(&self, live: &ReplaceLive, effect: &Effect) {
        let Some(probe) = self.carriers.sink.stop_probe.lock().unwrap().upgrade() else {
            return;
        };
        let Some(origin) = &live.origin else { return };
        if probe.installed.get().is_some()
            || origin.request.operation_id != probe.operation
            || origin.request.conversation_id != probe.conversation
        {
            return;
        }
        let (name, candidate) = match effect {
            Effect::Prepare { candidate, .. } => ("prepare", candidate),
            Effect::Discard { candidate, .. } => ("discard", candidate),
            _ => panic!("unexpected media effect for stopped replacement"),
        };
        let binding = (
            origin.record_id.clone(),
            live.original.clone(),
            candidate.as_str().to_owned(),
        );
        assert_eq!(probe.original.get_or_init(|| binding.clone()), &binding);
        probe.effects.lock().unwrap().push(name);
        if name == "discard" {
            probe.discarded.cancel();
        }
    }

    /// The durable takeover begin already committed. Return through the
    /// existing Completion guard without ever handing Core the attempt.
    pub(crate) async fn refuse_native_send_for_test(
        &self,
        record: &str,
        deadline: tokio::time::Instant,
    ) -> bool {
        let probe = self.carriers.sink.stop_probe.lock().unwrap().upgrade();
        let Some(probe) = probe.filter(|probe| probe.covers(record)) else {
            return false;
        };
        probe.begun.cancel();
        let _ = tokio::time::timeout_at(deadline, probe.refuse.cancelled()).await;
        true
    }
}

impl NativeStopProbe {
    pub(crate) fn covers(&self, record: &str) -> bool {
        self.installed.get().is_some_and(|id| id == record)
            || self
                .original
                .get()
                .is_some_and(|(issued, _, _)| issued == record)
    }

    // Called only after the actual Core cut and installed-owner pause.
    // No pre-Core refusal or discard is involved in this case.
    pub fn arm_installed_writer_refusal(&self, record: &str) {
        assert!(self.original.get().is_none());
        self.installed.set(record.to_owned()).unwrap();
        self.arm_writer_refusal();
    }

    pub(crate) fn installed(&self) -> bool {
        self.installed.get().is_some()
    }

    pub async fn installed_rollback(&self) {
        assert!(self.installed());
        self.rollback.cancelled().await;
        assert!(!self.committed.is_cancelled());
    }

    pub fn arm_writer_refusal(&self) {
        self.inject.cancel();
    }

    pub(crate) fn inject_refusal(&self) -> bool {
        self.inject.is_cancelled() && !self.released.is_cancelled()
    }

    pub(crate) fn finish_committed(&self) {
        self.committed.cancel();
    }

    pub async fn committed_without_fault(&self) {
        assert!(!self.inject.is_cancelled());
        self.committed.cancelled().await;
        self.discarded.cancelled().await;
        assert!(!self.busy.is_cancelled());
    }

    // A controlled contention fault at the journal boundary. Only a real
    // refused Conversation writer can inject Busy into this exact finish.
    // Acquire immediately or return. Do not wait under the transaction.
    pub(crate) fn writer_check(&self) -> d::Result<()> {
        if self.released.is_cancelled() {
            return Ok(());
        }
        let scope = AuthorityScope::conversation(&self.conversation, AuthorityMode::Write).unwrap();
        let store = self.store.upgrade().unwrap();
        match store.try_acquire_authority(&[scope]) {
            Ok(_) => Ok(()),
            Err(error) => {
                assert_eq!(error.code, "authority-busy");
                self.busy.cancel();
                Err(d::Error::Busy)
            }
        }
    }

    pub(crate) fn rolled_back(&self) {
        if self.busy.is_cancelled() {
            self.rollback.cancel();
        }
    }

    /// Prove the exact writer became available before allowing the HTTP
    /// retry. Its own request read must not arm a second fault.
    pub fn release_writer(&self) {
        assert!(self.rollback.is_cancelled());
        let scope = AuthorityScope::conversation(&self.conversation, AuthorityMode::Write).unwrap();
        let store = self.store.upgrade().unwrap();
        let _writer = store
            .acquire_authority(
                &[scope],
                &connect_store::AuthorityWait::new(std::time::Duration::from_secs(2)),
            )
            .expect("the original Conversation writer must be available");
        self.released.cancel();
    }

    pub async fn before_send(&self) {
        self.begun.cancelled().await;
    }

    pub fn refuse_send(&self) {
        self.refuse.cancel();
    }

    pub async fn refused(&self) {
        self.rollback.cancelled().await;
        self.discarded.cancelled().await;
    }

    pub fn effects(&self) -> Vec<&'static str> {
        self.effects.lock().unwrap().clone()
    }

    pub async fn pending(
        &self,
        record: &str,
        started: bool,
    ) -> (d::OperationRecord, Option<d::EffectKey>) {
        assert!(self.covers(record));
        let writer = self.writer.upgrade().unwrap();
        let op = writer.ids().decode::<d::OpKey>(record).unwrap();
        let (stored, effects) = writer
            .read(move |r| {
                let row = r.operation_by_key(op)?.ok_or(d::Error::NotFound)?;
                let effects = r
                    .unfinished_effects()?
                    .into_iter()
                    .filter(|e| e.op == op)
                    .collect::<Vec<_>>();
                Ok((row, effects))
            })
            .await
            .unwrap()
            .value;
        assert_eq!(stored.operation_id, self.operation.as_bytes());
        assert_eq!(
            stored.source.as_ref().unwrap().conversation_id,
            self.conversation
        );
        assert_eq!(
            stored.state,
            if started {
                d::OperationState::Committing
            } else {
                d::OperationState::Accepted
            }
        );
        assert_eq!(effects.len(), usize::from(started));
        let effect = effects.first().map(|effect| {
            assert_eq!(effect.provider, d::Provider::DeviceSignal);
            assert_eq!(effect.state, d::EffectState::Submitting);
            effect.effect
        });
        (stored, effect)
    }

    pub async fn settled(
        &self,
        pending: &(d::OperationRecord, Option<d::EffectKey>),
    ) -> d::OperationRecord {
        let writer = self.writer.upgrade().unwrap();
        let op = pending.0.op;
        let key = pending.1;
        let stored = writer
            .read(move |r| {
                let row = r.operation_by_key(op)?.ok_or(d::Error::NotFound)?;
                if let Some(key) = key {
                    let effect = r.effect(key)?.ok_or(d::Error::NotFound)?;
                    assert_eq!(effect.op, op);
                    assert_eq!(effect.state, d::EffectState::Failed);
                }
                Ok(row)
            })
            .await
            .unwrap()
            .value;
        assert_eq!(stored.source, pending.0.source);
        assert_eq!(stored.owner, pending.0.owner);
        assert_eq!(stored.digest, pending.0.digest);
        assert_eq!(stored.revision, pending.0.revision + 1);
        assert_eq!(stored.state, d::OperationState::Failed);
        stored
    }
}
