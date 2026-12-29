//! A new immutable media origin after an exact observed credential rotation.
use super::*;
use connect_store::NativeCredentialRefreshPlan;
use rvoip_core::staged_streams::{PacketEpoch, StreamController};
use rvoip_uctp::v2::auth_dispatch::VerifiedCredentialRefresh;
use std::sync::OnceLock;

#[derive(Default)]
pub(crate) struct CredentialFences {
    target: OnceLock<Arc<dyn PacketEpoch>>,
    source: OnceLock<Arc<dyn PacketEpoch>>,
    private_dependencies: [OnceLock<(String, Arc<dyn PacketEpoch>)>; 3],
}

impl CredentialFences {
    pub(crate) fn fence(&self, source: bool, epoch: Arc<dyn PacketEpoch>) {
        let side = if source { &self.source } else { &self.target };
        // An immutable route always refers to the same credential on each
        // side. Re-checking a prepared attempt cannot retarget its old fence.
        let _ = side.set(epoch);
    }

    pub(crate) fn current(&self) -> bool {
        [&self.target, &self.source]
            .into_iter()
            .all(|side| side.get().is_none_or(|epoch| epoch.current()))
            && self
                .private_dependencies
                .iter()
                .all(|slot| slot.get().is_none_or(|(_, epoch)| epoch.current()))
    }

    pub(crate) fn fence_dependency(
        &self,
        id: &str,
        epoch: Arc<dyn PacketEpoch>,
    ) -> ControlResult<()> {
        let mut candidate = (id.to_owned(), epoch);
        for slot in &self.private_dependencies {
            if slot.get().is_none() {
                match slot.set(candidate) {
                    Ok(()) => return Ok(()),
                    Err(rejected) => candidate = rejected,
                }
            }
            if slot.get().is_some_and(|(original, _)| original == id) {
                return Ok(());
            }
        }
        Err(StreamControlError::Authority)
    }
}

/// Exact original Core controller retained only weakly. Publication of its
/// existing credential snapshot chooses the matching immutable owner.
#[derive(Clone)]
pub(crate) struct RtpCredentialOwner {
    pub(crate) previous: Arc<Connection>,
    pub(crate) successor: Arc<Connection>,
    controller: Weak<StreamController>,
    previous_revision: u64,
}

struct ControllerCredentialEpoch {
    controller: Weak<StreamController>,
    revision: u64,
}

impl PacketEpoch for ControllerCredentialEpoch {
    fn current(&self) -> bool {
        self.controller
            .upgrade()
            .is_some_and(|ctrl| ctrl.credential_revision() == self.revision)
    }
}

impl RtpCredentialOwner {
    pub(crate) fn new(
        previous: Arc<Connection>,
        successor: Arc<Connection>,
        controller: &Arc<StreamController>,
        previous_revision: u64,
    ) -> ControlResult<Self> {
        if controller.credential_revision() != previous_revision
            || !controller.matches_data_credential(&previous.principal)
        {
            return Err(StreamControlError::Authority);
        }
        Ok(Self {
            previous,
            successor,
            controller: Arc::downgrade(controller),
            previous_revision,
        })
    }

    pub(crate) fn previous_current(&self) -> bool {
        self.controller
            .upgrade()
            .is_some_and(|ctrl| ctrl.credential_revision() == self.previous_revision)
    }

    pub(crate) fn successor_current(&self) -> bool {
        self.controller
            .upgrade()
            .is_some_and(|ctrl| ctrl.credential_revision() == self.previous_revision + 1)
    }

    pub(crate) fn matches(&self, entry: &Arc<Connection>) -> bool {
        (Arc::ptr_eq(entry, &self.previous) && self.previous_current())
            || (Arc::ptr_eq(entry, &self.successor) && self.successor_current())
    }

    pub(crate) fn selected(&self) -> ControlResult<Arc<Connection>> {
        if self.previous_current() {
            Ok(self.previous.clone())
        } else if self.successor_current() {
            Ok(self.successor.clone())
        } else {
            Err(StreamControlError::Authority)
        }
    }

    pub(crate) fn epoch_for(&self, entry: &Arc<Connection>) -> ControlResult<Arc<dyn PacketEpoch>> {
        let revision = if Arc::ptr_eq(entry, &self.previous) {
            self.previous_revision
        } else if Arc::ptr_eq(entry, &self.successor) {
            self.previous_revision + 1
        } else {
            return Err(StreamControlError::Authority);
        };
        Ok(Arc::new(ControllerCredentialEpoch {
            controller: self.controller.clone(),
            revision,
        }))
    }
}

pub(crate) struct Invocation {
    pub policy: Arc<Policy>,
    pub plan: Arc<NativeCredentialRefreshPlan>,
    pub grant: Arc<crate::peer_authority::Grant>,
    pub refresh: Arc<VerifiedCredentialRefresh>,
    pub index: usize,
    pub next: Arc<Connection>,
}
struct Lease {
    owner: MediaOwner,
    invocation: Arc<Invocation>,
}
impl MediaAuthorityLease for Lease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        self.invocation.current()?;
        Ok(Box::new(self.owner.clone()))
    }
}
impl Clone for Invocation {
    fn clone(&self) -> Self {
        Self {
            policy: self.policy.clone(),
            plan: self.plan.clone(),
            grant: self.grant.clone(),
            refresh: self.refresh.clone(),
            index: self.index,
            next: self.next.clone(),
        }
    }
}
impl Invocation {
    fn current(&self) -> ControlResult<()> {
        if !self.plan.current() || !self.grant.proof.current() || !self.refresh.current() {
            return Err(StreamControlError::Authority);
        }
        Ok(())
    }
    pub(super) fn control(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        self.current()?;
        if !std::ptr::eq(policy, Arc::as_ptr(&self.policy)) {
            return Err(StreamControlError::Authority);
        }
        policy.scope(scope, &self.next)?;
        let target = &self.plan.targets()[self.index];
        match intent {
            MediaControlIntent::RebindCredential {
                previous,
                expected_credential_revision,
                expected_stream_revision,
            } if *expected_credential_revision == target.expected_credential_revision()
                && *expected_stream_revision == target.stream_revision()
                && rvoip_core::staged_streams::reliable_data::same_credential(
                    previous,
                    &self.refresh.previous().principal,
                ) =>
            {
                ()
            }
            _ => return Err(StreamControlError::Authority),
        }
        let owner = self.next.owner(target.view(), scope.principal, false)?;
        let owner = self
            .next
            .activation()?
            .ok_or(StreamControlError::NotReady)?
            .current(owner)?;
        MediaControl::new(
            Box::new(Lease {
                owner,
                invocation: Arc::new(self.clone()),
            }),
            self.refresh.cancellation(),
            self.refresh.deadline(),
        )
    }
}
impl Policy {
    pub(crate) fn connections(&self) -> ControlResult<Vec<Arc<Connection>>> {
        Ok(self
            .entries
            .lock()
            .map_err(denied)?
            .values()
            .cloned()
            .collect())
    }
    pub(crate) fn successor(
        self: &Arc<Self>,
        old: &Arc<Connection>,
        origin: Arc<NativeMediaOrigin>,
        principal: AuthenticatedPrincipal,
    ) -> ControlResult<Arc<Connection>> {
        let installed = self.entry(&ConnectionId::from_string(
            old.origin.runtime_connection_id(),
        ))?;
        if !Arc::ptr_eq(&installed, old)
            || !old.principal.has_same_owner(&principal)
            || origin.offer_record_id() != old.origin.offer_record_id()
            || origin.credential_epoch() != old.origin.credential_epoch() + 1
        {
            return Err(StreamControlError::Authority);
        }
        let next = Arc::new(Connection {
            original_view: old.original_view.clone(),
            domain: Arc::downgrade(self).into(),
            origin,
            principal,
            profile: old.profile.clone(),
            plan: old.plan.clone(),
            enrollment: Default::default(),
            snapshots: Default::default(),
            private_audio_retired: old.private_audio_retired.clone(),
            physical_retirement: old.physical_retirement.clone(),
            established_quic: old
                .established_quic
                .as_ref()
                .map(|original| original.credential_successor()),
            lifetime: Default::default(),
            negotiated_remote: Published::new(
                old.negotiated_remote
                    .snapshot()
                    .map_err(denied)?
                    .as_ref()
                    .clone(),
            ),
            activation: Published::new(old.activation.snapshot().map_err(denied)?.as_ref().clone()),
            binding: Published::new(old.binding.snapshot().map_err(denied)?.as_ref().clone()),
            preparation: Published::new(
                old.preparation.snapshot().map_err(denied)?.as_ref().clone(),
            ),
            owner_view: old.owner_view.clone(),
            owner_attachment: old.owner_attachment.clone(),
            renewed: Default::default(),
            routes: old.routes.clone(),
        });
        Ok(next)
    }
    /// Core can already have selected the successor while the original
    /// service entry is still visible. This is a custody hint only. It
    /// never permits a packet or command under the prior credential.
    pub(crate) fn credential_install_pending(
        &self,
        id: &ConnectionId,
        previous: &Arc<Connection>,
    ) -> bool {
        self.credential_rtp.snapshot().is_ok_and(|owners| {
            owners.get(id).is_some_and(|owner| {
                Arc::ptr_eq(previous, &owner.previous) && owner.successor_current()
            })
        })
    }

    /// Swap only the checked original incarnations. Old Arcs retain old origins;
    /// queued work never acquires successor credentials by registry lookup.
    pub(crate) fn install_successors(
        &self,
        pairs: &[(Arc<Connection>, Arc<Connection>)],
    ) -> ControlResult<()> {
        let mut entries = self.entries.lock().map_err(denied)?;
        for (old, _) in pairs {
            let id = ConnectionId::from_string(old.origin.runtime_connection_id());
            if !old
                .physical_retirement
                .can_install_credential(old, entries.get(&id))
            {
                return Err(StreamControlError::Authority);
            }
        }
        for (old, next) in pairs {
            if let Some(old) = &old.established_quic {
                old.retire();
            }
            entries.insert(
                ConnectionId::from_string(next.origin.runtime_connection_id()),
                next.clone(),
            );
        }
        drop(entries);
        for (old, _) in pairs {
            // Only now can the ordinary route answer for the new sign-in.
            old.renewed
                .store(true, std::sync::atomic::Ordering::Release);
            old.physical_retirement.changed.notify_waiters();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Sample(AtomicBool);

    impl PacketEpoch for Sample {
        fn current(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }

    #[test]
    fn repeated_private_credential_changes_keep_each_original_dependency_fence() {
        let fences = CredentialFences::default();
        let primary = Arc::new(Sample(AtomicBool::new(true)));
        let remote = Arc::new(Sample(AtomicBool::new(true)));
        fences.fence_dependency("primary", primary.clone()).unwrap();
        fences.fence_dependency("retained", remote.clone()).unwrap();
        fences
            .fence_dependency("candidate", Arc::new(Sample(AtomicBool::new(true))))
            .unwrap();
        fences
            .fence_dependency("primary", Arc::new(Sample(AtomicBool::new(false))))
            .unwrap();
        assert!(fences.current());
        assert!(fences
            .fence_dependency("foreign", Arc::new(Sample(AtomicBool::new(true))))
            .is_err());
        remote.0.store(false, Ordering::Release);
        assert!(!fences.current());
    }
}
