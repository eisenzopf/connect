//! Phase accounting for an accepted native move. The scene describes
//! the private, muted target only. It carries no public route grant.
use super::*;
use crate::canonical_media::owner_move::NativeMove;
use crate::session_runtime::{
    replace_preparation::{PreparationOwner, Settled},
    replace_wiring::ServiceReplacer,
};
use connect_media::replace::{
    live::{Scene, SourceMedia},
    Lease, LeaseKind, LiveRefusal,
};

pub(crate) struct AudioOwner {
    root: crate::back_reference::BackRef<NativeMove>,
    owner: crate::back_reference::BackRef<ServiceReplacer>,
}

impl AudioOwner {
    pub(crate) fn new(root: &Arc<NativeMove>, owner: &Arc<ServiceReplacer>) -> Arc<Self> {
        Arc::new(Self {
            root: Arc::downgrade(root).into(),
            owner: Arc::downgrade(owner).into(),
        })
    }

    fn resolve(&self) -> Option<(Arc<NativeMove>, Arc<ServiceReplacer>)> {
        let root = self.root.upgrade()?;
        let owner = self.owner.upgrade()?;
        root.current().ok()?;
        let handle = root.prepared.get()?;
        if handle.cancellation().is_cancelled()
            || handle.is_committed()
            || !owner
                .native_plan(&handle.intent().operation_id)
                .is_some_and(|p| Arc::ptr_eq(&root, &p))
        {
            return None;
        }
        Some((root, owner))
    }

    fn scene(&self, original: &str) -> Option<ReplaceLive> {
        let (root, owner) = self.resolve()?;
        if original != root.original.as_str() {
            return None;
        }
        let mut live = owner.carriers.snapshot(Some(&root.original));
        let target = live.start.clone()?;
        let source = &target.source;
        let incumbent = match &source.source {
            SourceMedia::Native(active) if root.source.origin.device().is_some() => active,
            SourceMedia::Installed(active)
                if root.source.origin.installed().is_some()
                    && active.target.endpoint_transport
                        == connect_protocol::provisioning::EndpointTransport::Telephone
                    && active.target.runtime_connection_id
                        == root.source.origin.runtime_connection_id()
                    && active.target.connection.generation == root.source.origin.generation() =>
            {
                active
            }
            _ => return None,
        };
        let mut existing = std::collections::BTreeMap::new();
        for active in [incumbent.as_ref(), &source.retained] {
            existing.insert(
                (active.target.runtime_connection_id.clone(), None),
                active.clone(),
            );
        }
        let scene = Scene {
            current_sources: existing
                .keys()
                .map(|(connection, _)| connection.clone())
                .collect(),
            existing,
            // Directional subscription checks go to the owner at the media
            // boundary. The preparation scene alone permits no public pair.
            receive: Default::default(),
            supports_native_quic_established_cut: false,
            expires_at: target
                .expires_at
                .min(incumbent.expires_at)
                .min(source.retained.expires_at),
            media: target,
        };
        live.scene.plain = Some(Arc::new(scene));
        Some(live)
    }

    /// Confirmed decoder readiness alone must not publish the new device.
    /// C1 also waits for actual duplex IO, remote delivery and confirmation.
    pub(crate) async fn complete(&self, result: &Settled) -> bool {
        let Some((root, owner)) = self.resolve() else {
            return false;
        };
        let Settled::Proceed {
            activation: Some(_),
            lease: Some(lease),
        } = result
        else {
            return false;
        };
        if lease.kind != LeaseKind::Preparation
            || lease.original != root.original.as_str()
            || !owner
                .carriers
                .leases
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .current(lease)
        {
            return false;
        }
        if root.before_video_switch().await.is_err()
            || self.resolve().is_none()
            || !owner
                .carriers
                .leases
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .current(lease)
        {
            return false;
        }
        let required = {
            let index = owner.carriers.lock();
            let Some(entry) = index.get(&root.original) else {
                return false;
            };
            if entry.cancel_requested
                || entry.finished.is_some()
                || entry.slot != root.slot
                || !entry
                    .scope
                    .native
                    .as_ref()
                    .is_some_and(|p| Arc::ptr_eq(p, &root))
            {
                return false;
            }
            (entry.new.clone(), entry.required.clone())
        };
        // The target is not known to have negotiated overlap at admission.
        // Freeze the verified profile and satisfy the existing readiness
        // slots in one owner turn, before the chart issues its cut.
        let overlap = root.video_overlap();
        owner
            .owner()
            .turn(root.slot, |session| {
                let Some(generation) = session.attachment(&required.0).map(|a| a.generation) else {
                    return (false, Vec::new());
                };
                if let Some((track, policy)) = overlap {
                    if session
                        .negotiate_video_overlap(
                            &root.original,
                            &required.0,
                            generation,
                            track,
                            policy,
                        )
                        .is_err()
                    {
                        return (false, Vec::new());
                    }
                }
                let mut effects = Vec::new();
                for track in &required.1 {
                    let (state, next) = session.observe_ready(&root.original, track, generation);
                    if state == connect_session_runtime::ReadyOutcome::Stale {
                        return (false, Vec::new());
                    }
                    effects.extend(next);
                }
                (true, effects)
            })
            .unwrap_or(false)
    }
}

impl PreparationOwner for AudioOwner {
    fn snapshot(&self, original: &str) -> ReplaceLive {
        self.scene(original)
            .unwrap_or_else(|| ReplaceLive::assemble(OwnerSnapshot::default()))
    }

    fn now(&self) -> i64 {
        chrono::Utc::now().timestamp()
    }

    fn apply(&self, effect: MediaEffect) -> Option<u64> {
        let (root, owner) = self.resolve()?;
        if effect.is_durable() || effect_original(&effect) != root.original.as_str() {
            return None;
        }
        let mut index = owner.carriers.lock();
        let entry = index.get_mut(&root.original)?;
        if entry.cancel_requested
            || entry.finished.is_some()
            || !entry
                .scope
                .native
                .as_ref()
                .is_some_and(|p| Arc::ptr_eq(p, &root))
        {
            return None;
        }
        entry.revision = entry.revision.checked_add(1)?;
        entry.media_effects.push(effect);
        Some(entry.revision)
    }

    fn preparation_lease(&self, original: &str) -> Result<Lease, LiveRefusal> {
        let (root, owner) = self.resolve().ok_or(LiveRefusal::Stale)?;
        if original != root.original.as_str() {
            return Err(LiveRefusal::Forbidden);
        }
        root.install_private_audio()
            .map_err(|_| LiveRefusal::Forbidden)?;
        let mut leases = owner
            .carriers
            .leases
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        Ok(leases.issue(LeaseKind::Preparation, original))
    }
}
