//! Test-only observation of owner memory for one live replace (replace
//! step E-e). Fixtures restate assertions that read the old Store replace
//! tables against this view. Never on a live path.
use super::{DurableSink, MediaEffect, ReplaceMedia};
use super::{OriginalId, Replacer};

/// What the Session owner holds in memory for one live replace.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplaceOwnerView {
    /// Owner-only media effects the owner took, in order, each as its
    /// `Debug` form, which starts with the variant name (for example
    /// `Prepared`, `Allocated`, `Started`, `Committed`).
    /// Durable effects (`DialBegun`, `CutBegun`, `Finished`) never enter
    /// owner memory: they go to connect-durable.
    pub phases: Vec<String>,
    /// The credential that submitted the replace, as admission recorded it.
    pub credential: String,
    /// The media path finished preparation (strict gate 1).
    pub prepared: bool,
    /// The owner's receipt state, by name.
    pub receipt: Option<String>,
    /// The candidate the owner's snapshot names.
    pub candidate: Option<ReplaceCandidateView>,
    /// The source the owner's context moves from.
    pub source: Option<ReplaceSourceView>,
    /// The private consultation the target connection belongs to, as the
    /// owner's start (else media) snapshot names it.
    pub private_consultation: Option<String>,
    /// The telephone leg's audio resources the owner holds (C4).
    pub telephone_audio: Option<connect_media::replace::live::TelephoneAudio>,
    /// The journal audience the owner resolved at admission.
    pub recipients: Vec<String>,
    /// Whether the owner holds a cancel request for this replace.
    pub cancel_requested: bool,
    /// Owner revision of this replace.
    pub revision: u64,
    /// Unix milliseconds, as admission set it.
    pub expires_at: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplaceSourceView {
    pub connection_id: String,
    pub runtime_connection_id: String,
    pub generation: u64,
    pub role: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplaceCandidateView {
    pub connection_id: String,
    pub runtime_connection_id: String,
    pub generation: u64,
    pub expires_at: i64,
}

fn name(effect: &MediaEffect) -> String {
    format!("{effect:?}")
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Owner memory for `original`, or None when the owner holds no live
    /// replace under that ID.
    /// Replaces the owner holds (live or retained).
    pub(crate) fn owner_count_for_test(&self) -> usize {
        self.carriers.lock().len()
    }

    pub(crate) fn owner_view_for_test(&self, original: &OriginalId) -> Option<ReplaceOwnerView> {
        let (
            phases,
            credential,
            recipients,
            prepared,
            slot,
            revision,
            expires_at,
            cancel_requested,
        ) = {
            let live = self.carriers.lock();
            let entry = live.get(original)?;
            (
                entry.media_effects.iter().map(name).collect::<Vec<_>>(),
                entry.credential.clone(),
                entry.recipients.clone(),
                entry.prepared,
                entry.slot,
                entry.revision,
                entry.record.expires_at,
                entry.cancel_requested,
            )
        };
        let receipt = self
            .owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| format!("{:?}", r.state));
        let snapshot = self.carriers.snapshot(Some(original));
        let source = snapshot.context.as_ref().map(|c| ReplaceSourceView {
            connection_id: c.source_connection_id.clone(),
            runtime_connection_id: c.source_runtime_connection_id.clone(),
            generation: c.source_generation,
            role: c.role.clone(),
        });
        let private_consultation = snapshot
            .start
            .as_ref()
            .or(snapshot.media.as_ref())
            .and_then(|m| m.target.private_consultation.clone());
        let telephone_audio = snapshot
            .telephone_scene
            .as_ref()
            .map(|s| s.audio.clone())
            .or_else(|| {
                snapshot
                    .telephone_media
                    .as_ref()
                    .map(|m| m.snapshot.media.clone())
            });
        let candidate = snapshot.candidate.map(|c| ReplaceCandidateView {
            connection_id: c.connection_id,
            runtime_connection_id: c.runtime_connection_id,
            generation: c.generation,
            expires_at: c.expires_at,
        });
        Some(ReplaceOwnerView {
            phases,
            credential,
            prepared,
            receipt,
            candidate,
            source,
            private_consultation,
            telephone_audio,
            recipients,
            cancel_requested,
            revision,
            expires_at,
        })
    }
}

impl<M: ReplaceMedia> Replacer<super::super::durable_binding::DurableBinding, M> {
    /// The connect-durable binding this replacer writes through.
    pub(crate) fn durable_for_test(&self) -> &super::super::durable_binding::DurableBinding {
        &self.carriers.sink
    }
}
