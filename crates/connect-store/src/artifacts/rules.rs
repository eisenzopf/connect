//! File commands select the generated v3 chart before touching bulk data.
//! Rebuilding metadata consumes the verified effect witness, never file IO.
use super::{
    journal::{Action, Decision},
    Artifact, Error, Result,
};
use connect_orchestration::{
    typed::{
        artifact_content::{self as chart, ArtifactContent as Content, Event, GuardValues, State},
        Refusal,
    },
    Effect,
};
use connect_protocol::Operation;

fn step(
    from: Content,
    event: Event,
    facts: GuardValues,
    to: Content,
    effects: &[Effect],
) -> Result<()> {
    let (state, row) = chart::step(
        State {
            artifact_content: from,
        },
        event,
        &facts,
    )
    .map_err(|reason| match reason {
        Refusal::GuardRejected("currentAuthority" | "uploadInTime" | "frozenAudience") => {
            Error::forbidden()
        }
        Refusal::GuardRejected("finiteCapacity") => {
            Error::new("capacity-exceeded", "No reserved upload capacity")
        }
        Refusal::GuardRejected("currentRevision" | "uploadGeneration" | "byteProgress")
        | Refusal::OutOfState => {
            Error::new("conflict", "The upload state, generation or offset changed")
        }
        _ => Error::storage(),
    })?;
    if state.artifact_content != to || row.effects != effects {
        return Err(Error::storage());
    }
    Ok(())
}

pub(super) fn begin(current: bool, room: bool, audience: bool) -> Result<()> {
    step(
        Content::Absent,
        Event::ArtifactBegin,
        GuardValues {
            fact_current_authority: current,
            fact_reserved_capacity: room,
            fact_audience_and_reply_valid: audience,
            ..Default::default()
        },
        Content::Reserving,
        &[Effect::JournalReserveUpload],
    )
}

fn live(a: &Artifact, at: i64, revision: u64, current: bool) -> GuardValues {
    GuardValues {
        fact_current_authority: current,
        event_upload_generation_matches_fact_upload_generation: revision > 0,
        event_now: u64::try_from(at).ok(),
        fact_upload_deadline: u64::try_from(a.expires_at.unwrap_or(i64::MAX)).ok(),
        fact_offset: Some(a.received),
        ..Default::default()
    }
}

pub(super) fn request(
    op: &Operation,
    a: &Artifact,
    revision: u64,
    at: i64,
    current: bool,
    capacity: bool,
) -> Result<()> {
    let from = match a.state.as_str() {
        "uploading" => Content::Uploading,
        "ready" => Content::Ready,
        _ => return Err(Error::forbidden()),
    };
    let mut facts = live(a, at, revision, current);
    let (target, event, to, effects): (_, _, _, &[Effect]) = match op {
        Operation::ArtifactAppend {
            artifact_id,
            offset,
            ..
        }
        | Operation::ArtifactLinkAppend {
            artifact_id,
            offset,
            ..
        } => {
            facts.event_offset = Some(*offset);
            let event = if matches!(op, Operation::ArtifactAppend { .. }) {
                Event::ArtifactAppend
            } else {
                Event::ArtifactLinkAppend
            };
            (
                artifact_id,
                event,
                Content::Appending,
                &[Effect::BulkAppendOwnedChunk],
            )
        }
        Operation::ArtifactFinish { artifact_id, .. } => {
            facts.event_offset = Some(a.size);
            facts.fact_reserved_capacity = capacity;
            (
                artifact_id,
                Event::ArtifactFinish,
                Content::Verifying,
                &[Effect::BulkVerifyReservedGeneration],
            )
        }
        Operation::ArtifactDelete { artifact_id, .. } => (
            artifact_id,
            Event::ArtifactDelete,
            Content::Unavailable,
            &[
                Effect::AuthorityFenceArtifact,
                Effect::BulkDiscardOwnedGeneration,
                Effect::JournalTombstone,
            ],
        ),
        _ => return Err(Error::storage()),
    };
    facts.event_upload_generation_matches_fact_upload_generation &=
        *target == a.id && op.conversation_id() == Some(a.conversation_id.as_str());
    step(from, event, facts, to, effects)
}

/// verified_blob checks the owner, Conversation, upload ID, generation, hash
/// and length against the reserved worker. No second bulk read is needed.
pub(super) fn verification(
    a: &Artifact,
    revision: u64,
    now: i64,
    current: bool,
    generation: u64,
    result: &Result<String>,
) -> Result<()> {
    let mut facts = live(a, now, revision, current);
    facts.event_custody_matches_fact_custody = revision != 0 && generation == revision;
    match result {
        Ok(_) => {
            facts.event_digest_and_length_match = a.received == a.size;
            step(
                Content::Verifying,
                Event::UploadVerified,
                facts,
                Content::Publishing,
                &[Effect::JournalPublishComparedGeneration],
            )
        }
        Err(error) if error.code == "digest-mismatch" => step(
            Content::Verifying,
            Event::UploadHashFailed,
            facts,
            Content::Uploading,
            &[Effect::BulkDisposeCandidate],
        ),
        Err(_) => Ok(()),
    }
}

/// The signed reservation already records the immutable deadline. Its expiry
/// is a deterministic tombstone on replay, without a second timer write.
pub(super) fn expiry(
    a: &Artifact,
    revision: u64,
    armed: u64,
    id: &str,
    deadline: i64,
    now: i64,
) -> Result<()> {
    let from = match a.state.as_str() {
        "uploading" => Content::Uploading,
        "ready" => Content::Ready,
        _ => return Err(Error::storage()),
    };
    let mut facts = live(a, now, revision, false);
    facts.event_upload_generation_matches_fact_upload_generation &= revision == armed;
    facts.event_timer_matches_fact_upload_timer = a.expires_at == Some(deadline) && a.id == id;
    step(
        from,
        Event::ArtifactExpiry,
        facts,
        Content::Unavailable,
        &[
            Effect::AuthorityFenceArtifact,
            Effect::BulkDiscardOwnedGeneration,
            Effect::JournalTombstone,
        ],
    )
    .map_err(|_| Error::storage())
}

pub(crate) fn sharing(ready: bool, current: bool, expected: u64, revision: u64) -> Result<()> {
    let from = if ready {
        Content::Ready
    } else {
        Content::Unavailable
    };
    step(
        from,
        Event::FileShareChange,
        GuardValues {
            fact_current_authority: current,
            event_revision: Some(expected),
            fact_revision: Some(revision),
            ..Default::default()
        },
        Content::Ready,
        &[Effect::AuthorityChangeArtifactAccess],
    )
}

fn settle(
    from: Content,
    event: Event,
    to: Content,
    seq: i64,
    correlated: bool,
    same_generation: bool,
) -> Result<()> {
    step(
        from,
        event,
        GuardValues {
            event_applied_witness: seq > 0,
            event_custody_matches_fact_custody: correlated,
            event_upload_generation_matches_fact_upload_generation: same_generation,
            ..Default::default()
        },
        to,
        &[],
    )
    .map_err(|_| Error::storage())
}

/// Only the checked journal Decision (including its owner, request and
/// immutable address) may complete the transition on commit or replay.
pub(super) fn committed(d: &Decision, seq: i64, prior: Option<(&Artifact, u64)>) -> Result<()> {
    let scope = d.tenant > 0 && d.owner.key > 0 && d.conversation > 0 && !d.request.is_empty();
    let correlated = scope
        && prior.is_some_and(|(a, _)| {
            a.id == d.id && a.conversation_id == d.cid && a.owner_id == d.owner.identity
        });
    let generation = prior.is_some_and(|(_, last)| last.checked_add(1) == Some(d.revision));
    match &d.action {
        Action::Begin { metadata, .. } => settle(
            Content::Reserving,
            Event::UploadReserved,
            Content::Uploading,
            seq,
            scope
                && prior.is_none()
                && metadata.id == d.id
                && metadata.conversation_id == d.cid
                && metadata.owner_id == d.owner.identity
                && d.revision == 1,
            false,
        ),
        Action::Range(_) => settle(
            Content::Appending,
            Event::UploadChunkRecorded,
            Content::Uploading,
            seq,
            correlated,
            generation,
        ),
        Action::Publish => settle(
            Content::Publishing,
            Event::UploadReady,
            Content::Ready,
            seq,
            correlated,
            generation,
        ),
        Action::Delete if !correlated || !generation || seq <= 0 => Err(Error::storage()),
        Action::Delete | Action::Rejected { .. } | Action::Unchanged => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expiry_requires_an_exact_armed_upload_and_sharing_requires_a_live_revision() {
        let a = Artifact {
            id: "file".into(),
            state: "ready".into(),
            expires_at: Some(22),
            created_at: 1,
            received: 8,
            size: 8,
            conversation_id: "conversation".into(),
            owner_id: "owner".into(),
            name: "example".into(),
            media_type: "text/plain".into(),
            sha256: "0".repeat(64),
        };
        let mismatch = Err(Error::new("digest-mismatch", "unexpected digest"));
        verification(&a, 3, 21, true, 3, &mismatch).unwrap();
        assert!(verification(&a, 3, 21, true, 2, &mismatch).is_err());
        assert!(verification(&a, 3, 21, true, 2, &Ok("blob".into())).is_err());
        expiry(&a, 1, 1, "file", 22, 22).unwrap();
        assert!(expiry(&a, 2, 1, "file", 22, 22).is_err());
        for (id, deadline, at, generation) in [
            ("other", 22, 22, 1),
            ("file", 21, 22, 1),
            ("file", 22, 21, 1),
            ("file", 22, 22, 0),
        ] {
            assert!(expiry(&a, generation, 1, id, deadline, at).is_err());
        }
        sharing(true, true, 2, 2).unwrap();
        assert!(sharing(false, true, 2, 2).is_err());
        assert!(sharing(true, false, 2, 2).is_err());
        assert!(sharing(true, true, 1, 2).is_err());
    }

    #[test]
    fn a_file_reservation_needs_current_authority_frozen_recipients_and_capacity() {
        begin(true, true, true).unwrap();
        for (a, b, c) in [
            (false, true, true),
            (true, false, true),
            (true, true, false),
        ] {
            assert!(begin(a, b, c).is_err());
        }
    }

    #[test]
    fn chunk_and_publish_require_their_own_generation_and_applied_witness() {
        for (from, event, to) in [
            (
                Content::Appending,
                Event::UploadChunkRecorded,
                Content::Uploading,
            ),
            (Content::Publishing, Event::UploadReady, Content::Ready),
        ] {
            settle(from, event, to, 8, true, true).unwrap();
            assert!(settle(from, event, to, 0, true, true).is_err());
            assert!(settle(from, event, to, 8, false, true).is_err());
            assert!(settle(from, event, to, 8, true, false).is_err());
        }
    }
}
