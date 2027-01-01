//! Pure current source planning for snapshot/event exclusion. No retained grant.
use super::*;
use crate::{AuthorityMode, AuthorityScope};
pub(super) struct Prepared {
    // This immutable member belongs only to the current projection. Scope
    // discovery and the held read each prepare their own admission.
    pub member: connect_protocol::membership::MemberView,
    pub size: usize,
    pub maximum: Window,
    pub after: Option<Through>,
    pub lease: Lease,
    pub needs_resync: bool,
}
pub(super) fn prepare(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    query: &EventQuery,
    store: &Store,
    tokens: &cursor::EventKey<'_>,
    bound: Option<&crate::PeerSubscriptionCommand>,
) -> Result<Prepared> {
    connect_protocol::transitions::id(cid)?;
    actor.require("conversation.subscribe")?;
    let member = audience::member(c, &actor.identity_id, cid, true)?;
    let epoch = member.membership_epoch;
    let size = limit(store, query.limit)?.min(EVENT_QUEUE_LIMIT);
    if query.wait_ms > 30_000
        || query
            .lease_seconds
            .is_some_and(|v| v == 0 || v > SNAPSHOT_LEASE_SECONDS)
    {
        return Err(invalid());
    }
    let ceiling = scope(actor)?;
    if bound.is_some_and(|command| {
        command
            .actor_epoch
            .as_ref()
            .is_some_and(|(id, expected)| id != &member.participant_id || *expected != epoch)
            || command
                .ceiling
                .as_ref()
                .is_some_and(|expected| expected != &ceiling)
    }) {
        return Err(Error::forbidden());
    }
    let mut ceiling_changed = false;
    let after = query
        .after
        .as_deref()
        .map(|value| {
            let p: Position = tokens.open(value)?;
            if p.purpose != "journal"
                || p.identity != actor.identity_id
                || p.conversation != cid
                || p.epoch != epoch
            {
                return Err(Error::forbidden());
            }
            ceiling_changed = p.ceiling != ceiling;
            Ok(p.through)
        })
        .transpose()?;
    let maximum = Window::capture(c, after)?;
    let mut expired = false;
    let mut lease = if let Some(value) = &query.lease {
        let lease: Lease = tokens.open(value)?;
        if lease.purpose != "subscription"
            || lease.identity != actor.identity_id
            || lease.credential != actor.credential_id
            || lease.conversation != cid
            || lease.epoch != epoch
        {
            return Err(Error::forbidden());
        }
        // A valid lease from this exact credential and membership cannot
        // extend a previous ceiling. Issue a fresh authorized snapshot.
        ceiling_changed |= lease.ceiling != ceiling;
        expired = lease.runtime != store.link_epoch || lease.expires_at <= crate::now();
        lease
    } else {
        Lease {
            purpose: "subscription".into(),
            identity: actor.identity_id.clone(),
            credential: actor.credential_id.clone(),
            conversation: cid.into(),
            epoch,
            ceiling,
            runtime: store.link_epoch.clone(),
            expires_at: actor.expires_at.min(
                crate::now() + i64::from(query.lease_seconds.unwrap_or(SNAPSHOT_LEASE_SECONDS)),
            ),
        }
    };
    lease.expires_at = lease.expires_at.min(actor.expires_at);
    let needs_resync = expired || maximum.lost || ceiling_changed;
    Ok(Prepared {
        member,
        size,
        maximum,
        after,
        lease,
        needs_resync,
    })
}
fn base(c: &Connection, actor: &Actor, cid: &str) -> Result<Vec<AuthorityScope>> {
    let mut result = crate::authority_admission::conversation_scopes(c, cid, AuthorityMode::Read)?;
    result.push(AuthorityScope::identity(
        &actor.identity_id,
        AuthorityMode::Read,
    )?);
    Ok(result)
}
fn identity(scopes: &mut Vec<AuthorityScope>, id: &str) -> Result<()> {
    scopes.push(AuthorityScope::identity(id, AuthorityMode::Read)?);
    Ok(())
}
fn resource(
    c: &Connection,
    cid: &str,
    kind: connect_protocol::membership::ContentKind,
    id: &str,
    scopes: &mut Vec<AuthorityScope>,
) -> Result<()> {
    if let Some(owner) = audience::source_owner(c, cid, kind, id)? {
        identity(scopes, &owner)?;
    }
    Ok(())
}
fn operation(
    c: &Connection,
    actor: &Actor,
    operation_id: &str,
    scopes: &mut Vec<AuthorityScope>,
) -> Result<()> {
    let sources = crate::transitions::operation_source_scopes(
        c,
        actor,
        &crate::PeerOperationClaim {
            action: connect_protocol::transitions::OperationAction::Get {
                operation_id: operation_id.into(),
            },
            conversation_id: None,
            session_id: None,
            connection_id: None,
        },
        true,
    )?;
    // Snapshot/event projection does not recover a worker or mutate operation
    // metadata. Keep every validated source fence as a reader, so a pending
    // native invocation can coexist with its own authorized status snapshot.
    scopes.extend(sources.iter().map(AuthorityScope::read_scope));
    Ok(())
}
pub(super) fn snapshot_items(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    items: &[SnapshotItem],
    scopes: &mut Vec<AuthorityScope>,
) -> Result<()> {
    use connect_protocol::membership::ContentKind;
    for item in items {
        match item {
            SnapshotItem::Participant(member) => identity(scopes, &member.identity_id)?,
            SnapshotItem::Session(value) => {
                resource(c, cid, ContentKind::Session, &value.id, scopes)?;
            }
            SnapshotItem::Record(value) => {
                resource(c, cid, ContentKind::Session, value.session_id(), scopes)?;
            }
            SnapshotItem::Operation(value) => operation(c, actor, &value.operation_id, scopes)?,
            SnapshotItem::ProviderCall(value) => {
                resource(c, cid, ContentKind::Session, &value.session_id, scopes)?
            }
            _ => (),
        }
    }
    Ok(())
}
pub(crate) fn snapshot_scopes(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    query: &SnapshotQuery,
    store: &Store,
) -> Result<Vec<AuthorityScope>> {
    if query.page.is_some() {
        // A page is an exact frozen projection with its existing token, epoch,
        // credential and current source validation. Keep that path unchanged.
        let items = snapshots::scope_items(c, actor, cid, query, store)?;
        return snapshot_projection_scopes(c, actor, cid, &items);
    }
    authorize(c, actor, cid, "conversation.get")?;
    limit(store, query.limit)?;
    snapshots::visit_sources(c, actor, cid, |_| Ok(()))
}
/// Plan the exact trusted projection already captured in this SQL transaction.
/// This retains no authorization or facts for a later invocation.
pub(super) fn snapshot_projection_scopes(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    items: &[SnapshotItem],
) -> Result<Vec<AuthorityScope>> {
    let mut scopes = base(c, actor, cid)?;
    snapshot_items(c, actor, cid, items, &mut scopes)?;
    AuthorityScope::merged(&scopes)
}
pub(crate) fn event_scopes(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    query: &EventQuery,
    store: &Store,
) -> Result<Vec<AuthorityScope>> {
    // Discovery has its own SQL snapshot and key. Never carry either
    // across acquisition of the authority readers.
    crate::authority_facts::steady(c, |tx| {
        let tokens = cursor::EventKey::new(tx);
        let plan = prepare(tx, actor, cid, query, store, &tokens, None)?;
        if plan.after.is_none() || plan.needs_resync {
            return snapshot_scopes(
                tx,
                actor,
                cid,
                &SnapshotQuery {
                    page: None,
                    limit: Some(plan.size as u32),
                },
                store,
            );
        }
        let (events, _, _) = journal::page(tx, actor, cid, &plan, &tokens)?;
        event_projection_scopes(tx, actor, cid, &events)
    })
}

/// Compute coverage from the selected, byte-bounded prefix. No SQL lookup
/// by event ID can switch the source or its operation owner after projection.
pub(super) fn event_projection_scopes(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    events: &[journal::Projection],
) -> Result<Vec<AuthorityScope>> {
    use connect_protocol::membership::ContentKind;
    let mut scopes = base(c, actor, cid)?;
    for selected in events {
        let event = &selected.event;
        if let Some(owner) = &selected.owner {
            identity(&mut scopes, owner)?;
        }
        match &event.data {
            JournalData::NativeDataWrite(value) => {
                operation(
                    c,
                    actor,
                    event.operation_id.as_deref().ok_or_else(Error::storage)?,
                    &mut scopes,
                )?;
                resource(c, cid, ContentKind::Message, &value.message_id, &mut scopes)?;
                let target =
                    crate::authority_facts::participant_identity(c, cid, &value.participant_id)?
                        .ok_or_else(Error::storage)?;
                identity(&mut scopes, &target)?;
            }
            JournalData::ConnectionPrepared(value) => {
                resource(c, cid, ContentKind::Session, &value.session_id, &mut scopes)?;
            }
            JournalData::ConnectionRetired(value) | JournalData::ConnectionReady(value) => {
                resource(c, cid, ContentKind::Session, &value.session_id, &mut scopes)?;
            }
            JournalData::Message(value) => {
                identity(&mut scopes, &value.sender)?;
                resource(c, cid, ContentKind::Message, &value.id, &mut scopes)?;
                for attachment in &value.attachments {
                    resource(c, cid, ContentKind::Artifact, &attachment.id, &mut scopes)?;
                }
                if let Some(parent) = &value.in_reply_to_msg {
                    resource(c, cid, ContentKind::Message, parent, &mut scopes)?;
                }
            }
            JournalData::Artifact(value) => identity(&mut scopes, &value.owner_id)?,
            JournalData::ProviderCall(value) => {
                resource(c, cid, ContentKind::Session, &value.session_id, &mut scopes)?
            }
            JournalData::Record(value) => {
                resource(
                    c,
                    cid,
                    ContentKind::Session,
                    value.session_id(),
                    &mut scopes,
                )?;
            }
            JournalData::SessionParticipantJoined(value) => {
                resource(c, cid, ContentKind::Session, &value.session.id, &mut scopes)?;
                identity(&mut scopes, &value.participant.identity_id)?;
            }
            JournalData::SessionParticipantLeft(value) => {
                resource(c, cid, ContentKind::Session, &value.session.id, &mut scopes)?;
                let who =
                    crate::authority_facts::participant_identity(c, cid, &value.participant_id)?
                        .ok_or_else(Error::storage)?;
                identity(&mut scopes, &who)?;
            }
            JournalData::SessionStarted(value) => {
                resource(c, cid, ContentKind::Session, &value.session.id, &mut scopes)?;
                for p in &value.participants_present {
                    let who = crate::authority_facts::participant_identity(c, cid, p)?
                        .ok_or_else(Error::storage)?;
                    identity(&mut scopes, &who)?;
                }
            }
            JournalData::SessionEnded(value) => {
                resource(c, cid, ContentKind::Session, &value.session.id, &mut scopes)?;
            }
            JournalData::SessionControl(value) => {
                resource(c, cid, ContentKind::Session, &value.id, &mut scopes)?;
            }
            JournalData::Session(value) => {
                identity(&mut scopes, &value.initiator_id)?;
                identity(&mut scopes, &value.participant_id)?;
            }
            JournalData::Membership {
                identity_id: Some(id),
                ..
            } => identity(&mut scopes, id)?,
            JournalData::Operation { operation_id, .. } => {
                if !selected.runtime_operation {
                    operation(c, actor, operation_id, &mut scopes)?
                }
            }
            _ => (),
        }
    }
    AuthorityScope::merged(&scopes)
}

/// A valid read can gain sources between planning and the SQL transaction.
/// Refuse that page without advancing its cursor; reacquire a fresh complete
/// guard after releasing this one, never upgrade beneath a queued writer.
#[track_caller]
pub(crate) fn changed() -> Error {
    refused("sources changed");
    Error::new("authority-busy", CHANGED)
}

/// What a read answers while a Session change of its conversation is being
/// saved or published. The change ends by itself, and `Store::settled`
/// waits for that end.
pub(crate) const UNSETTLED: &str =
    "A Session change is being published; retry the same cursor under fresh authority";

/// A Session change of the conversation is under way. Refuse the page
/// without advancing its cursor.
#[track_caller]
pub(crate) fn unsettled() -> Error {
    refused("session change under way");
    Error::new("authority-busy", UNSETTLED)
}

pub(crate) const READERS: &str = "Snapshot metadata readers are already in use";
pub(crate) const CONTINUATIONS: &str = "Snapshot continuation slots are in use";
const CHANGED: &str = "Read sources changed; retry the same cursor under fresh authority";

/// What a read answers when a Session it asks for is getting another roster.
/// `Store::rosters_settle` ends when that change does. One that changed
/// under a read that had already consulted it is `changed` instead.
pub(crate) const ROSTER: &str = "Session roster is changing";
/// The same, met in one Session of the read.
pub(crate) const MEMBERSHIP: &str = "Session membership is changing";
/// The same: its owner has still to publish the next roster.
pub(crate) const UNPUBLISHED: &str = "Session membership is being published";

/// What a read that cannot wait answers when a completed offer of its
/// conversation is not listed yet. `Store::offer_listing_changes` ends
/// when that changes.
pub(crate) const UNLISTED: &str = "A completed offer is not listed yet; retry the same read";

/// Why a read was refused as busy, for a caller that holds nothing of the
/// read any more and may so wait for the reason to pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadRefusal {
    /// A Session change of the conversation is being saved or published.
    SessionChange,
    /// The read's sources changed between its plan and its transaction.
    SourcesChanged,
    /// Every metadata reader was in use by other reads.
    ReadersInUse,
    /// A frozen first page could not publish its continuation.
    ContinuationInUse,
    /// A Session of the conversation is getting another roster.
    RosterChanging,
    /// A completed offer of the conversation is not listed yet.
    OfferUnlisted,
}

impl ReadRefusal {
    /// The refusal of a read that its caller found out before it was taken.
    #[track_caller]
    pub fn session_change() -> Error {
        unsettled()
    }
    pub fn of(error: &Error) -> Option<Self> {
        match (error.code.as_str(), error.message.as_str()) {
            ("authority-busy", UNSETTLED) => Some(Self::SessionChange),
            ("authority-busy", CHANGED) => Some(Self::SourcesChanged),
            ("authority-busy", ROSTER | MEMBERSHIP | UNPUBLISHED) => Some(Self::RosterChanging),
            ("authority-busy", READERS) => Some(Self::ReadersInUse),
            ("authority-busy", UNLISTED) => Some(Self::OfferUnlisted),
            ("unavailable", CONTINUATIONS) => Some(Self::ContinuationInUse),
            _ => None,
        }
    }
}

/// Say where a read was refused as busy. The place alone is logged.
#[track_caller]
pub(crate) fn refused(why: &'static str) {
    let place = std::panic::Location::caller();
    tracing::info!(
        target: "connect_store::read_refusal",
        place = %format_args!("{}:{}", place.file(), place.line()),
        why,
        "A read was refused as busy"
    );
}
