//! An installation cursor counts ordinary and durable facts in commit order.
//! Only the source address is durable. Resolve current viewers and intersect
//! the exact recipient appearances before projecting content into a model.
use super::*;
use crate::events::order;
use crate::{
    audience,
    messages::journal::providers::{context_messages, PrivateSource},
};
use connect_protocol::{
    events::{JournalData, RecordAvailability},
    membership::{ContentKind, MemberView},
};

fn storage<T>(_: T) -> Error {
    Error::storage()
}

struct Scope<'a> {
    actor: &'a Actor,
    delegate: Option<&'a Actor>,
    current: MemberView,
    listeners: Vec<MemberView>,
    private: bool,
    /// A person reads their own context, so a private line shared with them shows.
    personal: bool,
}
/// Only a person recalls their own private transcripts this way. An AI's own
/// view is provider memory, which excludes them outside the consultation.
fn is_person(member: &MemberView) -> bool {
    use connect_protocol::provisioning::IdentityKind;
    matches!(member.kind, IdentityKind::Human | IdentityKind::External)
}
impl<'a> Scope<'a> {
    fn capture(
        c: &Connection,
        actor: &'a Actor,
        cid: &str,
        peer: Option<&'a str>,
        delegate: Option<&'a Actor>,
        private: Option<&str>,
        audience: Option<&[(String, String, u64)]>,
        own: bool,
    ) -> Result<Self> {
        let current = audience::member(c, &actor.identity_id, cid, true)?;
        let mut listeners = Vec::new();
        for (who, pid, epoch) in audience.unwrap_or_default() {
            let listener = audience::member(c, who, cid, true)?;
            if listener.participant_id != *pid || listener.membership_epoch != *epoch {
                return Err(Error::forbidden());
            }
            listeners.push(listener);
        }
        for identity in peer
            .into_iter()
            .chain(delegate.map(|a| a.identity_id.as_str()))
        {
            if !listeners.iter().any(|m| m.identity_id == identity) {
                listeners.push(audience::member(c, identity, cid, true)?);
            }
        }
        if private.is_some() && audience.is_none_or(|pair| pair.len() != 2) {
            return Err(Error::forbidden());
        }
        let personal = own && listeners.is_empty() && is_person(&current);
        Ok(Self {
            actor,
            delegate,
            current,
            listeners,
            private: private.is_some(),
            personal,
        })
    }
    fn private_source(&self) -> PrivateSource {
        if self.personal {
            PrivateSource::Own
        } else if self.private {
            PrivateSource::Consultation
        } else {
            PrivateSource::Excluded
        }
    }
    fn visible(&self, c: &Connection, kind: ContentKind, id: &str) -> Result<bool> {
        let cid = &self.current.conversation_id;
        if !audience::visible(c, self.actor, cid, kind, id)? {
            return Ok(false);
        }
        if let Some(delegate) = self.delegate {
            if !audience::visible(c, delegate, cid, kind, id)? {
                return Ok(false);
            }
        }
        for listener in &self.listeners {
            if !audience::visible_to_identity(c, &listener.identity_id, cid, kind, id)? {
                return Ok(false);
            }
        }
        if kind != ContentKind::Message || self.personal {
            return Ok(true);
        }
        if self.listeners.is_empty() {
            // A task or an assistant's own memory. A history share lets its
            // reader see a private line, but never exports it into either.
            return Ok(!crate::messages::journal::private_transcript(c, id)?);
        }
        let people = self.private.then_some(self.listeners.as_slice());
        crate::messages::journal::exportable(c, cid, id, people)
    }
}

enum Source {
    Message(String),
    Record(String),
    Snapshot(ContentKind, String, String),
}
impl Source {
    fn id(&self) -> (ContentKind, &str) {
        match self {
            Self::Message(id) => (ContentKind::Message, id),
            Self::Record(id) => (ContentKind::Record, id),
            Self::Snapshot(k, id, _) => (*k, id),
        }
    }
}
struct Candidate {
    rank: u64,
    kind: String,
    source: Source,
}

fn metadata(
    c: &Connection,
    scope: &Scope<'_>,
    first: i64,
    last: i64,
    limit: usize,
    exact: Option<(&str, &str)>,
) -> Result<(u64, Vec<Candidate>)> {
    let mut total = 0;
    let mut selected = Vec::new();
    let cid = &scope.current.conversation_id;
    let records =
        scope.actor.permits("record_get") && scope.delegate.is_none_or(|d| d.permits("record_get"));
    let (principal, room, tenant) =
        crate::events::delivery_address(c, &scope.actor.identity_id, cid)?;
    let mut q = c
        .prepare_cached(concat!(
            crate::events::addressed!(),
            "AND d.projection=1 AND d.seq BETWEEN ?5 AND ?6
         AND (f.subject_kind IN (23,30) OR (?7 AND f.subject_kind IN (29,33))
           OR (?8 AND f.subject_kind IN (7,8,41,42,44))) ORDER BY d.seq DESC"
        ))
        .map_err(storage)?;
    let mut rows = q
        .query(params![
            principal,
            room,
            scope.current.membership_epoch,
            tenant,
            first,
            last,
            records,
            scope.actor.permits("session_get")
        ])
        .map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let Some(event) = crate::events::context_event(c, scope.actor, &scope.current, row)? else {
            continue;
        };
        let source = match event.data {
            JournalData::Message(v) => Source::Message(v.id),
            JournalData::Artifact(v) => Source::Snapshot(
                ContentKind::Artifact,
                v.id.clone(),
                serde_json::to_string(&v).map_err(storage)?,
            ),
            JournalData::Session(v) => Source::Snapshot(
                ContentKind::Session,
                v.id.clone(),
                serde_json::to_string(&v).map_err(storage)?,
            ),
            JournalData::SessionControl(v) => Source::Snapshot(
                ContentKind::Session,
                v.id.clone(),
                serde_json::to_string(&v).map_err(storage)?,
            ),
            JournalData::SessionEnded(v) if event.kind == "session_control" => Source::Snapshot(
                ContentKind::Session,
                v.session.id.clone(),
                serde_json::to_string(&v.session).map_err(storage)?,
            ),
            JournalData::Record(RecordAvailability::Ready { uuid, .. }) if records => {
                Source::Record(uuid)
            }
            JournalData::Changed {
                resource_kind: Some(kind),
                resource_id: Some(id),
            } if records && event.kind == "record_history_shared" && kind == "record" => {
                Source::Record(id)
            }
            _ => continue,
        };
        let (kind, id) = source.id();
        if exact.is_some_and(|(evt, source)| event.event_id != evt || id != source) {
            continue;
        }
        if !scope.visible(c, kind, id)? {
            continue;
        }
        total += 1;
        if selected.len() < limit {
            selected.push(Candidate {
                rank: order::session_rank(c, row.get(0).map_err(storage)?)?
                    .try_into()
                    .map_err(storage)?,
                kind: event.kind,
                source,
            })
        }
        if exact.is_some() {
            break;
        }
    }
    Ok((total, selected))
}

/// A message grant covers its body. Resolve its parent and each file against
/// the whole captured audience before encoding a model context or replaying it.
fn project_references(
    reply: &mut Option<String>,
    attachments: &mut Vec<connect_protocol::messages::AttachmentRef>,
    mut visible: impl FnMut(ContentKind, &str) -> Result<bool>,
) -> Result<()> {
    if let Some(id) = reply.as_deref() {
        if !visible(ContentKind::Message, id)? {
            *reply = None;
        }
    }
    let mut kept = 0;
    for i in 0..attachments.len() {
        if visible(ContentKind::Artifact, &attachments[i].id)? {
            attachments.swap(i, kept);
            kept += 1;
        }
    }
    attachments.truncate(kept);
    Ok(())
}

fn project(
    store: &Store,
    c: &Connection,
    scope: &Scope<'_>,
    candidate: Candidate,
    budget: &mut usize,
) -> Result<ContextItem> {
    let cid = &scope.current.conversation_id;
    let mut record = None;
    let (source_id, actor_id, body) = match candidate.source {
        Source::Message(id) => {
            audience::require(c, scope.actor, cid, ContentKind::Message, &id)?;
            let mut message = crate::messages::get(c, cid, &id)?;
            project_references(
                &mut message.in_reply_to_msg,
                &mut message.attachments,
                |kind, source| scope.visible(c, kind, source),
            )?;
            let body = crate::messages::context_body(&message)?;
            (id, message.sender, body)
        }
        Source::Snapshot(kind, id, body) => {
            let owner = audience::source_owner(c, cid, kind, &id)?.ok_or_else(Error::forbidden)?;
            (id, owner, body)
        }
        Source::Record(id) => {
            let addresses: Vec<_> = scope
                .listeners
                .iter()
                .map(|m| {
                    (
                        m.identity_id.clone(),
                        m.participant_id.clone(),
                        m.membership_epoch,
                    )
                })
                .collect();
            let selected = crate::records::context::select(
                store,
                c,
                scope.actor,
                cid,
                &id,
                scope.delegate,
                (!addresses.is_empty()).then_some(addresses.as_slice()),
                budget,
            )?;
            record = Some(selected.reference);
            (id, selected.owner, selected.body)
        }
    };
    Ok(ContextItem {
        sequence: candidate.rank,
        kind: candidate.kind,
        source_id,
        actor_id,
        body,
        record,
    })
}

fn ordinary_through(c: &Connection, rank: u64) -> Result<u64> {
    let cut = order::cut(c, rank.try_into().map_err(storage)?)?;
    rank.checked_sub(cut.session_prefix as u64)
        .ok_or_else(Error::storage)
}

fn lifted(c: &Connection, sequence: u64) -> Result<u64> {
    order::ordinary_rank(c, sequence.try_into().map_err(storage)?)?
        .try_into()
        .map_err(storage)
}

fn lift(c: &Connection, view: &mut ContextView) -> Result<()> {
    if view.watermark != 0 {
        for item in &mut view.items {
            item.sequence = lifted(c, item.sequence)?;
        }
        view.watermark = lifted(c, view.watermark)?;
    }
    Ok(())
}

pub(super) fn view(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    cid: &str,
    limit: u32,
    peer: Option<&str>,
    delegate: Option<&Actor>,
    through: Option<u64>,
    private: Option<&str>,
    listeners: Option<&[(String, String, u64)]>,
    own: bool,
) -> Result<ContextView> {
    let ordinary = through.map(|n| ordinary_through(c, n)).transpose()?;
    let mut view = ordinary_view(
        store, c, actor, cid, limit, peer, delegate, ordinary, private, listeners, own,
    )?;
    if delegate.is_some_and(|d| !d.permits("context_view")) || through == Some(0) {
        return Ok(view);
    }
    let scope = Scope::capture(c, actor, cid, peer, delegate, private, listeners, own)?;
    lift(c, &mut view)?;
    let last = match (through, ordinary) {
        (Some(rank), Some(old)) => i64::try_from(rank - old).map_err(storage)?,
        _ => i64::MAX,
    };
    if last == 0 {
        return Ok(view);
    }
    let take = (limit as usize).max(1);
    let (messages, ids) = context_messages(
        c,
        actor,
        delegate,
        &scope.current,
        &scope.listeners,
        scope.private_source(),
        1,
        last,
        take,
    )?;
    let (other, mut candidates) = metadata(c, &scope, 1, last, take, None)?;
    let total = view.items.len() as u64 + view.omitted + messages + other;
    candidates.extend(ids.into_iter().map(|(rank, id)| Candidate {
        rank,
        kind: "message".into(),
        source: Source::Message(id),
    }));
    candidates.sort_unstable_by_key(|v| std::cmp::Reverse(v.rank));
    let mut budget = 32 * 1024 * 1024;
    if let Some(first) = candidates.first() {
        view.watermark = view.watermark.max(first.rank)
    }
    let mut bytes = 0;
    for item in candidates.into_iter().take(limit as usize) {
        let rank = item.rank;
        let selected = match project(store, c, &scope, item, &mut budget) {
            Ok(projected) => projected,
            Err(e) if e.code == "forbidden" => continue,
            Err(e) if e.code == "capacity-exceeded" => {
                view.items.retain(|v| v.sequence > rank);
                break;
            }
            Err(e) => return Err(e),
        };
        bytes += selected.body.len();
        if bytes > MAX_CONTEXT_BYTES {
            view.items.retain(|v| v.sequence > rank);
            break;
        }
        view.items.push(selected);
    }
    finish(&mut view, total, limit)?;
    Ok(view)
}
fn finish(view: &mut ContextView, total: u64, limit: u32) -> Result<()> {
    view.items
        .sort_unstable_by_key(|i| std::cmp::Reverse(i.sequence));
    let mut bytes = 0;
    let mut count = 0;
    for item in view.items.iter().take(limit as usize) {
        bytes += item.kind.len()
            + item.source_id.len()
            + item.actor_id.len()
            + item.body.len()
            + 8
            + item
                .record
                .as_ref()
                .map(serde_json::to_vec)
                .transpose()
                .map_err(storage)?
                .map_or(0, |v| v.len());
        if bytes > MAX_CONTEXT_BYTES {
            break;
        }
        count += 1;
    }
    view.items.truncate(count);
    view.items.reverse();
    view.omitted = total.saturating_sub(view.items.len() as u64);
    Ok(())
}

/// Return only ordinary sequence numbers for the legacy source check. A
/// durable rank is never offered to the ordinary journal, even on denial.
pub(super) fn authorize(
    c: &Connection,
    actor: &Actor,
    peer: &str,
    delegate: Option<&Actor>,
    cid: &str,
    sequences: &[u64],
    private: Option<&str>,
    audience: Option<&[Listener]>,
) -> Result<Vec<u64>> {
    if let Some(d) = delegate {
        d.require("context_view")?
    }
    let scope = Scope::capture(
        c,
        actor,
        cid,
        Some(peer),
        delegate,
        private,
        audience,
        false,
    )?;
    let mut ordinary = Vec::new();
    for &position in sequences {
        let rank = i64::try_from(position).map_err(|_| Error::forbidden())?;
        if rank < 1 {
            return Err(Error::forbidden());
        }
        let cut = order::cut(c, rank)?;
        let seq = cut.session_prefix;
        if !cut.session_hit {
            ordinary.push((rank - seq) as u64);
            continue;
        }
        // A rank conveys no authority. The typed message directory and
        // the disjoint metadata renderer each require this exact delivery.
        let ok = !context_messages(
            c,
            actor,
            delegate,
            &scope.current,
            &scope.listeners,
            scope.private_source(),
            seq,
            seq,
            1,
        )?
        .1
        .is_empty()
            || !metadata(c, &scope, seq, seq, 1, None)?.1.is_empty();
        if !ok {
            return Err(Error::forbidden());
        }
    }
    Ok(ordinary)
}

/// Resolve the exact task proof. A bare resource ID can name several
/// revisions or a grant and cannot identify the recalled event alone.
pub(crate) fn task_rank(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    event: &str,
    id: &str,
) -> Result<u64> {
    use rusqlite::OptionalExtension;
    let current = crate::messages::journal::index(c).is_some();
    if current {
        let member = audience::member(c, &actor.identity_id, cid, true)?;
        if let Some(rank) =
            crate::messages::journal::providers::task_message_rank(c, &member, event, id)?
        {
            return Ok(rank);
        }
    }
    let old:Option<u64>=c.query_row("SELECT sequence FROM visible_journal WHERE id=?1 AND recipient=?2 AND conversation_id=?3 AND source_id=?4",
        params![event,actor.identity_id,cid,id],|r|r.get(0)).optional().map_err(storage)?;
    if let Some(sequence) = old {
        if !current {
            return Ok(sequence);
        }
        return lifted(c, sequence);
    }
    if !current {
        return Err(Error::forbidden());
    }
    let scope = Scope::capture(c, actor, cid, None, None, None, None, false)?;
    metadata(c, &scope, 1, i64::MAX, 1, Some((event, id)))?
        .1
        .first()
        .map(|v| v.rank)
        .ok_or_else(Error::forbidden)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_a_person_recalls_private_transcripts_outside_the_consultation() {
        use connect_protocol::provisioning::IdentityKind::*;
        let member = |kind| MemberView {
            identity_id: "consultant".into(),
            participant_id: "p".into(),
            conversation_id: "room".into(),
            membership_epoch: 1,
            role: "participant".into(),
            active: true,
            kind,
            removal_reason: None,
        };
        assert!([Human, External].into_iter().all(|k| is_person(&member(k))));
        assert!(![Ai, System].into_iter().any(|k| is_person(&member(k))));
    }
    #[test]
    fn a_message_only_grant_does_not_export_reply_or_attachment_references() {
        let file = |id: &str| connect_protocol::messages::AttachmentRef {
            id: id.into(),
            content_type: "text/plain".into(),
            size_bytes: 1,
        };
        let mut parent = Some("parent".to_string());
        let mut files = vec![file("private"), file("first"), file("hidden"), file("last")];
        let listeners = [
            vec!["parent", "private", "first", "hidden", "last"],
            vec!["first", "last"],
        ];
        project_references(&mut parent, &mut files, |kind, id| {
            assert_eq!(kind == ContentKind::Message, id == "parent");
            Ok(listeners.iter().all(|a| a.contains(&id)))
        })
        .unwrap();
        assert!(parent.is_none());
        assert_eq!(
            files.iter().map(|v| v.id.as_str()).collect::<Vec<_>>(),
            ["first", "last"]
        );
        assert!(project_references(&mut parent, &mut files, |_, _| Err(Error::storage())).is_err());
        project_references(&mut parent, &mut files, |_, _| Ok(false)).unwrap();
        assert!(files.is_empty());
    }
    fn sample(n: u64) -> ContextItem {
        ContextItem {
            sequence: n,
            kind: "message".into(),
            source_id: n.to_string(),
            actor_id: "actor".into(),
            body: "x".into(),
            record: None,
        }
    }
    #[test]
    fn apply_one_newest_first_budget_across_ordinary_and_durable_sources() {
        let mut v = ContextView {
            conversation_id: "c".into(),
            watermark: 7,
            items: vec![sample(2), sample(7), sample(5)],
            omitted: 0,
            deliveries: vec![],
            deliveries_omitted: 0,
        };
        finish(&mut v, 5, 2).unwrap();
        assert_eq!(
            v.items.iter().map(|i| i.sequence).collect::<Vec<_>>(),
            [5, 7]
        );
        assert_eq!(v.omitted, 3);
        v.items[1].body = "x".repeat(MAX_CONTEXT_BYTES);
        finish(&mut v, 5, 2).unwrap();
        assert!(v.items.is_empty());
        assert_eq!(v.omitted, 5);
    }
}
