//! A routed incoming SMS is one signed Send and a sealed private decision.
//! The public projection contains the authorized text and frozen recipients.
//! The provider payload, route candidates and account decision stay private.
use super::*;
use crate::incoming_contacts::voice::Hold;
use connect_protocol::incoming_contacts::IncomingContactKind;
use serde_json::Value;

pub(crate) struct Prepared {
    change: Change,
    pub(crate) until: i64,
}

fn draft(hold: &Hold, members: &[MemberView]) -> Result<MessageDraft> {
    let (_, message) = hold.delivered.as_ref().ok_or_else(Error::storage)?;
    let payload: Value = serde_json::from_str(&hold.payload).map_err(storage)?;
    let mut text = MessageDraft::text(
        MessageAudience::Participants(members.iter().map(|m| m.participant_id.clone()).collect()),
        payload["body"].as_str().ok_or_else(Error::storage)?,
    );
    text.msg_id = Some(message.clone());
    text.normalize()?;
    Ok(text)
}

fn identifiers(hold: &Hold) -> Result<(String, providers::Incoming)> {
    let (candidate, message) = hold.delivered.as_ref().ok_or_else(Error::storage)?;
    let decision = hold.view()?.decision.ok_or_else(Error::storage)?;
    if hold.channel != IncomingContactKind::Sms
        || decision.candidate_id.as_deref() != Some(candidate.view.id.as_str())
        || decision.message_id.as_deref() != Some(message.as_str())
    {
        return Err(Error::storage());
    }
    // Only opaque digests cross from account custody into a message.
    let key = hex::encode(Sha256::digest(hold.id.as_bytes()));
    let digest = hex::encode(Sha256::digest(
        serde_json::to_vec(&("incoming-sms/v1", &hold.id, &decision)).map_err(storage)?,
    ));
    Ok((
        format!("sms_delivery_{key}"),
        providers::Incoming {
            sms_contact: true,
            route: candidate.view.route_id.clone(),
            mutation: key,
            external: message.clone(),
            digest,
        },
    ))
}

/// The exact same check runs before appending and when joining the two
/// independent recovery streams, including groups split across page edges.
pub(super) fn validate(change: &Change, hold: &Hold) -> Result<()> {
    let (candidate, message) = hold.delivered.as_ref().ok_or_else(Error::storage)?;
    let mut members: Vec<MemberView> =
        serde_json::from_value(candidate.source["audience"].clone()).map_err(storage)?;
    members.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
    let (id, expected) = identifiers(hold)?;
    let incoming = change.incoming.as_ref().ok_or_else(Error::storage)?;
    let Operation::Send { message: text, .. } = &change.operation else {
        return Err(Error::storage());
    };
    if change.id()? != id
        || change.tenant_name != hold.tenant
        || change.actor.identity != candidate.identity_id
        || change.cid()? != candidate.view.conversation_id
        || change.message.as_ref() != Some(message)
        || !incoming.sms_contact
        || incoming.mutation != expected.mutation
        || incoming.external != expected.external
        || incoming.digest != expected.digest
        || incoming.route != expected.route
        || change.recipients.len() != members.len()
        || !change
            .recipients
            .iter()
            .zip(&members)
            .all(|(r, m)| r.matches(m))
        || text != &draft(hold, &members)?
    {
        return Err(Error::storage());
    }
    Ok(())
}

impl Store {
    pub(crate) fn sms_message(
        &self,
        c: &Connection,
        actor: &Actor,
        hold: &Hold,
        members: &[MemberView],
    ) -> Result<(Fact, Prepared)> {
        actor.require("send")?;
        let (candidate, _) = hold.delivered.as_ref().ok_or_else(Error::storage)?;
        let cid = &candidate.view.conversation_id;
        let current = audience::member(c, &actor.identity_id, cid, true)?;
        let (request_id, incoming) = identifiers(hold)?;
        let op = Operation::Send {
            request_id,
            conversation_id: cid.clone(),
            message: draft(hold, members)?,
        };
        let index = index(c).ok_or_else(Error::storage)?;
        let (change, _) = self.prepare_message(
            c,
            actor,
            op,
            current,
            &index,
            None,
            None,
            None,
            Some(incoming),
        )?;
        validate(&change, hold)?;
        let writer = crate::transitions::native_streams::witness::writer(self)?;
        let env = Envelope {
            seal: change.seal(&writer)?,
            change,
        };
        let fact = env
            .change
            .fact(serde_json::to_vec(&env).map_err(storage)?)?;
        Ok((
            fact,
            Prepared {
                change: env.change,
                until: actor.expires_at,
            },
        ))
    }
}

impl Prepared {
    pub(crate) fn body_bytes(&self) -> u64 {
        self.change.body_bytes()
    }

    pub(crate) fn admit<'a>(
        &self,
        group: &'a [Fact],
        current: bool,
        reserved: bool,
    ) -> Result<rule::Pending<'a>> {
        rule::submit(
            group.first().ok_or_else(Error::storage)?,
            &self.change,
            current && crate::now() < self.until,
            reserved,
        )
    }

    /// SQLite still owns the write fence on entry. Pin the message index
    /// before commit, then install the message before releasing either index.
    pub(crate) fn commit(
        self,
        tx: MovementTransaction<'_>,
        writer: &crate::ephemeral_journal::SessionWriter,
        current: impl FnOnce() -> bool,
        group: &[Fact],
        send: rule::Pending<'_>,
    ) -> Result<i64> {
        let mut state = writer.messages.0.write().map_err(storage)?;
        if !current() || crate::now() >= self.until {
            return Err(Error::forbidden());
        }
        let seq = tx.commit().map_err(storage)?;
        send.commit(group, seq)?;
        state.apply(seq, self.change, &writer.originals)?;
        Ok(seq)
    }
}
