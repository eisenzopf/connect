//! A queued command holds a request permit before it acquires its witness.
//! Only an outstanding offer owns its generation, never the Session or peer.
use super::*;
use std::sync::Weak;

#[derive(Default)]
pub(super) struct Offers(parking_lot::Mutex<Vec<Weak<Generation>>>);

pub(super) struct Offer {
    pub(super) setup: native_negotiation::Pending,
    generation: Arc<Generation>,
}

struct Generation {
    conversation: ConversationId,
    session: SessionId,
    connection: ConnectionId,
    withdrawn: AtomicBool,
}

impl Offers {
    pub(super) fn register(
        &self,
        key: Option<&OperationKey>,
        payload: Value,
        scope: CommandScope,
    ) -> Result<Box<Offer>> {
        let bad = || Error::request(ErrorKind::Validation, key, false);
        let key = key.ok_or_else(bad)?;
        let generation = Arc::new(Generation {
            conversation: key.scope.conversation_id.clone().ok_or_else(bad)?,
            session: key.scope.session_id.clone().ok_or_else(bad)?,
            connection: key.scope.connection_id.clone().ok_or_else(bad)?,
            withdrawn: AtomicBool::new(false),
        });
        if key.command != "connection.offer"
            || scope.conversation_id.as_deref() != Some(generation.conversation.as_str())
            || scope.session_id.as_deref() != Some(generation.session.as_str())
            || scope.connection_id.as_deref() != Some(generation.connection.as_str())
            || scope.operation_id.as_deref() != Some(key.operation_id.as_str())
        {
            return Err(bad());
        }
        let mut live = self.0.lock();
        live.retain(|slot| slot.strong_count() > 0);
        debug_assert!(live.len() < REQUEST_CAPACITY);
        live.push(Arc::downgrade(&generation));
        Ok(Box::new(Offer {
            setup: native_negotiation::Pending::new(payload, scope),
            generation,
        }))
    }

    // Called with the native cache held. The same lock surrounds provisional
    // queue installation and the final publication after the signed write.
    pub(super) fn withdraw(&self, conversation: &ConversationId, session: &SessionId) {
        self.0.lock().retain(|slot| {
            let Some(generation) = slot.upgrade() else {
                return false;
            };
            if &generation.conversation == conversation && &generation.session == session {
                generation.withdrawn.store(true, Ordering::Release);
                return false;
            }
            true
        });
    }
}

impl Offer {
    pub(super) fn withdrawn(&self) -> bool {
        self.generation.withdrawn.load(Ordering::Acquire)
    }
}

impl InFlight {
    pub(super) fn withdrawn(&self) -> bool {
        self.native.as_ref().is_some_and(|offer| offer.withdrawn())
    }
}

// Two unconfirmed offers can share a public Connection name. Prefer the
// original signed request and let Pending::confirmation validate all roots.
// An altered offer_id for an outstanding Connection must still be rejected.
pub(super) fn callback_index(
    active: &[InFlight],
    original: Option<&str>,
    frame: &crate::canonical::Envelope,
) -> Option<usize> {
    active
        .iter()
        .position(|p| p.native.is_some() && original == Some(p.exchange.id.as_str()))
        .or_else(|| {
            active.iter().position(|p| {
                p.native.is_some()
                    && p.key
                        .as_ref()
                        .and_then(|k| k.scope.connection_id.as_ref())
                        .map(|v| v.as_str())
                        == frame.scope(crate::canonical::Scope::Connection)
            })
        })
}

pub(super) type Confirmation = (NativeNegotiation, native_negotiation::Context);
pub(super) async fn confirm(
    peer: &mut CanonicalClient,
    pending: &InFlight,
    frame: &crate::canonical::Envelope,
    cache: &std::sync::Mutex<NativeCache>,
    media: &media::Inbox,
) -> Result<Option<Confirmation>> {
    let fail = || Error::request(ErrorKind::Protocol, pending.key.as_ref(), true);
    let negotiation = &pending.native.as_ref().ok_or_else(fail)?.setup;
    let answer = negotiation.confirmation(frame)?;
    let selected = negotiation.selected()?.clone();
    let context = negotiation.context()?;
    let connection = pending
        .key
        .as_ref()
        .and_then(|k| k.scope.connection_id.as_ref())
        .ok_or_else(fail)?;
    {
        let cache = cache.lock().map_err(|_| fail())?;
        // A late callback must still prove its original offer. The terminal
        // receipt may have retired that exact Session while the offer waited.
        if pending.withdrawn() {
            return Ok(None);
        }
        // Validate physical handle ownership before signing anything. A logical
        // saved reference cannot overwrite a live binding on this peer.
        if cache.len() >= NATIVE_CONNECTION_CAPACITY
            || cache.contains_key(connection)
            || context.3.values().copied().any(|handle| {
                cache
                    .values()
                    .flat_map(|entry| &entry.reserved_handles)
                    .any(|old| *old == handle)
            })
        {
            return Err(fail());
        }
        let key = pending.key.as_ref().ok_or_else(fail)?;
        let cid = key.scope.conversation_id.as_ref().ok_or_else(fail)?;
        let sid = key.scope.session_id.as_ref().ok_or_else(fail)?;
        // Reserve only these exact validated initial receive queues BEFORE
        // the peer can react to our answer. Public IO still requires the absent
        // NativeCache entry, published ONLY after this original write succeeds.
        // Same queue caps/arrival age; any failure retires the whole peer and
        // clears these queues before its original media child is joined.
        media.install(cid, sid, connection, &selected)?;
    }
    peer.answer_connection_offer(frame, answer, &negotiation.scope)
        .await
        .map_err(|e| Error::transport(e, pending.key.as_ref()))?;
    Ok(Some((selected, context)))
}

/// The write is asynchronous. If a recovered End won during it, retain the
/// sealed handles for this physical peer but never publish a live route.
impl Offer {
    pub(super) fn publish(
        &self,
        cache: &std::sync::Mutex<NativeCache>,
        media: &media::Inbox,
        (selected, (participant,local_capabilities,server_capabilities,wire_handles)): Confirmation,
    ) -> Result<()> {
        let fail = || Error::local(ErrorKind::Protocol);
        let mut cache = cache.lock().map_err(|_| fail())?;
        let grant = &self.generation;
        let std::collections::btree_map::Entry::Vacant(slot) =
            cache.entry(grant.connection.clone())
        else {
            return Err(fail());
        };
        let ended = self.withdrawn();
        if ended {
            media.retire(&grant.conversation, &grant.session, &grant.connection)?;
        }
        let entry = slot.insert(NativeConnection {
            conversation: grant.conversation.clone(),
            session: grant.session.clone(),
            known_revision: selected.stream_revision,
            generations: selected.streams.iter().map(|s| (s.id.clone(), 1)).collect(),
            reserved_handles: wire_handles.values().copied().collect(),
            selected,
            ended,
            participant,
            wire_handles,
            local_capabilities,
            server_capabilities,
            prepared: None,
            gates: Default::default(),
            selectors: Default::default(),
            reconciliation: None,
            routing_waiters: Default::default(),
        });
        media.routes.publish(&grant.connection, entry);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
