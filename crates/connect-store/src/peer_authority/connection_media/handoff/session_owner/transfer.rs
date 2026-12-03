use super::*;
use connect_protocol::provisioning::IdentityKind;
use std::sync::atomic::{AtomicBool, Ordering};

impl Store {
    /// Transfer the three admitted endpoints at the first confirmed private consultation.
    /// Registration and capture share the primary writer so concurrent authorization changes
    /// either precede the initial snapshot or notify its new owner before committing.
    pub fn install_native_session_owner(
        &self,
        session_id: &str,
        consultation_record_id: &str,
        outgoing_conn: &str,
        incoming_conn: &str,
        retained_conn: &str,
        sources: &[Arc<NativeMediaOrigin>],
    ) -> Result<()> {
        self.install_native_session_owner_in(
            session_id,
            consultation_record_id,
            outgoing_conn,
            incoming_conn,
            retained_conn,
            sources,
            || {},
        )
    }

    pub(crate) fn install_native_session_owner_in(
        &self,
        session_id: &str,
        consultation_record_id: &str,
        outgoing_conn: &str,
        incoming_conn: &str,
        retained_conn: &str,
        sources: &[Arc<NativeMediaOrigin>],
        after_writer_release: impl FnOnce(),
    ) -> Result<()> {
        if sources.len() != 3
            || BTreeSet::from([outgoing_conn, incoming_conn, retained_conn]).len() != 3
        {
            return Err(Error::forbidden());
        }
        let mut c = self.connection()?;
        self.owner_primary.register(&c, true)?;
        // Reserve SQLite's writer before observing the complete committed state.
        // No second primary may commit between hydration and owner registration.
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        if let Some(previous) = self.media_authorization.session_owner.load_full() {
            if previous.live()
                && previous.session == session_id
                && previous.consultation == consultation_record_id
                && previous.outgoing.source.connection_id() == outgoing_conn
                && previous.incoming.source.connection_id() == incoming_conn
                && previous.retained.source.connection_id() == retained_conn
                && previous
                    .endpoints()
                    .iter()
                    .all(|e| sources.iter().any(|s| Arc::ptr_eq(s, &e.source)))
            {
                return Ok(());
            }
            return Err(Error::new(
                "conflict",
                "Session ownership has already been transferred",
            ));
        }
        let private =
            crate::transitions::owner_consultation_target(&tx, self, consultation_record_id)?;
        if private.session != session_id
            || private.primary != outgoing_conn
            || private.candidate != incoming_conn
            || private.remote != retained_conn
        {
            return Err(Error::forbidden());
        }
        let expected = BTreeSet::from([outgoing_conn, incoming_conn, retained_conn]);
        let mut st=tx.prepare("SELECT c.id FROM connections c JOIN native_connection_lifetimes l ON l.connection_id=c.id AND l.generation=c.generation AND l.runtime_epoch=c.observed_runtime_id AND l.retired=0 WHERE c.session_id=?1 AND c.observed_runtime_id=?2 AND c.state IN ('ready','active')").map_err(|_|Error::storage())?;
        let actual = st
            .query_map(params![session_id, self.runtime_epoch()], |r| r.get(0))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<BTreeSet<String>>>()
            .map_err(|_| Error::storage())?;
        drop(st);
        if actual.len() != 3 || !expected.iter().all(|id| actual.contains(*id)) {
            return Err(Error::forbidden());
        }
        let mut keys = BTreeSet::from([
            Key::new("owner-session", session_id, None),
            Key::new("session", session_id, None),
            Key::new("session-audience", session_id, None),
            Key::new("owner-operation", consultation_record_id, None),
        ]);
        let mut expiry = i64::MAX;
        let mut scopes = crate::authority_admission::conversation_scopes(
            &tx,
            &private.conversation,
            crate::AuthorityMode::Write,
        )?;
        let mut load = |id: &str| -> Result<Endpoint> {
            let source = sources
                .iter()
                .find(|s| s.connection_id() == id)
                .ok_or_else(Error::forbidden)?;
            if source.session_id() != session_id || source.conversation_id() != private.conversation
            {
                return Err(Error::forbidden());
            }
            let pinned = if id == retained_conn {
                &private.selection["remote"]
            } else {
                private.selection["private"]
                    .as_array()
                    .and_then(|a| a.iter().find(|v| v["connection_id"] == id))
                    .ok_or_else(Error::forbidden)?
            };
            if pinned["connection_id"] != source.connection_id()
                || pinned["generation"].as_u64() != Some(source.generation())
                || pinned["runtime_connection_id"] != source.runtime_connection_id()
                || pinned["membership_epoch"].as_u64() != Some(source.membership_epoch())
                || pinned["participant_id"] != source.participant_id()
            {
                return Err(Error::forbidden());
            }
            let (view, required, until) = facts(self, &tx, source)?;
            let actor = subscription_actor(&tx, source)?;
            let has_subscribe = actor.permits("stream.subscribe");
            if !has_subscribe
                || source.participant_id() != view.session.actor.participant_id
                || !view.session.actor.active
                || !view.session.present
            {
                return Err(Error::forbidden());
            }
            let private_floor:Option<String>=tx.query_row("SELECT operation_record_id FROM native_private_content_floors WHERE connection_id=?1",[id],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
            if private_floor
                .as_deref()
                .is_some_and(|s| s != consultation_record_id)
            {
                return Err(Error::forbidden());
            }
            let held_elsewhere:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM native_consultation_attempts n JOIN operation_effects e ON e.id=n.effect_id AND e.state IN ('prepared','submitting','confirmed','unknown') LEFT JOIN native_private_lifetimes l ON l.operation_record_id=n.operation_record_id WHERE json_extract(n.selection_json,'$.remote.connection_id')=?1 AND n.operation_record_id!=?2 AND l.restored_at IS NULL AND NOT EXISTS(SELECT 1 FROM native_consultation_returns r JOIN operation_effects re ON re.id=r.effect_id AND re.state='confirmed' WHERE r.consultation_record_id=n.operation_record_id AND r.applied_json IS NOT NULL))",params![id,consultation_record_id],|r|r.get(0)).map_err(|_|Error::storage())?;
            if held_elsewhere {
                return Err(Error::forbidden());
            }
            if id == outgoing_conn {
                actor.require("session.observation")?;
            }
            if id == incoming_conn {
                actor.require("session.handoff")?;
                if view.session.actor.kind == IdentityKind::Ai
                    && crate::connection_control::private_consultation::private_partner(&tx, id)?
                        .is_some()
                {
                    return Err(Error::new(
                        "private-context-required",
                        "Handoff requires a fresh public AI instance",
                    ));
                }
            }
            super::super::super::established::attach_origin_keys(&tx, source, &view, &mut keys)?;
            keys.insert(Key::new("owner-connection", id, None));
            keys.insert(Key::new("owner-endpoint", &source.endpoint_id, None));
            scopes.extend(required);
            let revision:u64=tx.query_row("SELECT json_extract(readiness_json,'$.stream_revision') FROM connections WHERE id=?1 AND generation=?2",params![id,source.generation()],|r|r.get(0)).map_err(|_|Error::storage())?;
            expiry = expiry.min(until).min(actor.expires_at);
            Ok(Endpoint {
                source: source.clone(),
                view,
                actor,
                subscribes: has_subscribe,
                stream_revision: revision,
            })
        };
        let outgoing = load(outgoing_conn)?;
        let incoming = load(incoming_conn)?;
        let retained = load(retained_conn)?;
        if outgoing.view.presence_role == "observer"
            || BTreeSet::from([
                outgoing.source.participant_id(),
                incoming.source.participant_id(),
                retained.source.participant_id(),
            ])
            .len()
                != 3
            || crate::now() >= expiry
        {
            return Err(Error::forbidden());
        }
        // This pilot is scoped to the original caller issuing a signed handoff from
        // its private consultation. Bind its specific current credential at command ingress.
        scopes.push(AuthorityScope::identity(
            &outgoing.actor.identity_id,
            crate::AuthorityMode::Write,
        )?);
        let seal_facts = OwnerSealFacts::capture(self, &tx, sources)?;
        let admission = super::admission::AdmissionFacts::capture(self, &tx, sources, session_id)?;
        let owner = NativeSessionOwner {
            session: session_id.into(),
            conversation: private.conversation,
            consultation: consultation_record_id.into(),
            outgoing,
            incoming,
            retained,
            scopes: AuthorityScope::merged(&scopes)?,
            installation: Arc::downgrade(&self.require_runtime_owner()?),
            registry: Arc::downgrade(&self.media_authorization),
            expires_at: expiry,
            seal_facts,
            admission,
            open: AtomicBool::new(false),
            published: AtomicBool::new(false),
            keys,
            command_keys: Default::default(),
            decisions: Default::default(),
        };
        // Check every required public direction before sealing the transferred scene.
        if ![
            (&owner.retained, &owner.incoming),
            (&owner.incoming, &owner.retained),
            (&owner.outgoing, &owner.incoming),
            (&owner.outgoing, &owner.retained),
        ]
        .into_iter()
        .all(|(r, s)| owner.permits(r, s))
        {
            return Err(Error::forbidden());
        }
        let owner = Arc::new(owner);
        self.media_authorization
            .session_owner
            .store(Some(owner.clone()));
        if tx.commit().is_err() {
            // The unpublished owner never authorized a command. Its absence
            // permits an explicit later transfer from a fresh database snapshot.
            self.media_authorization.session_owner.store(None);
            return Err(Error::storage());
        }
        after_writer_release();
        // A second owner may commit a revocation immediately after SQLite
        // releases the writer. Activate under exactly its commit-hook mutex so
        // an already-recorded change can never be overwritten by activation.
        let state = owner.decisions.lock().map_err(|_| Error::storage())?;
        if state.revoked {
            return Err(Error::forbidden());
        }
        owner.open.store(true, Ordering::Release);
        Ok(())
    }
    pub fn native_session_owner(&self, session_id: &str) -> Result<Arc<NativeSessionOwner>> {
        self.media_authorization
            .session_owner
            .load_full()
            .filter(|s| s.session == session_id)
            .ok_or_else(Error::forbidden)
    }
}

impl NativeSessionReservation {
    pub fn was_published(&self) -> bool {
        self.owner.published.load(Ordering::Acquire)
    }
}
