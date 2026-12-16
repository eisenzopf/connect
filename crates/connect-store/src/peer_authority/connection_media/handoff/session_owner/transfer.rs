use super::*;
use connect_protocol::provisioning::IdentityKind;
use std::sync::atomic::{AtomicBool, Ordering};

impl Store {
    pub(crate) fn consultation_predecessor(
        &self,
        db: &Connection,
        session: &str,
        primary: Option<&str>,
        retained: &str,
    ) -> Result<Option<ConsultationPredecessor>> {
        let Some(primary) = primary else {
            return Ok(None);
        };
        let Some(owner) = self.media_authorization.session_owners.get(session)? else {
            return Ok(None);
        };
        if !owner.published()
            || owner.incoming.source.connection_id() != primary
            || owner.retained.source.connection_id() != retained
        {
            return Ok(None);
        }
        let record = {
            let decision = owner.decisions.lock().map_err(|_| Error::storage())?;
            decision
                .original
                .as_ref()
                .ok_or_else(Error::forbidden)?
                .record
                .clone()
        };
        ConsultationPredecessor::settled(self, db, &record, session, primary, retained).map(Some)
    }

    /// Transfer the three admitted endpoints at the first confirmed private consultation.
    /// Registration and capture share the primary writer so concurrent authorization changes
    /// either precede the initial snapshot or notify its new owner before committing.
    #[cfg(any(test, feature = "test-support"))]
    pub fn install_native_session_owner(
        &self,
        session_id: &str,
        consultation_record_id: &str,
        outgoing_conn: &str,
        incoming_conn: &str,
        retained_conn: &str,
        sources: &[Arc<NativeMediaOrigin>],
    ) -> Result<()> {
        self.capture_native_session_owner(
            session_id,
            consultation_record_id,
            outgoing_conn,
            incoming_conn,
            retained_conn,
            sources,
            None,
            || {},
        )
    }

    /// Enroll a supported private native topology. An unsupported consultation
    /// keeps its existing planner. Storage or concurrent ownership errors propagate.
    pub fn try_install_native_session_owner(
        &self,
        session_id: &str,
        consultation_record_id: &str,
        outgoing_conn: &str,
        incoming_conn: &str,
        retained_conn: &str,
        sources: &[Arc<NativeMediaOrigin>],
        negotiated_revisions: &BTreeMap<String, u64>,
    ) -> Result<bool> {
        if negotiated_revisions.len() != 3
            || ![outgoing_conn, incoming_conn, retained_conn]
                .iter()
                .all(|id| negotiated_revisions.contains_key(*id))
        {
            return Err(Error::forbidden());
        }
        match self.capture_native_session_owner(
            session_id,
            consultation_record_id,
            outgoing_conn,
            incoming_conn,
            retained_conn,
            sources,
            Some(negotiated_revisions),
            || {},
        ) {
            Ok(()) => Ok(true),
            Err(error) if error.code == "unsupported-owner-profile" => Ok(false),
            Err(error) => Err(error),
        }
    }

    #[cfg(test)]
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
        self.capture_native_session_owner(
            session_id,
            consultation_record_id,
            outgoing_conn,
            incoming_conn,
            retained_conn,
            sources,
            None,
            after_writer_release,
        )
    }

    fn capture_native_session_owner(
        &self,
        session_id: &str,
        consultation_record_id: &str,
        outgoing_conn: &str,
        incoming_conn: &str,
        retained_conn: &str,
        sources: &[Arc<NativeMediaOrigin>],
        negotiated_revisions: Option<&BTreeMap<String, u64>>,
        after_writer_release: impl FnOnce(),
    ) -> Result<()> {
        if sources.len() != 3 {
            return Err(Error::new(
                "unsupported-owner-profile",
                "Three native audio endpoints are required",
            ));
        }
        if BTreeSet::from([outgoing_conn, incoming_conn, retained_conn]).len() != 3 {
            return Err(Error::forbidden());
        }
        let mut c = self.connection()?;
        // Reserve SQLite's writer before observing the complete committed state.
        // No second primary may commit between hydration and owner registration.
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let index = &self.media_authorization.session_owners;
        let previous = index.get(session_id)?;
        if let Some(previous) = &previous {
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
            // Replacing an unfinished authority would permit two physical publishers.
            // Only a fresh consultation may take over after its predecessor is fenced.
            let state = previous.decisions.lock().map_err(|_| Error::storage())?;
            if previous.consultation == consultation_record_id
                || (!state.revoked && !state.published && crate::now() < previous.expires_at)
            {
                return Err(Error::new(
                    "conflict",
                    "Session ownership has already been transferred",
                ));
            }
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
        let prior = private.selection["predecessor_handoff_record"]
            .as_str()
            .map(|record| {
                ConsultationPredecessor::settled(
                    self,
                    &tx,
                    record,
                    session_id,
                    outgoing_conn,
                    retained_conn,
                )
            })
            .transpose()?;
        let expected = BTreeSet::from([outgoing_conn, incoming_conn, retained_conn]);
        let mut st = tx
            .prepare_cached(crate::runtime_sql_indexes::INSTALLED_CONNECTIONS)
            .map_err(|_| Error::storage())?;
        let actual = st
            .query_map(params![session_id, self.runtime_epoch()], |r| r.get(0))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<BTreeSet<String>>>()
            .map_err(|_| Error::storage())?;
        drop(st);
        if actual.len() != 3 {
            return Err(Error::new(
                "unsupported-owner-profile",
                "Private Session has additional or missing live attachments",
            ));
        }
        if !expected.iter().all(|id| actual.contains(*id)) {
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
            let (view, required, until) = if prior
                .as_ref()
                .is_some_and(|p| p.outgoing(id) || p.retained(id))
            {
                super::super::super::returns::handoff_facts(self, &tx, source)?
            } else {
                facts(self, &tx, source)?
            };
            let actor = subscription_actor(&tx, source)?;
            let has_subscribe = actor.permits("stream.subscribe");
            if !has_subscribe
                || source.participant_id() != view.session.actor.participant_id
                || !view.session.actor.active
                || !view.session.present
            {
                return Err(Error::forbidden());
            }
            let released = prior
                .as_ref()
                .filter(|p| p.retained(id))
                .map(|p| p.released_holds.as_str());
            let prior_floor = prior
                .as_ref()
                .filter(|p| p.outgoing(id))
                .map(|p| p.parent.as_str());
            let foreign_floor: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM native_private_content_floors WHERE connection_id=?1
                 AND operation_record_id!=?2 AND operation_record_id IS NOT ?3)",
                params![id, consultation_record_id, prior_floor], |r| r.get(0),
            ).map_err(|_| Error::storage())?;
            if foreign_floor {
                return Err(Error::forbidden());
            }
            let held_elsewhere:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_consultations n JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.state IN ('prepared','submitting','confirmed','unknown') LEFT JOIN confirmed_private_lifetimes l ON l.operation_record_id=n.operation_record_id WHERE json_extract(n.selection_json,'$.remote.connection_id')=?1 AND n.operation_record_id!=?2 AND n.operation_record_id NOT IN (SELECT value FROM json_each(?3)) AND l.restored_at IS NULL AND NOT EXISTS(SELECT 1 FROM issued_native_returns r JOIN issued_consultation_effects re ON re.id=r.effect_id AND re.state='confirmed' WHERE r.consultation_record_id=n.operation_record_id AND r.applied_json IS NOT NULL))",params![id,consultation_record_id,released],|r|r.get(0)).map_err(|_|Error::storage())?;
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
            super::super::super::established::attach_session_owner_format_keys(
                source,
                &view,
                negotiated_revisions.is_some(),
                &mut keys,
            )?;
            keys.insert(Key::new("owner-connection", id, None));
            keys.insert(Key::new("owner-endpoint", &source.endpoint_id, None));
            scopes.extend(required);
            let revision:u64=crate::authority_facts::one(&tx, "SELECT connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision')) FROM current_native_connections WHERE id=?1 AND generation=?2", params![id,source.generation()], |r|r.get(0))?;
            if negotiated_revisions.is_some_and(|revisions| revisions.get(id) != Some(&revision)) {
                return Err(Error::new(
                    "authority-busy",
                    "The negotiated native audio revision changed during ownership transfer",
                ));
            }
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
        // The enrolled profile binds the original caller issuing a signed handoff from
        // its private consultation. Bind its specific current credential at command ingress.
        scopes.push(AuthorityScope::identity(
            &outgoing.actor.identity_id,
            crate::AuthorityMode::Write,
        )?);
        let seal_facts = OwnerSealFacts::capture(self, &tx, sources)?;
        let admission = super::admission::AdmissionFacts::capture(self, &tx, sources, session_id)?;
        admission.watch_initiator(&mut keys);
        let owner = NativeSessionOwner {
            session: session_id.into(),
            tenant: crate::transitions::authority::tenant(&tx, &outgoing.actor)?,
            incarnation: uuid::Uuid::new_v4().to_string(),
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
            pending_writers: Default::default(),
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
        if let Some(prior) = previous {
            index.remove(&prior)?;
        }
        index.insert(&owner, &owner.keys)?;
        if tx.commit().is_err() {
            // The unpublished owner never authorized a command. Its absence
            // permits an explicit later transfer from a fresh database snapshot.
            index.remove(&owner)?;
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
            .session_owners
            .get(session_id)?
            .ok_or_else(Error::forbidden)
    }
}

impl NativeSessionReservation {
    pub fn was_published(&self) -> bool {
        self.owner.published.load(Ordering::Acquire)
    }
}
