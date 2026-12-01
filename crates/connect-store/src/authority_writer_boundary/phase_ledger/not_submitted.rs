//! Exact historical original-not-submitted ledger capture, never media authority.
use super::*;
impl State {
    pub(crate) fn native_commit_not_submitted_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        captured: &crate::NativeReplacementCommitNotSubmitted,
        recorded_at: i64,
    ) -> Result<Permit<'a>> {
        self.original_row_ledger(store, c, proof, || {
            scoped::original_not_submitted_capture(store, c, proof, captured, recorded_at)
        })
    }

    pub(crate) fn telephone_route_ack_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        origin: &crate::TelephoneMediaOrigin,
        recorded_at: i64,
    ) -> Result<Permit<'a>> {
        self.original_row_ledger(store, c, proof, || {
            scoped::telephone_route_ack_capture(store, c, proof, origin, recorded_at)
        })
    }

    pub(crate) fn telephone_programme_observation_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        original: &crate::TelephoneReplacementCommitted,
        programme: &crate::TelephoneProgrammePreparation,
        recorded_at: i64,
    ) -> Result<Permit<'a>> {
        self.original_row_ledger(store, c, proof, || {
            scoped::telephone_programme_observation(
                store,
                c,
                proof,
                original,
                programme,
                recorded_at,
            )
        })
    }

    pub(crate) fn telephone_programme_publication_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        key: Key,
        snapshot: &crate::TelephoneConnectionSnapshot,
        result_json: &str,
        recorded_at: i64,
    ) -> Result<Permit<'a>> {
        require_programme_record(store, proof, &key, Stage::Confirm)?;
        self.original_row_ledger(store, c, proof, || {
            scoped::telephone_programme_publication(c, key, snapshot, result_json, recorded_at)
        })
    }

    pub(crate) fn telephone_programme_begin_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        key: Key,
        descriptor: &str,
        recorded_at: i64,
    ) -> Result<Permit<'a>> {
        require_programme_record(store, proof, &key, Stage::Begin)?;
        self.original_row_ledger(store, c, proof, || {
            scoped::telephone_programme_begin(c, key, descriptor, recorded_at)
        })
    }

    pub(crate) fn telephone_programme_private_phase_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        key: Key,
        correlation: Option<&str>,
        audience: Option<&str>,
        recorded_at: i64,
    ) -> Result<Permit<'a>> {
        require_programme_record(store, proof, &key, key.stage)?;
        self.original_row_ledger(store, c, proof, || {
            scoped::telephone_programme_private_phase(c, key, correlation, audience, recorded_at)
        })
    }

    pub(crate) fn initial_receive_projection_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        read: &crate::InitialTelephoneMediaRead,
        participant: &str,
        recorded_at: i64,
    ) -> Result<Permit<'a>> {
        self.original_row_ledger(store, c, read.interval(), || {
            scoped::initial_receive_capture(store, c, read, participant, recorded_at)
        })
    }

    pub(crate) fn native_offer_ready_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &crate::PeerAuthorityGuard,
        lease: &crate::NativeOfferLease,
        details: &str,
        now: i64,
    ) -> Result<Permit<'a>> {
        let scopes = Store::peer_scopes(proof);
        self.original_row_ledger(store, c, scopes, || {
            scoped::native_offer_ready_capture(store, c, scopes, lease, details, now)
        })
    }

    pub(crate) fn native_candidate_stopped_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        change: scoped::stopped_candidate::StoppedCandidate<'_>,
    ) -> Result<Permit<'a>> {
        self.original_row_ledger(store, c, proof, || {
            scoped::stopped_candidate::capture(store, c, proof, change)
        })
    }

    fn original_row_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        capture: impl FnOnce() -> Result<(Key, scoped::Capture)>,
    ) -> Result<Permit<'a>> {
        if !Arc::ptr_eq(self, &store.authority_writer_boundary)
            || c.transaction_state(Some(rusqlite::DatabaseName::Main))
                .map_err(|_| Error::storage())?
                != rusqlite::TransactionState::Write
        {
            return Err(Error::forbidden());
        }
        let (key, capture) = capture()?;
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if !slot.active
            || slot.failed
            || slot.connection != c as *const Connection as usize
            || slot.birth.is_some()
            || slot.phase_ledger.is_some()
            || slot.history.is_some()
        {
            return Err(Error::forbidden());
        }
        let nonce = slot
            .next_birth_nonce
            .checked_add(1)
            .ok_or_else(Error::storage)?;
        slot.next_birth_nonce = nonce;
        slot.phase_ledger = Some(Active {
            key,
            nonce,
            root_revision: 0,
            reservation_root: None,
            candidate_audience: None,
            commit_capture: None,
            scoped_capture: Some(capture),
            data_control_capture: None,
            _proof: proof.clone(),
        });
        Ok(Permit {
            state: self.clone(),
            nonce,
            _connection: std::marker::PhantomData,
        })
    }
}

fn require_programme_record(
    store: &Store,
    proof: &Arc<AuthorityGuardSet>,
    key: &Key,
    stage: Stage,
) -> Result<()> {
    let record = crate::AuthorityScope::record(&key.record, crate::AuthorityMode::Write)?;
    if key.stage != stage
        || key.runtime != store.runtime_epoch()
        || !store.authority_covers(proof, &[record])
    {
        return Err(Error::forbidden());
    }
    Ok(())
}
