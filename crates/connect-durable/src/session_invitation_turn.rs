//! Admission, mutation and replay all see the same ordered directory.
use crate::{
    check::now_ms,
    originals::Owner,
    session_invitations::{Original, Record, Request},
    session_invitees::{name, Turn},
    worker::Undo,
    Error, OpKey, Reads, Result, Tx,
};
impl Tx<'_> {
    /// The host checks permissions. This owner checks scope, epochs and the exact original.
    pub fn session_invitation(&mut self, request: Request) -> Result<Record> {
        match self.invitation_turn(request) {
            Ok(record) => Ok(record),
            Err(error) => self.poison(error),
        }
    }
    fn invitation_turn(&mut self, request: Request) -> Result<Record> {
        let mut turn = Turn {
            request,
            owner_epoch: self.epoch as u64,
            cursor: self.keys.seq.checked_add(1).ok_or(Error::Storage)?,
        };
        turn.normalize()?;
        let request = &turn.request;
        let o = &request.original;
        let name = name(o);
        self.live
            .originals
            .check_operation(name, request.action.command(), &o.digest)?;
        if let Some(old) = self
            .live
            .moves
            .invitations
            .original(o, &self.live.moves.directory)?
        {
            if old.conversation_revision != request.conversation_revision
                || old.revision != turn.revision()?
                || old.action != request.action
                || old.audience != request.audience
            {
                return Err(Error::Conflict("different invitation original"));
            }
            return Ok(old.clone());
        }
        let op = OpKey(self.keys.op.checked_add(1).ok_or(Error::Storage)?);
        let seq = self.next_directory_seq()?;
        let at = now_ms();
        self.claim_original(name, Owner::Operation)?;
        let fact = turn.fact(
            self.live.moves.ids.as_ref().ok_or(Error::Storage)?,
            self.installation,
            seq,
            op,
            at,
        )?;
        // The worker applies only its own signed, staged fact. Neither the
        // decision nor its receipt escapes if this batch rolls back.
        self.stage_directory_fact(fact)?;
        let staged = self.movement.facts.last().ok_or(Error::Storage)?;
        let ledger = &mut self.live.moves;
        let prior = ledger.invitations.apply(&turn, &ledger.directory, staged)?;
        self.undo.push(Undo::Invitation(Box::new(prior)));
        let answer = ledger
            .invitations
            .records
            .get(&op)
            .ok_or(Error::Storage)?
            .clone();
        self.keys.seq = ledger.invitations.last_cursor;
        self.appended
            .extend(staged.deliveries.iter().map(|d| d.recipient_k));
        self.keys.op = op.get();
        self.keys.operation_tail_removed = true;
        self.tenant_add(staged.tenant_k, 1, 0);
        Ok(answer)
    }
}

impl Reads<'_> {
    /// A historical answer never supplies a current delivery grant.
    pub fn session_invitation(&self, original: &Original) -> Result<Option<Record>> {
        let ledger = self.moves.ok_or(Error::Storage)?;
        ledger
            .invitations
            .original(original, &ledger.directory)
            .map(|o| o.cloned())
    }
}
