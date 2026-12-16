//! Shared live and cold reduction. A durable IO fence is monotonic even when
//! its result is unknown. A definite late observation can settle its receipt.
use super::*;
impl Row {
    fn recoverable(&self) -> bool {
        if self.seed.parent.is_some() {
            return self.state() == "pending";
        }
        !self.closed && !self.end_unknown && (!self.rejected || self.reference.is_some())
    }
    fn deadline(&self) -> Option<i64> {
        if !self.recoverable() {
            return None;
        }
        let pending = if self.state() != "pending" {
            None
        } else if let Some(exp) = self.exporting {
            Some(exp)
        } else if let Some(created) = self.created {
            Some(created.saturating_add(5))
        } else {
            Some(self.creating.unwrap_or(self.seed.expires))
        };
        pending.into_iter().chain(self.ending).min()
    }
}
impl Rows {
    fn prepare(&self, d: &Decision, a: &Admission) -> Result<Row> {
        let s = &a.seed;
        let t = &s.target;
        if self.by_id.contains_key(&d.id)
            || self
                .operations
                .contains_key(&(t.owner.clone(), s.operation.clone()))
        {
            return Err(conflict());
        }
        if d.runtime != t.runtime
            || s.operation.is_empty()
            || s.attempt.is_empty()
            || t.ready_sequence <= 0
            || t.conversation.is_empty()
            || t.session.is_empty()
            || t.connection.is_empty()
            || t.credential.is_empty()
            || d.at >= s.expires
            || d.version != 1
            || d.previous.is_some()
            || t.owner.is_empty()
            || s.selection.len() > 65536
            || t.generation == 0
            || t.generation > 9_007_199_254_740_991
            || t.audience
                .iter()
                .any(|(id, pid, epoch)| id.is_empty() || pid.is_empty() || *epoch == 0)
            || a.anchor
                .checked_add(self.anchors.len() as i64 + 1)
                .is_none()
            || a.anchor < self.anchors.last().copied().unwrap_or_default()
            || !t
                .audience
                .iter()
                .any(|(i, p, e)| i == &t.delegate && p == &t.participant && e == &t.epoch)
        {
            return Err(Error::forbidden());
        }
        let view: connect_protocol::ContextView =
            serde_json::from_str(&s.selection).map_err(err)?;
        if view.conversation_id != t.conversation || view.watermark != s.watermark {
            return Err(Error::storage());
        }
        let reference = if let Some(parent) = &s.parent {
            let p = self.by_id.get(parent).ok_or_else(Error::forbidden)?;
            if p.seed.parent.is_some()
                || !p.delivered
                || !p.live()
                || &p.seed.target != t
                || (p.tenant, p.actor, p.room) != (d.tenant, d.actor, d.room)
                || *p.principals != a.principals
            {
                return Err(Error::forbidden());
            }
            if let Some(ids) = self.children.get(parent) {
                if ids.len() >= 16 {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "This provider memory has reached its update budget",
                    ));
                }
                for id in ids {
                    let r = self.by_id.get(id).ok_or_else(Error::storage)?;
                    if r.state() == "pending" {
                        return Err(conflict());
                    }
                    if r.exporting.is_some() && (!r.delivered || r.uncertain || r.rejected) {
                        return Err(repeated());
                    }
                }
            }
            Some(p.reference.clone().ok_or_else(Error::storage)?)
        } else {
            None
        };
        Ok(Row {
            id: d.id.clone(),
            seed: Arc::new(s.clone()),
            principals: Arc::new(a.principals.clone()),
            tenant: d.tenant,
            actor: d.actor,
            room: d.room,
            version: 1,
            digest: [0; 32],
            anchor: a.anchor,
            at: d.at,
            updated: d.at,
            creating: None,
            created: None,
            reference,
            exporting: None,
            delivered: false,
            rejected: false,
            uncertain: false,
            problem: None,
            ending: None,
            end_unknown: false,
            closed: false,
        })
    }
    pub(super) fn apply(&self, d: &Decision) -> Result<Option<(Row, bool)>> {
        use Change::*;
        if d.tenant <= 0
            || d.actor <= 0
            || d.room <= 0
            || d.id.is_empty()
            || d.runtime.is_empty()
            || d.at <= 0
        {
            return Err(Error::storage());
        }
        if let Prepare { admission } = &d.change {
            return self.prepare(d, admission).map(|r| Some((r, true)));
        }
        let mut r = self
            .by_id
            .get(&d.id)
            .ok_or_else(Error::forbidden)?
            .as_ref()
            .clone();
        let target = &r.seed.target;
        let child = r.seed.parent.is_some();
        let original = target.runtime == d.runtime;
        if d.version != r.version.checked_add(1).ok_or_else(Error::storage)?
            || d.previous != Some(r.digest)
            || (r.tenant, r.actor, r.room) != (d.tenant, d.actor, d.room)
            || !original && !matches!(d.change, Interrupt)
        {
            return Err(Error::forbidden());
        }
        let exact = |v: &str| r.reference.as_deref() == Some(v);
        let mut event = true;
        match &d.change {
            Create { until } if !child => {
                if r.creating.is_some() || !r.live() {
                    return Err(repeated());
                }
                if *until <= d.at {
                    return Err(Error::forbidden());
                }
                r.creating = Some(*until);
                event = false;
            }
            Created { reference }
                if !child
                    && r.creating.is_some()
                    && !r.rejected
                    && !reference.is_empty()
                    && reference.len() <= 512
                    && reference
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')) =>
            {
                if exact(reference) {
                    return Ok(None);
                }
                if r.reference.is_some() || self.references.contains_key(reference) {
                    return Err(conflict());
                }
                r.reference = Some(reference.clone());
                r.created = Some(d.at);
                if r.seed.target.initialization {
                    r.exporting = r.creating;
                }
            }
            Export { reference, until }
                if exact(reference) && (child || !target.initialization) =>
            {
                if r.exporting.is_some() || !r.live() || r.delivered {
                    return Err(repeated());
                }
                if d.at >= *until {
                    return Err(Error::forbidden());
                }
                if let Some(parent) = &r.seed.parent {
                    let p = self.by_id.get(parent).ok_or_else(Error::storage)?;
                    if !p.live() || !p.delivered || p.reference != r.reference {
                        return Err(Error::forbidden());
                    }
                }
                r.exporting = Some(*until);
                event = false;
            }
            Delivered { reference } if exact(reference) && r.exporting.is_some() && !r.rejected => {
                if r.delivered {
                    return Ok(None);
                }
                r.delivered = true;
            }
            Reject {
                reference,
                export,
                problem,
            } if (child || r.creating.is_some())
                && !r.delivered
                && &r.reference == reference
                && *export == r.exporting.is_some()
                && matches!(problem.as_str(), "rejected" | "truncated" | "incomplete") =>
            {
                if r.rejected {
                    return if r.problem.as_ref() == Some(problem) {
                        Ok(None)
                    } else {
                        Err(conflict())
                    };
                }
                r.rejected = true;
                r.problem = Some(problem.clone());
            }
            Unknown { problem }
                if (if child {
                    r.exporting.is_some()
                } else {
                    r.creating.is_some()
                }) && !r.delivered
                    && !r.rejected
                    && matches!(problem.as_str(), "unknown" | "incomplete") =>
            {
                if r.uncertain {
                    return Ok(None);
                }
                r.uncertain = true;
                r.problem = Some(problem.clone());
            }
            End { reference, until } if !child && exact(reference) => {
                if r.ending.is_some() || r.closed || r.end_unknown {
                    return Err(repeated());
                }
                if *until <= d.at {
                    return Err(Error::forbidden());
                }
                r.ending = Some(*until);
                event = false;
            }
            EndUnknown { reference }
                if !child && exact(reference) && r.ending.is_some() && !r.closed =>
            {
                if r.end_unknown {
                    return Ok(None);
                }
                r.end_unknown = true;
            }
            Closed { reference }
                if !child && exact(reference) && r.ending.is_some() && !r.end_unknown =>
            {
                if r.closed {
                    return Ok(None);
                }
                r.closed = true;
            }
            Interrupt => {
                if !r.recoverable() || (original && r.deadline().is_none_or(|until| d.at < until)) {
                    return Ok(None);
                }
                let started = if child {
                    r.exporting.is_some()
                } else {
                    r.creating.is_some()
                };
                r.end_unknown = !child;
                r.uncertain = started;
                if !started {
                    r.rejected = true;
                }
                r.problem = Some(if started { "unknown" } else { "incomplete" }.into());
            }
            _ => return Err(Error::forbidden()),
        }
        r.version = d.version;
        if event {
            r.updated = d.at;
        }
        Ok(Some((r, event)))
    }
    pub(super) fn publish(&mut self, r: Row, seq: i64, at: i64, event: bool) {
        let id = &r.id;
        if let Some(old) = self.by_id.get(id) {
            if let Some(until) = old.deadline() {
                self.deadlines.remove(&(until, id.clone()));
            }
        } else {
            let t = &r.seed.target;
            self.operations
                .insert((t.owner.clone(), r.seed.operation.clone()), id.clone());
            if let Some(parent) = &r.seed.parent {
                self.children
                    .entry(parent.clone())
                    .or_default()
                    .push(id.clone());
            }
            self.anchors.push(r.anchor);
            let rank = r.anchor + self.anchors.len() as i64;
            for (_, pid, epoch) in &t.audience {
                self.contexts
                    .entry((t.conversation.clone(), pid.clone(), *epoch))
                    .or_default()
                    .entry(t.owner.clone())
                    .or_default()
                    .insert(rank, id.clone());
            }
        }
        if r.seed.parent.is_none() {
            if let Some(reference) = &r.reference {
                self.references.insert(reference.clone(), id.clone());
            }
        }
        if r.recoverable() {
            self.pending.insert(id.clone());
        } else {
            self.pending.remove(id);
        }
        if let Some(until) = r.deadline() {
            self.deadlines.insert((until, id.clone()));
        }
        if event {
            self.notices.insert(seq, (id.clone(), r.version as u64, at));
        }
        self.by_id.insert(id.clone(), Arc::new(r));
    }
}
