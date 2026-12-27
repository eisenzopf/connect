//! Point lookups by original ID, task step, job, session or wire generation.
//! Provider selection uses the same map without enumerating all task links.
use super::*;
use connect_protocol::tasks::TaskEvent;
use std::{
    ops::Bound::{Excluded, Unbounded},
    sync::Weak,
};

impl EffectIndex {
    #[cfg(test)]
    pub(crate) fn forget_call_for_test(&self, id: &str) {
        self.0
            .write()
            .unwrap()
            .by_resource
            .remove(&("call".into(), id.into()));
    }
    pub(in crate::tasks::effects) fn load(
        &self,
        id: &str,
        task: Option<&str>,
    ) -> Result<StoredEffect> {
        let state = self.0.read().map_err(err)?;
        let saved = &state.by_id.get(id).ok_or_else(Error::forbidden)?.saved;
        if task.is_some_and(|name| name != saved.effect.task_id) {
            return Err(Error::forbidden());
        }
        Ok(saved.clone())
    }
    pub(in crate::tasks::effects) fn matching(
        &self,
        task: &str,
        step: &str,
        id: &str,
    ) -> Result<Option<StoredEffect>> {
        let state = self.0.read().map_err(err)?;
        let Some(id) = state.requests.get(&(task.into(), step.into(), id.into())) else {
            return Ok(None);
        };
        Ok(Some(
            state
                .by_id
                .get(id)
                .ok_or_else(Error::storage)?
                .saved
                .clone(),
        ))
    }
    pub(crate) fn count(&self) -> Result<u64> {
        Ok(self.0.read().map_err(err)?.by_id.len() as u64)
    }
    pub(super) fn next(&self, id: &str) -> Result<i64> {
        self.0
            .read()
            .map_err(err)?
            .by_id
            .get(id)
            .ok_or_else(Error::storage)?
            .revision
            .checked_add(1)
            .ok_or_else(Error::storage)
    }
    pub(crate) fn dispatched(&self, task: &str, step: &str) -> Result<bool> {
        Ok(self
            .0
            .read()
            .map_err(err)?
            .dispatched
            .contains(&(task.into(), step.into())))
    }
    pub(in crate::tasks::effects) fn jobs(&self, id: &str) -> Result<Option<Vec<String>>> {
        Ok(self
            .0
            .read()
            .map_err(err)?
            .by_id
            .get(id)
            .map(|v| v.jobs.clone()))
    }
    pub(crate) fn unique(&self, kind: &str, id: &str) -> Result<Option<String>> {
        let state = self.0.read().map_err(err)?;
        let Some(ids) = state.by_resource.get(&(kind.into(), id.into())) else {
            return Ok(None);
        };
        let [id] = ids.as_slice() else {
            return Err(Error::forbidden());
        };
        Ok(Some(id.clone()))
    }
    pub(crate) fn task(&self, id: &str) -> Result<String> {
        let state = self.0.read().map_err(err)?;
        Ok(state
            .by_id
            .get(id)
            .ok_or_else(Error::forbidden)?
            .saved
            .effect
            .task_id
            .clone())
    }
    pub(crate) fn end(&self, kind: &str, resource: &str, wire: &str) -> Result<Option<String>> {
        let s = self.0.read().map_err(err)?;
        let Some(id) = s.by_wire.get(wire) else {
            if wire
                .strip_prefix("task-")
                .is_some_and(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))
            {
                return Err(Error::forbidden());
            }
            return Ok(None);
        };
        let saved = &s.by_id.get(id).ok_or_else(Error::storage)?.saved;
        if index::resource(saved) != Some((kind, resource)) {
            return Err(Error::forbidden());
        }
        Ok(Some(id.clone()))
    }
    /// Run once under exclusive startup custody, after journal replay. An
    /// ordinary event precedes all journal events anchored at its position.
    /// Preserve holes in the old sequence, including those in other inboxes.
    pub(crate) fn bootstrap_events(&self, c: &Connection) -> Result<()> {
        let mut state = self.0.write().map_err(err)?;
        if state.ordinary_high.is_some() {
            return Err(Error::storage());
        }
        let mut q = c.prepare(
            "SELECT sequence,id,task_id,actor_id,created_at,data_json FROM main.task_events ORDER BY sequence",
        ).map_err(err)?;
        let mut rows = q.query([]).map_err(err)?;
        let mut high = 0;
        while let Some(row) = rows.next().map_err(err)? {
            let mut event = crate::tasks::inbox::historical(row)?;
            let sequence = i64::try_from(event.sequence).map_err(err)?;
            if sequence <= high {
                return Err(Error::storage());
            }
            high = sequence;
            let earlier = state.anchors.partition_point(|a| *a < sequence);
            let rank = sequence
                .checked_add(earlier as i64)
                .ok_or_else(Error::storage)?;
            event.sequence = rank as u64;
            if state
                .inbox
                .entry(event.task_id.clone())
                .or_default()
                .insert(rank, event)
                .is_some()
            {
                return Err(Error::storage());
            }
        }
        if state.anchors.last().is_some_and(|a| *a > high)
            || high.checked_add(state.anchors.len() as i64).is_none()
        {
            return Err(Error::storage());
        }
        state.ordinary_high = Some(high);
        Ok(())
    }
    pub(crate) fn anchor(&self) -> Result<i64> {
        self.0
            .read()
            .map_err(err)?
            .ordinary_high
            .ok_or_else(Error::storage)
    }
    pub(crate) fn page(&self, task: &str, after: i64, limit: u32) -> Result<(i64, Vec<TaskEvent>)> {
        let s = self.0.read().map_err(err)?;
        let ordinary = s.ordinary_high.ok_or_else(Error::storage)?;
        let events = s
            .inbox
            .get(task)
            .map(|map| {
                map.range((Excluded(after), Unbounded))
                    .take(limit as usize)
                    .map(|(_, v)| v.clone())
                    .collect()
            })
            .unwrap_or_default();
        Ok((
            ordinary
                .checked_add(s.anchors.len() as i64)
                .ok_or_else(Error::storage)?,
            events,
        ))
    }
}
pub(crate) fn operation(c: &Connection, effect: &str, task: &str) -> Result<Operation> {
    Ok(rows::load(c, effect, task)?.operation)
}
pub(crate) fn owned(index: &EffectIndex, session: &str, task: &str) -> Result<bool> {
    let s = index.0.read().map_err(err)?;
    Ok(s.by_resource
        .get(&("session".into(), session.into()))
        .is_some_and(|ids| {
            ids.iter().any(|id| {
                s.by_id
                    .get(id)
                    .is_some_and(|v| v.saved.effect.task_id == task)
            })
        }))
}

pub(crate) fn register(c: &Connection, owner: &Weak<crate::InstallationOwnership>) -> Result<()> {
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_is_task_job",
        1,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            if owner.ptr_eq(&Weak::new()) {
                return Ok(None);
            }
            let id = ctx.get::<String>(0)?;
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or(rusqlite::Error::InvalidQuery)?;
            let Some(binding) = owner.session_writer.get() else {
                return Ok(None);
            };
            crate::authority_facts::used_process_state();
            let state = binding
                .effects
                .0
                .read()
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            Ok(Some(
                state.by_resource.contains_key(&("provider_job".into(), id)),
            ))
        },
    )
    .map_err(err)
}
