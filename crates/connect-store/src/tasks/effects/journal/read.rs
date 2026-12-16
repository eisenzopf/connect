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
    /// The nth new event anchored at ordinary position k has rank k+n.
    /// An ordinary event precedes all effect events anchored at its position.
    pub(crate) fn page(
        &self,
        task: &str,
        after: i64,
        limit: u32,
        ordinary: i64,
    ) -> Result<(i64, i64, Vec<TaskEvent>)> {
        let s = self.0.read().map_err(err)?;
        let (mut lo, mut hi) = (0, s.anchors.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if s.anchors[mid] + (mid as i64) < after {
                lo = mid + 1
            } else {
                hi = mid
            }
        }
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
            after - lo as i64,
            events,
        ))
    }
    pub(crate) fn rank(&self, ordinary: i64) -> Result<i64> {
        let n = self
            .0
            .read()
            .map_err(err)?
            .anchors
            .partition_point(|a| *a < ordinary);
        ordinary.checked_add(n as i64).ok_or_else(Error::storage)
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
