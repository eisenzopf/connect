//! Frozen work labels and anti-downgrade contracts outlive buffer pruning.
use super::*;
use crate::TaskObservationBinding;
use std::sync::atomic::{AtomicBool, Ordering};

/// One restriction per captured delivery for the lifetime of its owner.
/// Keep the binding only. No observation payload, credential or activity
/// handle is retained after the ephemeral route has gone away.
#[derive(Default)]
pub(crate) struct Contracts(Mutex<BTreeMap<String, Restriction>>);

struct Restriction {
    private: bool,
    work: Option<(ObservationWork, String)>,
    requires_activity: Arc<AtomicBool>,
}

pub(super) fn current(store: &Store, c: &Connection, route: &Route) -> Result<bool> {
    // A different Store handle can strengthen an existing delivery.
    // A weaker live route must immediately stop exposing its buffer.
    if route.activity.is_none()
        && route
            .requires_activity
            .as_ref()
            .is_some_and(|v| v.load(Ordering::Acquire))
    {
        return Ok(false);
    }
    let Some(work) = &route.work else {
        return Ok(true);
    };
    let checked = (|| {
        work.check(store, c, &route.credential, &route.cid)?;
        let memory = route.memory.as_ref().ok_or_else(Error::forbidden)?;
        if !memory.contains_question(c, &work.descriptor().question_id)? {
            return Err(Error::forbidden());
        }
        Ok(())
    })();
    match checked {
        Ok(()) => Ok(true),
        Err(e) if matches!(e.code.as_str(), "forbidden" | "unauthorized" | "not-found") => {
            Ok(false)
        }
        Err(e) => Err(e),
    }
}
/// A generic provider cannot reclaim an issued delivery after pruning.
pub(super) fn check_correlation(c: &Connection, route: &Route) -> Result<()> {
    if route.memory.is_some() {
        return Ok(());
    }
    if route.work.is_some()
        || crate::assistant_lifecycle::get(c, &route.correlation)?.is_some()
        || c.query_row(
            "SELECT EXISTS(SELECT 1 FROM native_assistant_providers WHERE delivery_id=?1
             UNION ALL SELECT 1 FROM issued_private_provider_contexts WHERE delivery_id=?1)",
            [&route.correlation],
            |r| r.get::<_, bool>(0),
        )
        .map_err(|_| Error::storage())?
    {
        return Err(Error::new(
            "conflict",
            "Captured provider correlation requires its original custody",
        ));
    }
    Ok(())
}

pub(super) fn contract(store: &Store, route: &Route) -> Result<Option<Arc<AtomicBool>>> {
    let Some(memory) = &route.memory else {
        return Ok(None);
    };
    let (kind, delivery, _) = memory.identity();
    let work = route.work.as_ref().map(TaskObservationBinding::contract);
    let owner = store.require_runtime_owner()?;
    owner
        .observation_contracts
        .bind(delivery, kind == "private", work, route.activity.is_some())
        .map(Some)
}

impl Contracts {
    fn bind(
        &self,
        delivery: &str,
        private: bool,
        work: Option<(ObservationWork, String)>,
        activity: bool,
    ) -> Result<Arc<AtomicBool>> {
        let mut restrictions = self.0.lock().map_err(|_| Error::storage())?;
        if let Some(saved) = restrictions.get(delivery) {
            if private != saved.private
                || work != saved.work
                || (!activity && saved.requires_activity.load(Ordering::Acquire))
            {
                return Err(Error::new(
                    "conflict",
                    "Captured observation restrictions changed under the original context",
                ));
            }
            if activity {
                saved.requires_activity.store(true, Ordering::Release);
            }
            return Ok(saved.requires_activity.clone());
        }
        let requires_activity = Arc::new(AtomicBool::new(activity));
        restrictions.insert(
            delivery.to_owned(),
            Restriction {
                private,
                work,
                requires_activity: requires_activity.clone(),
            },
        );
        Ok(requires_activity)
    }
}
