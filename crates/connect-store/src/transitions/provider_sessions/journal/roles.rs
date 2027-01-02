//! A telephone provider mixes its own call and has no control for a role. So
//! the role of its two people in that Session stays while the call is open.
//! Calls are published by one owner and roles by another, so each says first
//! what it is about to save. Never both are accepted.
use super::*;
use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard},
    time::{Duration, Instant},
};

/// Session and participant.
pub(super) type Person = (String, String);

#[derive(Clone, Copy, Default)]
struct Pending {
    calls: usize,
    roles: usize,
}

type People = HashMap<Person, Pending>;

#[derive(Default)]
pub(super) struct Gate {
    people: Mutex<People>,
    settled: Arc<crate::wake::Signal>,
}

fn lock(people: &Mutex<People>) -> MutexGuard<'_, People> {
    people
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct Claim {
    index: Arc<Index>,
    people: Vec<Person>,
    role: bool,
}

/// This call may be saved: nobody in it is being given another role.
pub(in crate::transitions::provider_sessions) struct Call(#[allow(dead_code)] Claim);

/// This role may be saved. Keep it until the Session shows the new role.
pub struct ProviderRoleChange(#[allow(dead_code)] Claim);

impl Claim {
    fn take(index: &Arc<Index>, open: &mut People, people: Vec<Person>, role: bool) -> Self {
        for person in &people {
            let pending = open.entry(person.clone()).or_default();
            *(if role {
                &mut pending.roles
            } else {
                &mut pending.calls
            }) += 1;
        }
        Self {
            index: index.clone(),
            people,
            role,
        }
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut open = lock(&self.index.1.people);
        for person in &self.people {
            let Some(pending) = open.get_mut(person) else {
                continue;
            };
            *(if self.role {
                &mut pending.roles
            } else {
                &mut pending.calls
            }) -= 1;
            if pending.calls == 0 && pending.roles == 0 {
                open.remove(person);
            }
        }
        drop(open);
        self.index.1.settled.notify();
    }
}

impl Index {
    /// Wait for a role that is being saved, then read the roles for the call.
    /// Hold no transaction here: that role may be next in the same writer.
    /// Refused, the caller's recording attempt is told when that role is saved.
    pub(in crate::transitions::provider_sessions) fn call(
        self: &Arc<Self>,
        mut people: Vec<Person>,
        wait: Duration,
    ) -> Result<Call> {
        people.sort_unstable();
        people.dedup();
        let until = Instant::now() + wait;
        loop {
            let seen = self.1.settled.seen();
            let mut open = lock(&self.1.people);
            if !people
                .iter()
                .any(|person| open.get(person).is_some_and(|p| p.roles > 0))
            {
                return Ok(Call(Claim::take(self, &mut open, people, false)));
            }
            drop(open);
            if Instant::now() >= until {
                crate::installation_ownership::native_work_expired(&self.1.settled, seen);
                return Err(Error::new(
                    "authority-busy",
                    "A role in this Session is being changed",
                ));
            }
            self.1.settled.wait_past(seen, until, || false);
        }
    }

    fn role(self: &Arc<Self>, cid: &str, person: Person) -> Result<ProviderRoleChange> {
        let mut open = lock(&self.1.people);
        // A call leaves this list only once it is among the saved ones.
        if open.get(&person).is_some_and(|p| p.calls > 0) || self.open_call(cid, &person)? {
            return Err(Error::new(
                "unsupported-feature",
                "Provider telephone control has no live media role projection; end the external call first",
            ));
        }
        Ok(ProviderRoleChange(Claim::take(
            self,
            &mut open,
            vec![person],
            true,
        )))
    }

    /// Any call that is not known to be over, so also one whose state a lost
    /// answer or a restart left unknown.
    fn open_call(&self, cid: &str, (sid, pid): &Person) -> Result<bool> {
        let rows = self.0.read().map_err(err)?;
        Ok(rows.rooms.get(cid).is_some_and(|ids| {
            ids.iter()
                .filter(|id| rows.pending.contains(*id))
                .filter_map(|id| rows.by_id.get(id))
                .any(|call| {
                    let source = &call.admission.source;
                    source.request.session_id == *sid
                        && [&source.caller, &source.target]
                            .iter()
                            .any(|member| member.participant_id == *pid)
                })
        }))
    }
}

impl Store {
    /// Ask before the role of somebody in a Session is saved. Nothing is
    /// saved here. `None` while this installation holds no provider calls.
    pub fn change_provider_role(
        &self,
        cid: &str,
        sid: &str,
        participant: &str,
    ) -> Result<Option<ProviderRoleChange>> {
        let owner = self.require_runtime_owner()?;
        let Some(writer) = owner.session_writer.get() else {
            return Ok(None);
        };
        writer
            .voice
            .role(cid, (sid.into(), participant.into()))
            .map(Some)
    }

    /// The two people of each call that is about to be saved.
    pub(in crate::transitions::provider_sessions) fn provider_calls(
        &self,
        people: Vec<Person>,
    ) -> Result<Option<Call>> {
        let owner = self.require_runtime_owner()?;
        let Some(writer) = owner.session_writer.get() else {
            return Ok(None);
        };
        writer
            .voice
            .call(people, crate::authority_fences::DEFAULT_WAIT)
            .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn person(sid: &str, pid: &str) -> Person {
        (sid.into(), pid.into())
    }

    #[test]
    fn a_call_that_is_being_saved_refuses_a_role_of_its_people_only() {
        let index = Arc::new(Index::default());
        let people = vec![person("s1", "assistant"), person("s1", "phone")];
        let call = index.call(people, Duration::ZERO).unwrap();
        for who in ["assistant", "phone"] {
            let error = index.role("c1", person("s1", who)).err().unwrap();
            assert_eq!(error.code, "unsupported-feature");
        }
        index.role("c1", person("s1", "third")).unwrap();
        index.role("c1", person("s2", "assistant")).unwrap();
        drop(call);
        index.role("c1", person("s1", "assistant")).unwrap();
        assert!(lock(&index.1.people).is_empty());
    }

    #[test]
    fn a_call_waits_for_a_role_that_is_being_saved() {
        let index = Arc::new(Index::default());
        let people = || vec![person("s1", "assistant"), person("s1", "phone")];
        let first = index.role("c1", person("s1", "phone")).unwrap();
        let second = index.role("c1", person("s1", "phone")).unwrap();
        let late = index
            .call(people(), Duration::from_millis(1))
            .err()
            .unwrap();
        assert_eq!(late.code, "authority-busy");
        // Another Session of the same people does not wait.
        let other = vec![person("s2", "assistant"), person("s2", "phone")];
        index.call(other, Duration::ZERO).unwrap();
        std::thread::scope(|scope| {
            let call = scope.spawn(|| index.call(people(), Duration::from_secs(10)).map(drop));
            drop(first);
            drop(second);
            call.join().unwrap().unwrap();
        });
        assert!(lock(&index.1.people).is_empty());
    }
}
