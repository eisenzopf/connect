//! Who one provider call may still speak to. It keeps in mind what these people
//! said, so somebody who comes later, or comes back, must not hear it.
use super::*;
use crate::runtime_membership::Generation;
use std::sync::Mutex;

type Person = (String, String, u64);

#[derive(Clone)]
pub(super) struct Listeners(Arc<Mutex<State>>);

struct State {
    /// The group of the last check. None until then: the saved audience.
    people: Option<Vec<Person>>,
    /// Ends when somebody joins or leaves after that check.
    group: Generation,
    joined: bool,
}

impl Listeners {
    pub(super) fn new(group: &Generation) -> Self {
        Self(Arc::new(Mutex::new(State {
            people: None,
            group: group.clone(),
            joined: false,
        })))
    }

    /// Accept the current group when nobody new is in it. People who left are
    /// taken off, for good. Returns true when the group is smaller than the
    /// one the call was made for.
    pub(super) fn keep(&self, saved: &str, facts: &[Person], group: &Generation) -> Result<bool> {
        if !group.current() {
            return Err(Error::new(
                "authority-busy",
                "The group changed during this check",
            ));
        }
        let original: Vec<Person> = serde_json::from_str(saved).map_err(|_| Error::storage())?;
        let mut state = self.0.lock().map_err(|_| Error::storage())?;
        let known = state.people.as_ref().unwrap_or(&original);
        // Once somebody new was seen this call is over, also when they leave.
        if state.joined || !facts.iter().all(|person| known.contains(person)) {
            state.joined = true;
            return Err(Error::forbidden());
        }
        state.people = Some(facts.to_vec());
        state.group = group.clone();
        Ok(facts != original)
    }

    fn changed(&self) -> bool {
        self.0
            .lock()
            .is_ok_and(|state| state.joined || !state.group.current())
    }
}

impl AssistantProviderContext {
    /// Somebody joined or left since the last successful check of this call.
    /// When the call then fails, a new one for the new group may take over.
    pub fn group_changed(&self) -> bool {
        self.listeners.changed()
    }
}

/// Is everything the call was given still there, unchanged, for the people who
/// remain? With fewer people more may be visible now, which the call never got.
pub(super) fn still_visible(
    saved: &connect_protocol::ContextView,
    current: &connect_protocol::ContextView,
    smaller: bool,
) -> Result<bool> {
    let value = |view: &connect_protocol::ContextView| {
        serde_json::to_value(view).map_err(|_| Error::storage())
    };
    if value(saved)? == value(current)? {
        return Ok(true);
    }
    if !smaller
        || saved.conversation_id != current.conversation_id
        || saved.watermark != current.watermark
        || !saved.deliveries.is_empty()
    {
        return Ok(false);
    }
    let items = |view: &connect_protocol::ContextView| {
        view.items
            .iter()
            .map(serde_json::to_value)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| Error::storage())
    };
    let current = items(current)?;
    Ok(items(saved)?.iter().all(|item| current.contains(item)))
}
