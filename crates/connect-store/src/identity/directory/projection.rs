//! Read-only adapter for installation and historical SQL joins. The names
//! supplied to a scan die with its statement. Current provisioning, grant
//! admission and room creation use the keyed Rust directory directly.
use super::application::Originals;
use rusqlite::{functions::FunctionFlags, types::Value, Connection, Error, Result};
use std::sync::{Arc, Weak};

#[derive(Clone)]
struct Source {
    owner: Weak<crate::InstallationOwnership>,
    opening: Option<Weak<Originals>>,
}
impl Source {
    fn current(&self) -> Result<Option<Arc<super::Directory>>> {
        let Some(owner) = self.owner.upgrade() else {
            return Ok(None);
        };
        if !owner.current() {
            return Err(Error::InvalidQuery);
        }
        let index = owner.identities.get().cloned().or_else(|| {
            self.opening
                .as_ref()
                .and_then(Weak::upgrade)
                .map(|index| index.identities.clone())
        });
        if index.is_some() {
            crate::authority_facts::used_process_state();
        }
        Ok(index)
    }
}
pub(crate) fn register(
    c: &Connection,
    owner: &Weak<crate::InstallationOwnership>,
    opening: Option<Weak<Originals>>,
) -> connect_protocol::Result<()> {
    let source = Source {
        owner: owner.clone(),
        opening,
    };
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS;
    let names = source.clone();
    c.create_scalar_function("connect_identity_names_v1", 0, flags, move |_| {
        let Some(index) = names.current()? else {
            return Ok("[]".to_owned());
        };
        let state = index.0.read().map_err(|_| Error::InvalidQuery)?;
        serde_json::to_string(&state.people.keys().collect::<Vec<_>>())
            .map_err(|_| Error::InvalidQuery)
    })
    .map_err(super::err)?;
    let selected = source.clone();
    c.create_scalar_function("connect_identity_column_v1", 2, flags, move |ctx| {
        let Some(index) = selected.current()? else {
            return Err(Error::InvalidQuery);
        };
        let id = ctx.get::<String>(0)?;
        let state = index.0.read().map_err(|_| Error::InvalidQuery)?;
        let p = state.people.get(&id).ok_or(Error::InvalidQuery)?;
        Ok(match ctx.get::<i64>(1)? {
            1 => Value::Text(p.alias.clone()),
            2 => Value::Text(
                serde_json::to_string(&p.capabilities).map_err(|_| Error::InvalidQuery)?,
            ),
            3 => Value::Text(p.tenant_id.clone()),
            4 => Value::Text(p.kind.clone()),
            5 => p.display_name.clone().map_or(Value::Null, Value::Text),
            6 => Value::Integer(i64::from(p.revoked)),
            7 => Value::Integer(p.revision),
            8 => p.keys.map_or(Value::Null, |k| Value::Integer(k.0)),
            9 => p.keys.map_or(Value::Null, |k| Value::Integer(k.1)),
            _ => return Err(Error::InvalidQuery),
        })
    })
    .map_err(super::err)?;
    let parent = source.clone();
    c.create_scalar_function("connect_identity_parent_v161", 2, flags, move |ctx| {
        let Some(index) = parent.current()? else {
            return Ok(None::<bool>);
        };
        let id = ctx.get::<String>(0)?;
        let tenant = ctx.get::<String>(1)?;
        let state = index.0.read().map_err(|_| Error::InvalidQuery)?;
        Ok(Some(state.people.get(&id).is_some_and(|p| {
            !p.revoked && p.tenant_id == tenant && p.keys.is_some()
        })))
    })
    .map_err(super::err)?;
    c.create_scalar_function("connect_identity_ready_v1", 0, flags, move |_| {
        Ok(source.current()?.is_some())
    })
    .map_err(super::err)
}
