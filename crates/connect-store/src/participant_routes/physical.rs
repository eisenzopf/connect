//! Immutable installation parents of adopted media slots. Never restore
//! readiness from a journal observation made by another physical generation.
use super::*;
use connect_protocol::events::ConnectionState;
use std::{
    collections::{BTreeMap, HashMap},
    sync::OnceLock,
};

type Snapshot = (u64, u64, bool, String);
type Audience = Vec<(String, String, u64)>;
type Candidate = (ConnectionState, String, String);
type Preparation = (String, String, u64, String);

#[derive(Default)]
pub(crate) struct Directory(OnceLock<Parents>);
#[derive(Default)]
struct Parents {
    sessions: HashMap<String, BTreeMap<String, Parent>>,
    streams: HashMap<String, Snapshot>,
    audiences: HashMap<String, Audience>,
    preparations: HashMap<String, Preparation>,
}
struct Parent {
    state: ConnectionState,
    identity: String,
    tenant: String,
    runtime: Option<String>,
}
fn err<T>(_: T) -> Error {
    Error::storage()
}
impl Directory {
    fn get(&self) -> Result<&Parents> {
        self.0.get().ok_or_else(Error::storage)
    }
    pub(crate) fn bootstrap(&self, c: &Connection) -> Result<()> {
        // The serialized activation tail may retry after a later component
        // failed. Its completed physical fence remains in force.
        if self.0.get().is_some() {
            return Ok(());
        }
        let mut p = Parents::default();
        let mut st=c.prepare("SELECT id,session_id,participant_id,membership_epoch,endpoint_id,generation,revision,state,replaces,readiness_json,observed_runtime_id,identity_id,tenant_id FROM main.connections").map_err(err)?;
        let parents = st
            .query_map([], |r| {
                let state: String = r.get(7)?;
                let runtime: Option<String> = r.get(10)?;
                let stream_revision =
                    crate::events::stream_revision(state.clone(), r.get(9)?, runtime.clone())?;
                Ok(Parent {
                    state: ConnectionState {
                        connection_id: r.get(0)?,
                        session_id: r.get(1)?,
                        participant_id: r.get(2)?,
                        membership_epoch: r.get(3)?,
                        endpoint_id: r.get(4)?,
                        device_id: String::new(),
                        generation: r.get(5)?,
                        revision: r.get(6)?,
                        state,
                        replaces: r.get(8)?,
                        stream_revision,
                    },
                    identity: r.get(11)?,
                    tenant: r.get(12)?,
                    runtime,
                })
            })
            .map_err(err)?;
        for row in parents {
            let parent = row.map_err(err)?;
            p.sessions
                .entry(parent.state.session_id.clone())
                .or_default()
                .insert(parent.state.connection_id.clone(), parent);
        }
        p.streams.extend(crate::authority_facts::all(c,"SELECT connection_id,generation,stream_revision,available,projection_json FROM main.native_stream_snapshots",params![],|r|Ok((r.get::<_,String>(0)?,(r.get::<_,u64>(1)?,r.get::<_,u64>(2)?,r.get::<_,bool>(3)?,r.get::<_,String>(4)?))))?);
        p.preparations.extend(crate::authority_facts::all(c,"SELECT v.id,v.session_id,v.participant_id,v.membership_epoch,m.runtime_connection_id FROM main.connections v JOIN main.connection_offers m ON m.connection_id=v.id WHERE json_extract(m.offer_json,'$.handoff_preparation.profile')='connect-handoff-preparation-v1'",params![],|r|Ok((r.get::<_,String>(0)?,(r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,u64>(3)?,r.get::<_,String>(4)?))))?);
        for (id,raw) in crate::authority_facts::all(c,"SELECT connection_id,audience_json FROM main.native_consultation_legs UNION ALL SELECT connection_id,audience_json FROM main.sip_consultation_reservations",params![],|r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))? {
            let audience:Audience=serde_json::from_str(&raw).map_err(err)?;
            if audience.len()!=2 || p.audiences.insert(id,audience).is_some(){return Err(Error::storage())}
        }
        self.0.set(p).map_err(err)
    }
    pub(crate) fn import_slots(&self, owner: &crate::InstallationOwnership) -> Result<()> {
        let slots = self
            .get()?
            .sessions
            .values()
            .flat_map(|rows| rows.values().map(|p| &p.state));
        crate::transitions::native_command::imported::restore(owner, slots)
    }

    pub(crate) fn private_session(&self, session: &str) -> Result<bool> {
        let p = self.get()?;
        Ok(p.sessions
            .get(session)
            .is_some_and(|slots| slots.keys().any(|id| p.audiences.contains_key(id))))
    }
    pub(crate) fn prior_candidate(&self, id: &str) -> Result<bool> {
        Ok(self.get()?.audiences.contains_key(id))
    }
    pub(crate) fn audience(&self, id: &str) -> Result<Option<Audience>> {
        Ok(self.get()?.audiences.get(id).cloned())
    }
    pub(crate) fn preparation(&self, id: &str) -> Result<Option<Preparation>> {
        Ok(self.get()?.preparations.get(id).cloned())
    }
    pub(crate) fn stream(&self, id: &str) -> Result<Option<Snapshot>> {
        Ok(self.get()?.streams.get(id).cloned())
    }
    pub(crate) fn connections(
        &self,
        c: &Connection,
        session: &str,
        id: Option<&str>,
    ) -> Result<Vec<Candidate>> {
        let Some(parents) = self.get()?.sessions.get(session) else {
            return Ok(Vec::new());
        };
        let current = |parent: &Parent| -> Result<Candidate> {
            let mut value = parent.state.clone();
            if let (Some(runtime), Some(base)) = (&parent.runtime, value.stream_revision) {
                value.stream_revision = Some(
                    crate::runtime_membership::topology::attempts::media::revision(
                        c,
                        &value.connection_id,
                        value.generation,
                        runtime,
                        base,
                    )?,
                );
            }
            Ok((value, parent.identity.clone(), parent.tenant.clone()))
        };
        if let Some(id) = id {
            return parents.get(id).into_iter().map(current).collect();
        }
        parents.values().map(current).collect()
    }
}
