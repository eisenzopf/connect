//! A Store fixture owns only the observed route. Publication and journal
//! rollback use the actual Writer in the service lifecycle receipt tests.
use super::*;
use connect_session_runtime::{ConnectionId, ParticipantId, Permit, Session};
use std::sync::{Arc, Mutex};

pub(super) struct Appearance {
    sid: String,
    cid: String,
    epoch: u64,
    pid: ParticipantId,
    incumbent: String,
    physical: ConnectionId,
    generation: u64,
    routes: Mutex<Session>,
}

impl Appearance {
    pub(super) fn new(store: &Store, origin: &crate::NativeMediaOrigin, flow: bool) -> Arc<Self> {
        let read = store.try_native_media_read(origin, None).unwrap();
        assert!(read.current());
        let view = read.target();
        assert_eq!(view.connection.generation, origin.generation());
        assert_eq!(view.connection.connection_id, origin.connection_id());
        assert_eq!(view.connection.membership_epoch, origin.membership_epoch());
        assert_eq!(view.connection.participant_id, origin.participant_id());
        assert_eq!(view.runtime_connection_id, origin.runtime_connection_id());
        let mut routes = Session::new(4);
        let pid = ParticipantId::new(origin.participant_id()).unwrap();
        let physical = ConnectionId::new(origin.runtime_connection_id()).unwrap();
        let epoch = origin.membership_epoch();
        let _ = routes.permit_for_test(
            &pid,
            Some(Permit {
                epoch,
                may_send: true,
                may_receive: true,
            }),
        );
        let registration = routes.attach(physical.clone(), pid.clone()).unwrap();
        assert!(!routes.has_public_appearance(&pid));
        if flow {
            assert!(routes
                .public_flow(&physical, &pid, epoch, registration)
                .unwrap());
            assert!(!routes
                .public_flow(&physical, &pid, epoch, registration)
                .unwrap());
        }
        assert_eq!(routes.public_devices(&pid), usize::from(flow));
        Arc::new(Self {
            sid: origin.session_id().into(),
            cid: origin.conversation_id().into(),
            pid,
            physical,
            epoch,
            incumbent: origin.connection_id().into(),
            generation: origin.generation(),
            routes: Mutex::new(routes),
        })
    }
    pub(super) fn active(&self) -> bool {
        self.routes.lock().unwrap().has_public_appearance(&self.pid)
    }
    pub(super) fn retire(&self, store: &Store, origin: &crate::NativeMediaOrigin) {
        assert_eq!(origin.connection_id(), self.incumbent);
        assert_eq!(origin.generation(), self.generation);
        assert_eq!(origin.membership_epoch(), self.epoch);
        assert_eq!(origin.runtime_connection_id(), self.physical.as_str());
        assert!(store.try_native_media_read(origin, None).is_err());
        let mut scene = self.routes.lock().unwrap();
        assert!(scene.has_public_appearance(&self.pid));
        let _ = scene.detach(&self.physical);
        assert!(!scene.has_public_appearance(&self.pid));
        assert_eq!(scene.public_devices(&self.pid), 0);
    }
}

impl crate::RuntimeSessionMedia for Appearance {
    fn connected(
        &self,
        sid: &str,
        flow: crate::RuntimeTelephoneFlow,
    ) -> connect_protocol::Result<()> {
        if sid != self.sid
            || flow.connection.participant_id != self.pid.as_str()
            || flow.membership_epoch != self.epoch
            || flow.replaces.as_deref() != Some(&*self.incumbent)
            || flow.runtime_connection_id == self.physical.as_str()
            || flow.connection.connid == self.incumbent
            || flow.expires <= crate::now()
            || flow.generation == 0
            || flow.observed_ms <= 0
        {
            return Err(Error::forbidden());
        }
        let mut scene = self.routes.lock().unwrap();
        let next =
            ConnectionId::new(&flow.runtime_connection_id).map_err(|_| Error::forbidden())?;
        let prior = scene.has_public_appearance(&self.pid);
        let generation = scene
            .attach(next.clone(), self.pid.clone())
            .map_err(|_| Error::forbidden())?;
        let opened = scene
            .public_flow(&next, &self.pid, self.epoch, generation)
            .map_err(|_| Error::forbidden())?;
        assert_eq!(opened, !prior);
        assert!(scene.has_public_appearance(&self.pid));
        let _ = scene.detach(&self.physical);
        assert_eq!(scene.public_devices(&self.pid), 1);
        Ok(())
    }
    fn joined(&self, sid: &str, pid: &str, epoch: u64) -> bool {
        self.sid == sid && self.pid.as_str() == pid && self.epoch == epoch && self.active()
    }
    fn status(&self, sid: &str) -> Option<crate::RuntimeSessionStatus> {
        (sid == self.sid).then(|| crate::RuntimeSessionStatus {
            conversation: self.cid.clone(),
            connected: self.active(),
            terminal: false,
            deadline: None,
        })
    }
    fn subjects(&self, after: &str, limit: usize) -> Vec<String> {
        (limit > 0 && self.sid.as_str() > after)
            .then(|| self.sid.clone())
            .into_iter()
            .collect()
    }
    fn retired(&self, _: &str, _: &str, _: u64) {}
    fn wake(&self, _: &str) {}
    fn snapshot_ready(&self, _: &str) -> bool {
        false
    }
    fn event(
        &self,
        _: &str,
        _: &str,
    ) -> Option<(
        connect_protocol::events::JournalData,
        Vec<connect_protocol::membership::MemberView>,
    )> {
        None
    }
    fn journal(
        &self,
        _: i64,
        _: i64,
        _: &[u8],
        _: &crate::Actor,
        _: &str,
        _: u64,
    ) -> connect_protocol::Result<
        Option<(
            String,
            connect_protocol::events::JournalData,
            Option<String>,
        )>,
    > {
        Err(Error::forbidden())
    }
}
