//! A dormant line listens once. Only a changed role needs coordinator
//! admission and a Core projection. Line::watch owns physical retirement.
use super::{project, Line, ParticipantControlError, RuntimeTelephoneRole};
use crate::canonical_consultation::MovementWait;
use rvoip_core::staged_streams::StreamControlError;
use std::{future::Future, sync::Arc};
use tokio::sync::{Mutex, Notify};

pub(in crate::canonical_media::owner_telephone) async fn follow(line: &Arc<Line>) {
    line.membership.telephone_role_changed().await;
    tokio::select! {
        _ = Box::pin(track(line,true)) => {},
        _ = Box::pin(track(line,false)) => {},
    }
}

async fn serialized<T, S>(
    scope: Arc<Mutex<S>>,
    revoked: impl Future<Output = ()>,
    attempt: impl Future<Output = T>,
) -> Option<T> {
    let _held = tokio::select! {
        biased;
        _ = revoked => return None,
        guard = scope.lock_owned() => guard,
    };
    Some(attempt.await)
}

enum Next {
    Retire,
    Refresh,
    Contended,
    WaitForRole,
}

async fn reissue(line: &Arc<Line>, target: bool, role: &RuntimeTelephoneRole) -> Next {
    let Some(host) = line.host.upgrade() else {
        return Next::Retire;
    };
    let scope = host.role_scopes.session(role.session());
    drop(host);
    let scope = match scope {
        Ok(scope) => scope,
        Err(error) if error.code == "capacity-exceeded" => return Next::Contended,
        Err(_) => return Next::WaitForRole,
    };
    serialized(scope, role.changed(), async {
        let Some(host) = line.host.upgrade() else {
            return Next::Retire;
        };
        let current = || role.observed() && line.membership.telephone_role_current(target, role);
        if !current() {
            return Next::Refresh;
        }
        match project(&host, line, target, role).await {
            Ok(()) => Next::WaitForRole,
            // A compatible, unrelated edit can replace the observation
            // without revoking this role. Obtain the new snapshot now.
            Err(_) if !current() => Next::Refresh,
            Err(
                ParticipantControlError::Deadline
                | ParticipantControlError::Media(
                    StreamControlError::MetadataBusy
                    | StreamControlError::Deadline
                    | StreamControlError::Backpressure,
                ),
            ) => Next::Contended,
            // Permanent refusal or a removed selection never polls or
            // reinstates an old direction. Only a new role gets a new try.
            Err(_) => Next::WaitForRole,
        }
    })
    .await
    .unwrap_or(Next::Refresh)
}

/// Repeat a contended projection when what refused it is released: the exact
/// Core or Store lock, or a role scope when the registry was full. Both are
/// registered before the attempt. A new role ends this one.
async fn settle<F: Future<Output = Next>>(
    store: &connect_store::Store,
    vacated: &Notify,
    revoked: impl Future<Output = ()>,
    mut attempt: impl FnMut() -> F,
) -> Next {
    let mut events = MovementWait::new(store);
    tokio::pin!(revoked);
    loop {
        let vacancy = vacated.notified();
        tokio::pin!(vacancy);
        vacancy.as_mut().enable();
        if events.arm().is_err() {
            return Next::Retire;
        }
        let action = events.turn(attempt()).await;
        if !matches!(action, Next::Contended) {
            return action;
        }
        tokio::select! { biased;
            _ = &mut revoked => return Next::Refresh,
            _ = vacancy => {}
            _ = events.changed(true) => {}
        }
    }
}

async fn track(line: &Arc<Line>, target: bool) {
    while let Some(role) = line.membership.settled_telephone_role(target).await {
        let mut action = if line.membership.telephone_sender_current(target) {
            Next::WaitForRole
        } else {
            Box::pin(reissue(line, target, &role)).await
        };
        if matches!(action, Next::Contended) {
            let Some(host) = line.host.upgrade() else {
                return;
            };
            // Kept only while contended; the host itself is not retained.
            let store = host.media.store.clone();
            let vacated = host.role_scopes.vacated();
            drop(host);
            action = settle(&store, &vacated, role.changed(), || {
                Box::pin(reissue(line, target, &role))
            })
            .await;
        }
        match action {
            Next::Retire => return,
            Next::Refresh | Next::Contended => (),
            Next::WaitForRole => role.changed().await,
        }
    }
}

#[cfg(test)]
mod tests;
