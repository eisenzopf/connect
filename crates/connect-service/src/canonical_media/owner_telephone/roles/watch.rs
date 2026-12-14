//! A dormant line listens once. Only a changed role needs coordinator
//! admission and a Core projection. Line::watch owns physical retirement.
use super::{project, Line, ParticipantControlError, RuntimeTelephoneRole};
use rvoip_core::staged_streams::StreamControlError;
use std::{future::Future, sync::Arc};
use tokio::{sync::Mutex, time::Duration};

pub(in crate::canonical_media::owner_telephone) async fn follow(line: &Arc<Line>) {
    line.membership.telephone_role_changed().await;
    tokio::select! {
        _ = Box::pin(track(line,true)) => {},
        _ = Box::pin(track(line,false)) => {},
    }
}

async fn serialized<T>(
    scope: Arc<Mutex<()>>,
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

async fn track(line: &Arc<Line>, target: bool) {
    let mut backoff = 0u32;
    while let Some(role) = line.membership.settled_telephone_role(target).await {
        let action = if line.membership.telephone_sender_current(target) {
            Next::WaitForRole
        } else {
            Box::pin(reissue(line, target, &role)).await
        };
        match action {
            Next::Retire => return,
            Next::Refresh => (),
            Next::WaitForRole => role.changed().await,
            Next::Contended => {
                // Only a temporary Core or capacity refusal lacks a release
                // signal. Bound its rate, never the lifetime of a promotion.
                backoff = (backoff + 1).min(8);
                tokio::select! {
                    _=role.changed()=> {},
                    _=tokio::time::sleep(Duration::from_millis(4 << backoff)) => continue,
                }
            }
        }
        backoff = 0;
    }
}

#[cfg(test)]
mod tests;
