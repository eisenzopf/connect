//! Durable explicit human consent with the issuer's current authority ceiling.
use crate::{
    identity::actor_from_connection_at, Actor, AuthorityMode, AuthorityScope, AuthorityWait,
    IssuedCredential, Store,
};
use connect_protocol::{user_delegation::UserDelegationRequest, Error, Result};
use hmac::{Hmac, Mac};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use sha2::Sha256;

#[derive(Clone, PartialEq, Eq)]
pub struct UserAuthorization {
    pub(crate) issuer_credential_id: String,
    pub user_id: String,
    pub scopes: Vec<String>,
}
impl std::fmt::Debug for UserAuthorization {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UserAuthorization(redacted)")
    }
}
pub struct IssuedUserDelegation {
    pub credential: IssuedCredential,
    pub identity_id: String,
    pub authorization: UserAuthorization,
    pub expires_at: i64,
}
impl std::fmt::Debug for IssuedUserDelegation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("IssuedUserDelegation(redacted)")
    }
}
fn token(c: &Connection, id: &str, issuer: &str, intent: &str) -> Result<String> {
    let key: String = c
        .query_row(
            "SELECT cursor_key FROM installation WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).map_err(|_| Error::storage())?;
    mac.update(b"connect-user-delegation/1\0");
    for field in [id, issuer, intent] {
        mac.update(field.as_bytes());
        mac.update(b"\0");
    }
    Ok(hex::encode(mac.finalize().into_bytes()))
}
#[derive(Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Consent {
    pub(crate) user: String,
    issuer: String,
    intent: String,
}
impl Consent {
    pub(crate) fn request(
        &self,
        child: &crate::identity::grants::Issued,
    ) -> Result<UserDelegationRequest> {
        let mut r: UserDelegationRequest =
            serde_json::from_str(&self.intent).map_err(|_| Error::storage())?;
        r.normalize()?;
        if r.identity_id != child.identity
            || r.operations != child.scope.operations
            || r.recipients != child.scope.recipients
            || r.expires_at != child.expires
            || self.issuer == child.id
            || self.user.is_empty()
            || self.issuer.is_empty()
        {
            return Err(Error::unauthorized());
        }
        Ok(r)
    }
    pub(crate) fn authorize(
        &self,
        c: &Connection,
        grants: &crate::identity::grants::Credentials,
        child: &crate::identity::grants::Issued,
        at: i64,
    ) -> Result<UserAuthorization> {
        let request = self.request(child)?;
        let source = if let Some(grant) = grants.get(&self.issuer)? {
            if grant.consent.is_some() || grant.enrollment.is_some() || grant.tenant != child.tenant
            {
                return Err(Error::forbidden());
            }
            grant.metadata(at)?.actor
        } else {
            crate::identity::base_actor_from_connection_at(c, &self.issuer, at)?
        };
        if source.identity_id != self.user {
            return Err(Error::unauthorized());
        }
        require_issuer(c, &source, &request, at)?;
        Ok(UserAuthorization {
            issuer_credential_id: self.issuer.clone(),
            user_id: self.user.clone(),
            scopes: request.operations,
        })
    }
}

fn require_issuer(
    c: &Connection,
    actor: &Actor,
    request: &UserDelegationRequest,
    now: i64,
) -> Result<()> {
    actor.require("credential.delegate")?;
    if crate::identity::grants::find(c, &actor.credential_id)?
        .is_some_and(|g| g.enrollment.is_some() || g.consent.is_some())
    {
        return Err(Error::forbidden());
    }
    let eligible: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM identities u JOIN identities target ON target.id=?2 WHERE u.id=?1 AND u.kind='human' AND u.revoked=0 AND target.revoked=0 AND u.tenant_id=target.tenant_id)",params![actor.identity_id,request.identity_id],|r|r.get(0)).map_err(|_|Error::storage())?;
    let delegated: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM user_delegations WHERE credential_id=?1
                UNION ALL SELECT 1 FROM client_enrollments WHERE credential_id=?1)",
            [&actor.credential_id],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    if !eligible
        || delegated
        || !actor.permits_recipient(&request.identity_id)
        || request.expires_at <= now
        || request.expires_at > actor.expires_at
        || request.operations.iter().any(|op| !actor.permits(op))
        || request
            .recipients
            .iter()
            .any(|id| !actor.permits_recipient(id))
    {
        return Err(Error::forbidden());
    }
    Ok(())
}
impl Store {
    /// Explicit consent by a currently authenticated human. Retries preserve the
    /// same credential and expiry; changed intent conflicts. No parent scopes or
    /// secret enter the successor. Enroll its signing key separately.
    pub fn issue_user_delegation(
        &self,
        issuer: &str,
        mut request: UserDelegationRequest,
    ) -> Result<IssuedUserDelegation> {
        request.normalize()?;
        let intent = crate::provisioning::canonical_json(
            &serde_json::to_value(&request).map_err(|_| Error::storage())?,
        )?;
        let guard = self.stable_authority(
            &AuthorityWait::new(std::time::Duration::from_secs(2)),
            || {
                let c = self.connection()?;
                let actor = actor_from_connection_at(&c, issuer, crate::now())?;
                require_issuer(&c, &actor, &request, crate::now())?;
                Ok(vec![
                    AuthorityScope::identity(&actor.identity_id, AuthorityMode::Write)?,
                    AuthorityScope::identity(&request.identity_id, AuthorityMode::Write)?,
                ])
            },
        )?;
        let mut c = self.connection()?;
        c.bind_available_mutation_authority(self, &guard)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let now = crate::now();
        let actor = actor_from_connection_at(&tx, issuer, now)?;
        require_issuer(&tx, &actor, &request, now)?;
        let required = [
            AuthorityScope::identity(&actor.identity_id, AuthorityMode::Write)?,
            AuthorityScope::identity(&request.identity_id, AuthorityMode::Write)?,
        ];
        if !self.authority_covers(&guard, &required) {
            return Err(Error::forbidden());
        }
        let runtime = crate::operations::application::installed(&tx);
        let original = runtime
            .as_ref()
            .map(|i| {
                i.credentials
                    .delegation(&actor.identity_id, &request.operation_id)
            })
            .transpose()?
            .flatten();
        let existing = if let Some(grant) = original {
            let proof = grant.consent.as_deref().ok_or_else(Error::storage)?;
            Some((grant.id.clone(), proof.issuer.clone(), proof.intent.clone()))
        } else {
            tx.query_row("SELECT credential_id,issuer_credential_id,intent_json FROM user_delegations WHERE user_identity_id=?1 AND operation_id=?2",params![actor.identity_id,request.operation_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(|_|Error::storage())?
        };
        let mut issue = None;
        let id = if let Some((id, original_issuer, original_intent)) = existing {
            if original_issuer != issuer || original_intent != intent {
                return Err(Error::new(
                    "request-conflict",
                    "Delegation operation has different intent",
                ));
            }
            actor_from_connection_at(&tx, &id, now)?;
            id
        } else {
            let mut subjects = delegated_subjects(&tx, &actor.identity_id)?;
            subjects.remove(&request.identity_id);
            let distinct = subjects.len();
            if distinct >= 1023 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Delegation authority subject capacity exhausted",
                ));
            }
            let count: u64 = tx
                .query_row("SELECT COUNT(*) FROM user_delegations", [], |r| r.get(0))
                .map_err(|_| Error::storage())?;
            let installed = runtime
                .as_ref()
                .map(|i| i.credentials.delegation_count())
                .transpose()?
                .unwrap_or(0);
            if count.saturating_add(installed) >= self.limits.operation_receipts {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Delegation receipt capacity exhausted",
                ));
            }
            let id = uuid::Uuid::new_v4().to_string();
            let secret = token(&tx, &id, issuer, &intent)?;
            if runtime.is_some() {
                let scope = crate::Scope {
                    operations: request.operations.clone(),
                    recipients: request.recipients.clone(),
                };
                let mut grant = crate::identity::grants::Issued::prepare(
                    &tx,
                    &id,
                    &request.identity_id,
                    scope,
                    now,
                    request.expires_at,
                    &crate::verifier(&secret),
                )?
                .ok_or_else(Error::storage)?;
                grant.consent = Some(Box::new(Consent {
                    user: actor.identity_id.clone(),
                    issuer: issuer.into(),
                    intent: intent.clone(),
                }));
                issue = Some(grant);
            } else {
                crate::authority_facts::refuse_retired_write(&tx)?;
                tx.execute("INSERT INTO main.credentials(id,identity_id,verifier,operations,recipients,expires_at,issued_at) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![id,request.identity_id,crate::verifier(&secret),serde_json::to_string(&request.operations).map_err(|_|Error::storage())?,serde_json::to_string(&request.recipients).map_err(|_|Error::storage())?,request.expires_at,now]).map_err(|_|Error::storage())?;
                tx.execute(
                    "INSERT INTO user_delegations VALUES(?1,?2,?3,?4,?5,?6)",
                    params![
                        id,
                        issuer,
                        actor.identity_id,
                        request.operation_id,
                        intent,
                        now
                    ],
                )
                .map_err(|_| Error::storage())?;
            }
            id
        };
        let secret = token(&tx, &id, issuer, &intent)?;
        if crate::now() >= actor.expires_at.min(request.expires_at) {
            return Err(Error::unauthorized());
        }
        if let Some(grant) = issue {
            let mut metadata = grant.metadata(now)?;
            metadata.user_authorization = Some(UserAuthorization {
                issuer_credential_id: issuer.to_owned(),
                user_id: actor.identity_id.clone(),
                scopes: request.operations.clone(),
            });
            crate::identity::grants::local_issue(
                self,
                tx,
                grant,
                actor.expires_at.min(request.expires_at),
            )?;
            crate::identity::direct::Directory::publish(
                self,
                &c,
                &crate::verifier(&secret),
                metadata,
            )?;
        } else {
            tx.commit().map_err(|_| Error::storage())?;
        }
        Ok(IssuedUserDelegation {
            credential: IssuedCredential { id, token: secret },
            identity_id: request.identity_id,
            authorization: UserAuthorization {
                issuer_credential_id: issuer.to_owned(),
                user_id: actor.identity_id,
                scopes: request.operations,
            },
            expires_at: request.expires_at,
        })
    }
}
/// Shared by every credential entry point, not merely canonical authentication.
pub(crate) fn revalidate(
    c: &Connection,
    actor: &Actor,
    now: i64,
) -> Result<Option<UserAuthorization>> {
    let row = {
        // Source must be ordinary; a successor cannot manufacture a consent chain.
        c.prepare_cached("SELECT d.issuer_credential_id,d.user_identity_id,d.intent_json,EXISTS(SELECT 1 FROM user_delegations s WHERE s.credential_id=d.issuer_credential_id) FROM user_delegations d WHERE d.credential_id=?1")
            .and_then(|mut statement| {
                statement
                    .query_row([&actor.credential_id], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                    })
                    .optional()
            })
            .map_err(|_| Error::storage())
    }?;
    let Some((issuer, user_id, intent, issuer_delegated)): Option<(String, String, String, bool)> =
        row
    else {
        return Ok(None);
    };
    if issuer_delegated {
        return Err(Error::unauthorized());
    }
    let source = crate::identity::base_actor_from_connection_at(c, &issuer, now)?;
    let mut request: UserDelegationRequest =
        serde_json::from_str(&intent).map_err(|_| Error::storage())?;
    request.normalize()?;
    require_issuer(c, &source, &request, now)?;
    if source.identity_id != user_id
        || request.identity_id != actor.identity_id
        || request.operations != actor.scope.operations
        || request.recipients != actor.scope.recipients
        || request.expires_at != actor.expires_at
    {
        return Err(Error::unauthorized());
    }
    Ok(Some(UserAuthorization {
        issuer_credential_id: issuer,
        user_id,
        scopes: request.operations,
    }))
}
/// Identify both exact loss dependencies of a consenting grant. This is
/// attribution only. It cannot grant an action or revalidate a token.
pub(crate) fn parent(c: &Connection, id: &str) -> Result<Option<(String, String)>> {
    if let Some(g) = crate::identity::grants::find(c, id)? {
        return Ok(g
            .consent
            .as_ref()
            .map(|p| (p.issuer.clone(), p.user.clone())));
    }
    crate::authority_facts::row(
        c,
        "SELECT issuer_credential_id,user_identity_id FROM user_delegations WHERE credential_id=?1",
        params![id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
}
fn delegated_subjects(
    c: &Connection,
    identity: &str,
) -> Result<std::collections::BTreeSet<String>> {
    let mut subjects = crate::operations::application::installed(c)
        .map(|i| i.credentials.delegated_subjects(identity))
        .transpose()?
        .unwrap_or_default();
    let mut statement=c.prepare("SELECT DISTINCT child.identity_id FROM user_delegations d JOIN credentials child ON child.id=d.credential_id WHERE d.user_identity_id=?1 ORDER BY child.identity_id LIMIT 1024").map_err(|_|Error::storage())?;
    let ids = statement
        .query_map([identity], |r| r.get::<_, String>(0))
        .map_err(|_| Error::storage())?;
    for id in ids {
        subjects.insert(id.map_err(|_| Error::storage())?);
    }
    Ok(subjects)
}

/// Revoking a consenting Identity/credential must wait for every delegated
/// subject's existing IO readers, including generic/native entry points.
pub(crate) fn write_scopes(c: &Connection, identity: &str) -> Result<Vec<AuthorityScope>> {
    let mut scopes = vec![AuthorityScope::identity(identity, AuthorityMode::Write)?];
    for id in delegated_subjects(c, identity)? {
        scopes.push(AuthorityScope::identity(&id, AuthorityMode::Write)?);
    }
    if scopes.len() > 1024 {
        return Err(Error::new(
            "capacity-exceeded",
            "Delegation authority capacity exceeded",
        ));
    }
    Ok(scopes)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::{authority_facts::retired_history, changed_rows::Changed as _, Scope};
    use connect_protocol::{provisioning::ProvisioningCommand, Limits};
    use std::{
        sync::{mpsc, Arc},
        time::Duration,
    };
    struct Fixture {
        _dir: tempfile::TempDir,
        store: Arc<Store>,
        admin: Actor,
        issuer: String,
        user: String,
        target: String,
        request: UserDelegationRequest,
    }
    impl Fixture {
        fn new() -> Self {
            Self::setup(true)
        }
        fn setup(owned: bool) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let store =
                Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
            let store = Arc::new(if owned {
                store.owned_for_test().unwrap()
            } else {
                store
            });
            let admin = store.create_identity("administrator").unwrap().id;
            let admin_key = store
                .issue(&admin, Scope::operator(), crate::now() + 600)
                .unwrap();
            let admin = store.authenticate(&admin_key.token).unwrap();
            let user = store.create_identity("human-consenter").unwrap().id;
            let target = store.create_identity("agent").unwrap().id;
            let issuer = store
                .issue(
                    &user,
                    Scope {
                        operations: vec![
                            "credential.delegate".into(),
                            "send".into(),
                            "history".into(),
                        ],
                        recipients: vec![target.clone()],
                    },
                    crate::now() + 500,
                )
                .unwrap()
                .id;
            let request = UserDelegationRequest {
                operation_id: "explicit-consent".into(),
                identity_id: target.clone(),
                operations: vec!["send".into(), "history".into()],
                recipients: vec![user.clone()],
                expires_at: crate::now() + 300,
            };
            Self {
                _dir: dir,
                store,
                admin,
                issuer,
                user,
                target,
                request,
            }
        }
    }
    /// Every consent the mounted owner has written, as its journal keeps it.
    fn consents(store: &Store) -> Vec<String> {
        let c = store.connection().unwrap();
        let mut q = c
            .prepare(
                "SELECT CAST(body AS TEXT) FROM main.durable_journal_facts
                 WHERE instr(CAST(body AS TEXT),'\"consent\":{')>0 ORDER BY seq",
            )
            .unwrap();
        let rows = q.query_map([], |r| r.get(0)).unwrap();
        rows.collect::<rusqlite::Result<_>>().unwrap()
    }
    /// The old consent table never fills while an owner is mounted.
    fn retired_consents(store: &Store) -> i64 {
        store
            .connection()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM main.user_delegations", [], |r| {
                r.get(0)
            })
            .unwrap()
    }
    #[cfg(feature = "test-support")]
    #[test]
    fn installed_consent_replays_only_with_a_still_sufficient_issuer_scope() {
        for sufficient in [true, false] {
            let mut f = Fixture::new();
            let writer = crate::artifacts::bind_test_writer(
                &f.store,
                &[&f.admin.identity_id, &f.user, &f.target],
            );
            f.request.operations = vec!["send".into()];
            let child = f
                .store
                .issue_user_delegation(&f.issuer, f.request)
                .unwrap()
                .credential;
            let mut retained = vec!["credential.delegate".into()];
            if sufficient {
                retained.push("send".into());
            }
            f.store
                .set_credential_operations_for_test(&f.admin, &f.user, &f.issuer, &retained)
                .unwrap();
            let path = f.store.path.clone();
            drop(writer);
            drop(f.store);
            let reopened = Store::open(&path, Limits::default()).unwrap();
            assert!(!reopened.has_session_journal());
            assert!(reopened.admit_http_credential(&child.token).is_err());
            let _writer = crate::artifacts::bind_test_writer(&reopened, &[]);
            reopened.load_runtime_memberships().unwrap();
            let admission = reopened.admit_http_credential(&child.token);
            if sufficient {
                let (meta, proof) = admission.unwrap();
                assert!(proof.is_some());
                assert_eq!(meta.actor.identity_id, f.target);
                assert!(meta.actor.permits("send"));
                assert!(!meta.actor.permits("history"));
                assert_eq!(
                    meta.user_authorization
                        .as_ref()
                        .unwrap()
                        .issuer_credential_id,
                    f.issuer
                );
            } else {
                assert!(admission.is_err());
            }
        }
    }

    #[test]
    fn installed_consent_pins_both_credentials_and_never_inherits_parent_permissions() {
        use std::cell::Cell;
        thread_local! {static HITS:Cell<usize>=const{Cell::new(0)};}
        for cold in [false, true] {
            let f = Fixture::new();
            let bind = || {
                crate::artifacts::bind_test_writer(
                    &f.store,
                    &[&f.admin.identity_id, &f.user, &f.target],
                )
            };
            let mut writer = (!cold).then(bind);
            let count = || {
                let retired = retired_consents(&f.store);
                let c = f.store.connection().unwrap();
                let owner = crate::operations::application::installed(&c).unwrap();
                (
                    retired,
                    owner.credentials.count_for_test(),
                    owner.credentials.delegation_count().unwrap(),
                )
            };
            let before = count();
            let child = f
                .store
                .issue_user_delegation(&f.issuer, f.request.clone())
                .unwrap()
                .credential;
            if !cold {
                // One new credential and one consent, none in the old table.
                let issued = (0, before.1 + 1, before.2 + 1);
                assert_eq!(count(), issued);
                let retried = f
                    .store
                    .issue_user_delegation(&f.issuer, f.request.clone())
                    .unwrap()
                    .credential;
                assert_eq!(retried.id, child.id);
                assert!(retried.token == child.token);
                assert_eq!(count(), issued);
            }
            if cold {
                writer = Some(bind());
            }
            f.store
                .connection()
                .unwrap()
                .trace(Some(|_| HITS.set(HITS.get() + 1)));
            HITS.set(0);
            let (meta, proof) = f.store.admit_http_credential(&child.token).unwrap();
            let proof = proof.unwrap();
            assert_eq!(meta.user_authorization.as_ref().unwrap().user_id, f.user);
            assert!(meta.actor.permits("send"));
            assert!(!meta.actor.permits("credential.delegate"));
            f.store.admit_http_credential(&child.token).unwrap();
            assert_eq!(HITS.get(), 0);
            f.store.connection().unwrap().trace(None);
            f.store
                .execute_provisioning(
                    &f.admin.credential_id,
                    ProvisioningCommand::RevokeCredential {
                        operation_id: "withdraw-issuer".into(),
                        credential_id: f.issuer.clone(),
                    },
                )
                .unwrap();
            assert!(proof.current_metadata(&f.store).is_err());
            assert!(f.store.admit_http_credential(&child.token).is_err());
            drop(writer);
        }
    }
    #[test]
    fn delegation_without_an_owner_is_refused_and_records_nothing() {
        let f = Fixture::setup(false);
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let refused = f
            .store
            .issue_user_delegation(&f.issuer, f.request.clone())
            .unwrap_err();
        assert_eq!(refused.code, "authority-unavailable");
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        // Everything else about the request is valid.
        crate::authority_facts::retired_history::import(|| {
            f.store.issue_user_delegation(&f.issuer, f.request.clone())
        })
        .unwrap();
    }
    #[test]
    fn explicit_human_delegation_replays_same_secret_and_never_copies_parent_authority() {
        let f = Fixture::new();
        let issued = f
            .store
            .issue_user_delegation(&f.issuer, f.request.clone())
            .unwrap();
        let mut equivalent = f.request.clone();
        equivalent.operations.reverse();
        equivalent.operations.push("send".into());
        let replay = f
            .store
            .issue_user_delegation(&f.issuer, equivalent)
            .unwrap();
        assert_eq!(issued.credential.id, replay.credential.id);
        assert_eq!(issued.credential.token, replay.credential.token);
        let actor = f.store.authenticate(&issued.credential.token).unwrap();
        assert_eq!(actor.identity_id, f.target);
        assert!(actor.permits("send"));
        assert!(!actor.permits("credential.delegate"));
        assert!(!actor.permits("admin"));
        assert_eq!(actor.expires_at, f.request.expires_at);
        let metadata = f.store.credential_metadata(&actor.credential_id).unwrap();
        let authorization = metadata.user_authorization.unwrap();
        assert_eq!(authorization.user_id, f.user);
        assert_eq!(authorization.scopes, vec!["history", "send"]);
        assert!(f
            .store
            .credential_metadata(&f.issuer)
            .unwrap()
            .user_authorization
            .is_none());
        assert!(!format!("{issued:?}").contains(&issued.credential.token));
        // One signed journal fact holds the consent, whatever was replayed.
        assert_eq!(retired_consents(&f.store), 0);
        let saved = consents(&f.store);
        assert_eq!(saved.len(), 1);
        assert!(saved[0].contains(&actor.credential_id));
        assert!(saved[0].contains(&f.issuer));
        assert!(!saved[0].contains(&issued.credential.token));

        // Neither removing nor rewriting that fact yields an installation that
        // serves the credential. An unchanged copy does.
        let reopened = |name: &str, change: &dyn Fn(&Connection)| {
            let copy = f._dir.path().join(name);
            f.store.backup(&copy).unwrap();
            change(&Connection::open(&copy).unwrap());
            let store = Store::open_owned_for_test(&copy, Limits::default())?;
            let _writer = crate::artifacts::bind_test_writer(&store, &[]);
            store.authenticate(&issued.credential.token)
        };
        assert_eq!(
            reopened("unchanged.sqlite3", &|_| {}).unwrap().identity_id,
            f.target
        );
        assert!(reopened("deleted.sqlite3", &|c| {
            c.execute(
                "DELETE FROM durable_journal_facts
                 WHERE instr(CAST(body AS TEXT),'\"consent\":{')>0",
                [],
            )
            .changed();
        })
        .is_err());
        assert!(reopened("rewritten.sqlite3", &|c| {
            c.execute(
                "UPDATE durable_journal_facts
                 SET body=CAST(replace(CAST(body AS TEXT),'explicit-consent','other-consent!!!') AS BLOB)
                 WHERE instr(CAST(body AS TEXT),'\"consent\":{')>0",
                [],
            )
            .changed();
        })
        .is_err());
    }
    #[test]
    fn consent_refuses_scope_recipient_expiry_role_and_delegation_chain_escalation() {
        let f = Fixture::new();
        for change in [
            "operation",
            "recipient",
            "expiry",
            "wildcard",
            "admin",
            "delegate",
            "unknown-user-field",
        ] {
            let mut request = f.request.clone();
            match change {
                "operation" => request.operations = vec!["close".into()],
                "recipient" => request.recipients = vec!["ungranted-peer".into()],
                "expiry" => request.expires_at = crate::now() + 550,
                "wildcard" => request.operations = vec!["*".into()],
                "admin" => request.operations = vec!["admin".into()],
                "delegate" => request.operations = vec!["credential.delegate".into()],
                _ => {
                    let mut value = serde_json::to_value(&request).unwrap();
                    value["user_id"] = serde_json::json!("selected-user");
                    assert!(serde_json::from_value::<UserDelegationRequest>(value).is_err());
                    continue;
                }
            }
            assert!(
                f.store.issue_user_delegation(&f.issuer, request).is_err(),
                "{change}"
            );
        }
        let issued = f
            .store
            .issue_user_delegation(&f.issuer, f.request.clone())
            .unwrap();
        assert!(f
            .store
            .issue_user_delegation(&issued.credential.id, f.request.clone())
            .is_err());
        let mut changed = f.request.clone();
        changed.operations = vec!["send".into()];
        assert_eq!(
            f.store
                .issue_user_delegation(&f.issuer, changed)
                .unwrap_err()
                .code,
            "request-conflict"
        );
    }
    /// No command changes a person into an assistant or moves them to another
    /// tenant, but an earlier installation could have recorded either.
    #[test]
    fn imported_consent_needs_a_human_issuer_in_the_same_tenant() {
        for change in ["unchanged", "ai", "tenant"] {
            let f = Fixture::setup(false);
            let issued = retired_history::import(|| {
                let issued = f
                    .store
                    .issue_user_delegation(&f.issuer, f.request.clone())
                    .unwrap();
                // A person's change also reaches whoever holds their consent.
                let scopes = [&f.user, &f.target].map(|id| {
                    crate::AuthorityScope::identity(id, crate::AuthorityMode::Write).unwrap()
                });
                let writer = f.store.try_acquire_authority(&scopes).unwrap();
                let c = f.store.connection_with_authority(&writer).unwrap();
                match change {
                    "ai" => {
                        c.execute(
                            "UPDATE main.identities SET kind='ai' WHERE id=?1",
                            [&f.user],
                        )
                        .changed();
                    }
                    "tenant" => {
                        c.execute("INSERT INTO tenants(id) VALUES('other')", [])
                            .changed();
                        c.execute(
                            "UPDATE main.identities SET tenant_id='other' WHERE id=?1",
                            [&f.user],
                        )
                        .changed();
                    }
                    _ => {}
                }
                issued
            });
            assert_eq!(retired_consents(&f.store), 1);
            let _writer = crate::artifacts::bind_test_writer(
                &f.store,
                &[&f.admin.identity_id, &f.user, &f.target],
            );
            let read = f.store.authenticate(&issued.credential.token);
            let metadata = f.store.credential_metadata(&issued.credential.id);
            let mut next = f.request.clone();
            next.operation_id = "next-consent".into();
            let again = f.store.issue_user_delegation(&f.issuer, next);
            // The issuer itself still signs in, so only the consent is refused.
            f.store.revalidate(&f.issuer).unwrap();
            if change == "unchanged" {
                assert_eq!(read.unwrap().identity_id, f.target);
                assert!(metadata.unwrap().user_authorization.is_some());
                again.unwrap();
            } else {
                assert!(read.is_err(), "{change}");
                assert!(metadata.is_err(), "{change}");
                assert_eq!(again.unwrap_err().code, "forbidden", "{change}");
            }
        }
    }
    #[test]
    fn successor_scope_drift_revocation_expiry_and_tenant_changes_cannot_keep_consent_current() {
        // The tenant case is imported_consent_needs_a_human_issuer_in_the_same_tenant.
        for change in [
            "unchanged",
            "scope",
            "recipient",
            "expiry",
            "issuer-scope",
            "issuer-expired",
            "revoked",
        ] {
            let f = Fixture::new();
            let issued = f
                .store
                .issue_user_delegation(&f.issuer, f.request.clone())
                .unwrap();
            let child = &issued.credential.id;
            let mut scope = f.store.revalidate(child).unwrap().scope;
            match change {
                "scope" => {
                    scope.operations = vec!["admin".into(), "send".into()];
                    f.store
                        .observe_credential_for_test(&f.target, child, Some(scope), None);
                }
                "recipient" => {
                    scope.recipients = vec!["extra-peer".into()];
                    f.store
                        .observe_credential_for_test(&f.target, child, Some(scope), None);
                }
                "expiry" => f.store.observe_credential_for_test(
                    &f.target,
                    child,
                    None,
                    Some(f.request.expires_at + 1),
                ),
                "issuer-scope" => {
                    let mut scope = f.store.revalidate(&f.issuer).unwrap().scope;
                    scope.operations.retain(|op| op != "history");
                    f.store
                        .observe_credential_for_test(&f.user, &f.issuer, Some(scope), None);
                }
                "issuer-expired" => f.store.observe_credential_for_test(
                    &f.user,
                    &f.issuer,
                    None,
                    Some(crate::now() - 1),
                ),
                "revoked" => f.store.revoke(&f.admin, child).unwrap(),
                _ => f
                    .store
                    .observe_credential_for_test(&f.target, child, Some(scope), None),
            }
            let current = change == "unchanged";
            assert_eq!(
                f.store.authenticate(&issued.credential.token).is_ok(),
                current,
                "{change}"
            );
            assert_eq!(
                f.store.credential_metadata(child).is_ok(),
                current,
                "{change}"
            );
        }
    }
    #[test]
    fn issuer_revoke_waits_for_subject_io_readers_and_preserves_unrelated_credentials() {
        let f = Fixture::new();
        let issued = f
            .store
            .issue_user_delegation(&f.issuer, f.request.clone())
            .unwrap();
        let independent = f
            .store
            .issue(
                &f.target,
                Scope::messaging(vec![f.user.clone()]),
                crate::now() + 300,
            )
            .unwrap();
        let held = f
            .store
            .acquire_authority(
                &[AuthorityScope::identity(&f.target, AuthorityMode::Read).unwrap()],
                &AuthorityWait::new(Duration::from_secs(1)),
            )
            .unwrap();
        let store = f.store.clone();
        let admin = f.admin.clone();
        let issuer = f.issuer.clone();
        let (tx, rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            tx.send(store.revoke(&admin, &issuer)).unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        drop(held);
        rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        writer.join().unwrap();
        assert!(f.store.authenticate(&issued.credential.token).is_err());
        assert!(f.store.issue_user_delegation(&f.issuer, f.request).is_err());
        assert!(f.store.authenticate(&independent.token).is_ok());
    }
    #[test]
    fn protected_credential_and_identity_revocation_share_delegated_io_custody() {
        for identity in [false, true] {
            let f = Fixture::new();
            let issued = f.store.issue_user_delegation(&f.issuer, f.request).unwrap();
            let held = f
                .store
                .acquire_authority(
                    &[AuthorityScope::identity(&f.target, AuthorityMode::Read).unwrap()],
                    &AuthorityWait::new(Duration::from_secs(1)),
                )
                .unwrap();
            let store = f.store.clone();
            let credential = f.admin.credential_id.clone();
            let command = if identity {
                ProvisioningCommand::RevokeIdentity {
                    operation_id: "revoke-human".into(),
                    identity_id: f.user.clone(),
                    expected_revision: 0,
                }
            } else {
                ProvisioningCommand::RevokeCredential {
                    operation_id: "revoke-consenter".into(),
                    credential_id: f.issuer.clone(),
                }
            };
            let (tx, rx) = mpsc::channel();
            let writer = std::thread::spawn(move || {
                tx.send(store.execute_provisioning(&credential, command))
                    .unwrap();
            });
            assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
            drop(held);
            rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
            writer.join().unwrap();
            assert!(f.store.authenticate(&issued.credential.token).is_err());
        }
    }
}
