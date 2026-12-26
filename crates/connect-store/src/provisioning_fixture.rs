//! Isolated Gate 6 fixture changes using real Store write units. No
//! connection, mutable grant or caller-supplied SQL leaves the Store.
use crate::{identity::direct::Directory, AuthorityMode, AuthorityScope, Scope, Store};
use rusqlite::{params, TransactionBehavior};

#[derive(Clone, Copy, Debug)]
pub enum ProvisioningStep<'a> {
    OtherTenant,
    ForeignCredentialTenant,
    EmptyConversations,
    ExpireIdentityReceipt,
    ExpireCredentialReceipt,
    DropRecipients(&'a str),
    DropAdmin(&'a str),
    RestoreRevokedCredential(&'a str),
    RestoreRevokedEndpoint(&'a str),
    RebindRevokedEndpoint(&'a str),
}

impl Store {
    pub fn apply_provisioning_fixture_for_test(
        &self,
        owner: &str,
        step: ProvisioningStep<'_>,
    ) -> rusqlite::Result<()> {
        use ProvisioningStep::*;
        let write = AuthorityMode::Write;
        let mut scopes = vec![AuthorityScope::identity(owner, write).expect("fixture owner")];
        match step {
            OtherTenant => {
                scopes.push(AuthorityScope::identity("id_other", write).expect("other principal"))
            }
            ForeignCredentialTenant => scopes.push(
                AuthorityScope::identity("id_credential_foreign", write)
                    .expect("foreign principal"),
            ),
            EmptyConversations => {
                for id in ["conv_one", "conv_two"] {
                    scopes.push(
                        AuthorityScope::conversation(id, write).expect("fixture conversation"),
                    );
                }
            }
            _ => {}
        }
        let held = self
            .try_acquire_authority(&scopes)
            .expect("fixture authority");
        let mut c = self
            .connection_with_authority(&held)
            .expect("fixture writer");
        let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let (Some(installed), DropRecipients(id) | DropAdmin(id)) =
            (crate::operations::application::installed(&tx), step)
        {
            let mut scope = crate::identity::actor_from_connection(&tx, id)
                .expect("fixture credential")
                .scope;
            scope.recipients = vec![];
            if matches!(step, DropAdmin(_)) {
                scope = Scope {
                    operations: vec!["health".into()],
                    recipients: vec!["*".into()],
                };
            }
            installed
                .credentials
                .observe_for_test(id, owner, Some(scope), None)
                .expect("mounted grant");
            drop(tx);
            Directory::refresh_subject(&c, owner).expect("mounted grant");
            return Ok(());
        }
        let update = |sql: &str, id: &str| -> rusqlite::Result<()> {
            assert_eq!(tx.execute(sql, params![id, owner])?, 1, "fixture row");
            Ok(())
        };
        match step {
            OtherTenant => tx.execute_batch(
                "INSERT INTO tenants(id) VALUES('tenant_other');
                 INSERT INTO identities(id,alias,capabilities,tenant_id)
                 VALUES('id_other','other','[]','tenant_other');",
            ),
            ForeignCredentialTenant => tx.execute_batch(
                "INSERT INTO tenants(id) VALUES('credential_foreign');
                 INSERT INTO identities(id,alias,capabilities,tenant_id)
                 VALUES('id_credential_foreign','credential-foreign','[]','credential_foreign');",
            ),
            EmptyConversations => {
                tx.execute_batch("INSERT INTO conversations(id) VALUES('conv_one'),('conv_two');")
            }
            ExpireIdentityReceipt | ExpireCredentialReceipt => update(
                "UPDATE operations SET tombstoned=1,intent_json=NULL,result_json=NULL
                 WHERE operation_id=?1 AND owner_id=?2",
                if matches!(step, ExpireIdentityReceipt) {
                    "tombstone"
                } else {
                    "credential-revoke"
                },
            ),
            DropRecipients(id) => update(
                "UPDATE credentials SET recipients='[]' WHERE id=?1 AND identity_id=?2",
                id,
            ),
            DropAdmin(id) => update(
                r#"UPDATE credentials SET operations='["health"]',recipients='["*"]'
                   WHERE id=?1 AND identity_id=?2"#,
                id,
            ),
            RestoreRevokedCredential(id) => update(
                "UPDATE credentials SET revoked=0 WHERE id=?1 AND identity_id=?2",
                id,
            ),
            RestoreRevokedEndpoint(id) => update(
                "UPDATE endpoints SET verification_state='verified' WHERE id=?1 AND identity_id=?2",
                id,
            ),
            RebindRevokedEndpoint(id) => update(
                "UPDATE endpoints SET address='+12025550103' WHERE id=?1 AND identity_id=?2",
                id,
            ),
        }?;
        tx.commit()
    }

    /// Give a mounted grant another end, as an administrator's change does.
    pub fn set_credential_expiry_for_test(
        &self,
        owner: &str,
        credential: &str,
        expires_at: i64,
    ) -> connect_protocol::Result<()> {
        let held = self.write_identity_authority(owner)?;
        let c = self.connection_with_authority(&held)?;
        crate::operations::application::installed(&c)
            .expect("mounted grants")
            .credentials
            .observe_for_test(credential, owner, None, Some(expires_at))?;
        Directory::refresh_subject(&c, owner)
    }

    /// Change what the mounted owner holds of one grant, and publish it to its
    /// holder and to everyone it delegated to, as a real change does. No
    /// command narrows recipients or moves an expiry.
    #[cfg(test)]
    pub(crate) fn observe_credential_for_test(
        &self,
        owner: &str,
        credential: &str,
        scope: Option<Scope>,
        expires: Option<i64>,
    ) {
        let held = self
            .write_identity_authority(owner)
            .expect("fixture identity writer");
        let c = self.connection_with_authority(&held).expect("fixture unit");
        let credentials = &crate::operations::application::installed(&c)
            .expect("mounted owner")
            .credentials;
        credentials
            .observe_for_test(credential, owner, scope, expires)
            .expect("mounted grant");
        let mut subjects = credentials.delegated_subjects(owner).expect("subjects");
        subjects.insert(owner.into());
        for subject in &subjects {
            Directory::refresh_subject(&c, subject).expect("mounted grant");
        }
    }

    /// Keep an actual expiry transaction open until the target writer is
    /// admitted on another Store connection. No lock or SQL handle escapes.
    pub fn with_credential_expiry_for_test<T>(
        &self,
        owner: &str,
        credential: &str,
        while_held: impl FnOnce() -> T,
    ) -> rusqlite::Result<T> {
        self.observe_credential_expiry_for_test(owner, credential, crate::now() - 1, while_held)
    }

    /// The same unit for any moved expiry. No command moves one.
    pub(crate) fn observe_credential_expiry_for_test<T>(
        &self,
        owner: &str,
        credential: &str,
        until: i64,
        while_held: impl FnOnce() -> T,
    ) -> rusqlite::Result<T> {
        let held = self
            .write_identity_authority(owner)
            .expect("fixture identity writer");
        let mut c = self.connection_with_authority(&held).expect("fixture unit");
        let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let installed = crate::operations::application::installed(&tx);
        if installed.is_none() {
            assert_eq!(
                tx.execute(
                    "UPDATE credentials SET expires_at=?3 WHERE id=?1 AND identity_id=?2",
                    params![credential, owner, until]
                )?,
                1
            );
        }
        let result = while_held();
        // Publish before the SQL writer is free, as a real revocation does.
        if let Some(installed) = installed {
            installed
                .credentials
                .observe_for_test(credential, owner, None, Some(until))
                .expect("mounted grant");
            Directory::refresh_subject(&tx, owner).expect("mounted grant");
        }
        tx.commit()?;
        Ok(result)
    }
}
