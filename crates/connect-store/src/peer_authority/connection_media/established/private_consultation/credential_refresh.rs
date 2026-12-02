//! The same private scene under an exact prepared credential transition.
use super::*;

impl NativePrivateConsultationSeal {
    pub(crate) fn for_credential_refresh(
        &self,
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        origins: &[Arc<NativeMediaOrigin>],
    ) -> Result<Arc<Self>> {
        self.require_original(store, c, owner)?;
        let mut next = self.clone();
        let selected = active::current_installed(store, c, self.record_id())?;
        for origin in origins {
            if !self.depends_on_connection(origin.connection_id())
                && !selected.as_ref().is_some_and(|scene| {
                    [
                        scene.primary.as_str(),
                        scene.candidate.as_str(),
                        scene.remote.as_str(),
                    ]
                    .contains(&origin.connection_id())
                })
            {
                continue;
            }
            let resolved = attempt.rtp_origin(plan, origin)?;
            // Every successor credential separately retains the physical,
            // audience and private-context restrictions of this exact member.
            facts_for_with_runtime(
                store,
                c,
                &resolved,
                ReadPurpose::InstalledPrivateMedia,
                Some(owner),
            )?;
            next.credential_origins
                .insert(origin.connection_id().to_owned(), Arc::new(resolved));
        }
        Ok(Arc::new(next))
    }
}

impl Seal {
    pub(in crate::peer_authority::connection_media::established) fn refresh_private_dependencies(
        &mut self,
        store: &Store,
        c: &Connection,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        dependencies: &[Arc<NativeMediaOrigin>],
    ) -> Result<()> {
        if let Some(private) = &self.private {
            let owner = private.installation_owner()?;
            self.private = Some(private.for_credential_refresh(
                store,
                c,
                &owner,
                plan,
                attempt,
                dependencies,
            )?);
        }
        if let Some(private) = &self.private_replacement {
            self.private_replacement =
                Some(private.for_credential_refresh(store, c, plan, attempt, dependencies)?);
        }
        Ok(())
    }
}
