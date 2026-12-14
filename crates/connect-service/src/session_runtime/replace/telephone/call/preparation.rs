//! No phase advances on attempted work alone. Every successor requires
//! a fresh Session snapshot and its predecessor's actual observation.
use super::*;
use crate::canonical_media::owner_telephone::preparation::Ready;
use connect_media::replace::telephone::Step;

impl Call {
    pub(super) fn scene(&mut self, stage: Stage) -> Result<ReplaceLive> {
        let mut live = self.current()?;
        let dialog = self.dialog.as_ref().ok_or_else(Error::forbidden)?;
        live.preparation = Some(dialog.held.prepared.clone());
        live.telephone_replacement = Some(dialog.replacement()?);
        self.begin(&live, stage)?;
        Ok(live)
    }
    pub(crate) async fn prepare(&mut self) -> Result<Ready> {
        self.scene(Stage::Resources)?;
        let muted = self
            .dialog
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .mute()
            .await?;
        self.leg
            .resources(&muted.acceptance, &muted.observed)
            .map_err(|_| Error::forbidden())?;
        self.scene(Stage::Phase(Step::Attach))?;
        muted.attach().await?;
        self.leg
            .phase(Step::Attach, true)
            .map_err(|_| Error::forbidden())?;
        self.scene(Stage::Phase(Step::Activate))?;
        let (operation, preparation) = muted.activate().await?;
        self.leg
            .phase(Step::Activate, true)
            .map_err(|_| Error::forbidden())?;
        let ready = muted
            .wait(
                self.dialog.as_mut().ok_or_else(Error::forbidden)?,
                operation,
                preparation,
            )
            .await?;
        self.scene(Stage::Phase(Step::Readiness))?;
        self.leg
            .phase(Step::Readiness, true)
            .map_err(|_| Error::forbidden())?;
        Ok(ready)
    }
}
