//! Validate the installed chart before database recovery or listener startup.
use anyhow::{Context, Result};
use connect_service::{RuntimeModel, MODEL_YAML};
use std::path::Path;
use tokio::io::AsyncReadExt;

pub(super) async fn load(path: Option<&Path>) -> Result<RuntimeModel> {
    let Some(path) = path else {
        return Ok(RuntimeModel::compiled());
    };
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    // A FIFO must not block startup before we can inspect the opened handle.
    #[cfg(unix)]
    options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
    let file = options
        .open(path)
        .await
        .context("Open configured orchestration model")?;
    anyhow::ensure!(
        file.metadata().await?.is_file(),
        "Expected a regular orchestration model file"
    );
    let mut bytes = Vec::with_capacity(MODEL_YAML.len() + 1);
    file.take((MODEL_YAML.len() + 1) as u64)
        .read_to_end(&mut bytes)
        .await
        .context("Read configured orchestration model")?;
    RuntimeModel::from_yaml(&bytes).context("Orchestration model does not match this release")
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::canonical::{CanonicalServerConfig, RunningCanonicalServer};

    #[tokio::test]
    async fn a_fifo_is_refused_without_waiting_for_a_writer() {
        let temp = tempfile::tempdir().unwrap();
        let fifo = temp.path().join("connect.yaml");
        rustix::fs::mkfifoat(
            rustix::fs::CWD,
            &fifo,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        )
        .unwrap();
        let error = load(Some(&fifo)).await.unwrap_err();
        assert!(error
            .to_string()
            .contains("regular orchestration model file"));
    }

    #[tokio::test]
    async fn changed_model_is_refused_before_recovery_even_when_the_database_is_missing() {
        let temp = tempfile::tempdir().unwrap();
        let directory = temp.path().join("installation");
        crate::cli::canonical_init::initialize(&directory, false, "127.0.0.1:0".parse().unwrap())
            .unwrap();
        let config = CanonicalServerConfig::load(&directory.join("server.toml")).unwrap();
        let chart = directory.join("connect.yaml");
        assert_eq!(config.orchestration_model.as_ref(), Some(&chart));
        assert_eq!(std::fs::read(&chart).unwrap(), MODEL_YAML);
        let mut bad = config.clone();
        bad.database = directory.join("absent.sqlite3");
        for wrong in [
            MODEL_YAML[..MODEL_YAML.len() - 1].to_vec(),
            [MODEL_YAML, b" "].concat(),
        ] {
            std::fs::write(&chart, wrong).unwrap();
            let error = Box::pin(RunningCanonicalServer::start(bad.clone()))
                .await
                .err()
                .expect("chart mismatch");
            assert!(
                error
                    .to_string()
                    .contains("Orchestration model does not match"),
                "{error}"
            );
            assert!(!bad.database.exists());
        }
        std::fs::remove_file(&chart).unwrap();
        assert!(load(Some(&chart)).await.is_err());
        std::fs::write(&chart, MODEL_YAML).unwrap();
        let server = Box::pin(RunningCanonicalServer::start(config))
            .await
            .unwrap();
        let installed = server.service.canonical_runtime_model().unwrap();
        assert_eq!(installed.version(), 3);
        assert_eq!(installed, load(None).await.unwrap());
        assert_eq!(installed, RuntimeModel::from_yaml(MODEL_YAML).unwrap());
        server.shutdown().await.unwrap();
    }
}
