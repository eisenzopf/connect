//! Which TypeScript and Python packages a server test drives. By default the
//! checkout's own build. `CONNECT_GATE6_INSTALLED_SDKS=1` allows only the
//! installed packages, so a file missing from a package cannot go unnoticed.
#![allow(dead_code)] // Each test program uses a part of this module.
use std::{
    ffi::OsStr,
    path::{Path, PathBuf},
};

fn checkout() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

pub(crate) fn required() -> bool {
    std::env::var_os("CONNECT_GATE6_INSTALLED_SDKS").as_deref() == Some(OsStr::new("1"))
}

/// The distribution folder of the TypeScript package.
pub(crate) fn typescript_dist() -> PathBuf {
    let built = checkout().join("sdk/typescript/dist");
    let named = std::env::var_os("CONNECT_GATE6_TS_DIST").map(PathBuf::from);
    if !required() {
        return named.unwrap_or(built);
    }
    let installed = named
        .expect("CONNECT_GATE6_TS_DIST names the installed distribution")
        .canonicalize()
        .unwrap();
    assert!(
        installed.ends_with("node_modules/@rudeless/connect/dist"),
        "not an installed TypeScript package"
    );
    installed
}

/// A Node program that imports the package through `CONNECT_TYPESCRIPT_SDK`.
pub(crate) fn node(script: &Path) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(
        std::env::var_os("CONNECT_GATE6_NODE").unwrap_or_else(|| "node".into()),
    );
    command
        .arg(script)
        .env("CONNECT_TYPESCRIPT_SDK", typescript_dist().join("index.js"));
    command
}

/// A Python program. The installed lane is isolated from the checkout.
pub(crate) fn python(script: &Path) -> tokio::process::Command {
    let interpreter = std::env::var_os("CONNECT_GATE6_PYTHON");
    let mut command = if required() {
        let interpreter =
            PathBuf::from(interpreter.expect("CONNECT_GATE6_PYTHON has the installed wheel"));
        assert!(interpreter.is_absolute() && interpreter.is_file());
        let mut command = tokio::process::Command::new(interpreter);
        command
            .arg("-I")
            .env_remove("PYTHONPATH")
            .env_remove("PYTHONHOME")
            .env_remove("PYTHONUSERBASE");
        command
    } else {
        let mut command =
            tokio::process::Command::new(interpreter.unwrap_or_else(|| "python3".into()));
        command.env("PYTHONPATH", checkout().join("sdk/python"));
        command
    };
    command.arg(script).env("PYTHONDONTWRITEBYTECODE", "1");
    command
}
