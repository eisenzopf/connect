//! Export the exact review artifacts compiled alongside this crate.
use std::{env, error::Error, fs, path::PathBuf};

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args_os().skip(1);
    let directory = args.next().map(PathBuf::from);
    let directory = directory
        .filter(|_| args.next().is_none())
        .ok_or("usage: export_review <output-directory>")?;
    fs::create_dir_all(&directory)?;
    for (name, contents) in [
        (
            "index.html",
            include_str!(concat!(env!("OUT_DIR"), "/index.html")),
        ),
        (
            "registry.json",
            include_str!(concat!(env!("OUT_DIR"), "/registry.json")),
        ),
        (
            "regions.mmd",
            include_str!(concat!(env!("OUT_DIR"), "/regions.mmd")),
        ),
        (
            "transitions.md",
            include_str!(concat!(env!("OUT_DIR"), "/transitions.md")),
        ),
    ] {
        fs::write(directory.join(name), contents)?;
    }
    Ok(())
}
