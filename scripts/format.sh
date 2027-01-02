#!/usr/bin/env bash
set -euo pipefail
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$script_dir/.."
# Format the current migration batch independently of upstream checkouts
# and unrelated workspace files. Include untracked modules before staging.
if [[ "${1:-}" == "--changed" ]]; then
    shift
    while IFS= read -r -d '' path; do
        [[ -f "$path" ]] || continue
        case "$path" in
            crates/*.rs) edition=2021 ;;
            contracts/sdk-api/rust/*.rs) edition=2024 ;;
            *) continue ;;
        esac
        rustfmt --edition "$edition" --config skip_children=true "$@" "$path"
    done < <(git diff --name-only --diff-filter=ACMRT -z HEAD -- crates contracts/sdk-api/rust
             git ls-files --others --exclude-standard -z -- crates contracts/sdk-api/rust)
    exit 0
fi
# Explicit packages keep formatting out of verified upstream path dependencies.
cargo fmt -p connect-orchestration -p connect-fuzz -p connect-durable -p connect-session-runtime -p connect-installation-conformance -p connect-media-conformance -p connect-connector-http -p connect-connector-api -p connect-protocol -p connect-store -p connect-service -p connect-client -p connect-server -p connect-connectors -p connect-native-video -p connect-review-loop -p connect-mcp "$@"

# Independently buildable connector contribution fixture.
cargo fmt --manifest-path examples/connector-template/Cargo.toml "$@"

cargo fmt --manifest-path examples/connector-contribution/Cargo.toml "$@"

cargo fmt --manifest-path examples/media-connector-template/Cargo.toml "$@"

cargo fmt --manifest-path examples/rust-sdk-journey/Cargo.toml "$@"

cargo fmt --manifest-path examples/sdk-installation/rust/Cargo.toml "$@"

# Declaration-only shared SDK contract fixtures live outside Cargo workspaces.
rustfmt --edition 2024 contracts/sdk-api/rust/contract.rs contracts/sdk-api/rust/outline.rs contracts/sdk-api/rust/negative.rs "$@"

# Independent public interceptor regression, compiled only by its component lane.
rustfmt --edition 2024 scripts/tests/rtc_source_clock_startup.rs "$@"
