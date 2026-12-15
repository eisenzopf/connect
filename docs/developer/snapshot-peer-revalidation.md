# Snapshot peer-source revalidation

The installed Node control fixture identified a four-second deadline in
`Session.refresh()` after helper restart. Native end status/wait and Session end
wait had already passed. Session refresh reads the current Conversation
snapshot; the previous recorded full run passed this path, so the precise cause
of every historical deadline remains unproven.

## Current Rust authority and continuation checks

The [reader change](connect-runtime-edit-plan.html#CHANGE-11) links the signed
snapshot and event paths to the [master index](connect-top-down-validation.html).
Each page starts from its exact held request and actual signed bindings.
The first credential in a delegated read contributes its own source scopes.
The executor renders the final reader's authorized page once and compares the
actual sources with the held scopes. A final check verifies the member, epoch,
ceiling, peer, installation and expiry.

The [page actor](../../crates/connect-store/src/peer_authority/binding.rs) comes
from the current signed binding. Each request captures its own projection.
An event read verifies only the Session generations it consulted. A topology
snapshot verifies the complete set. A changed source returns a retryable
refusal without consuming the cursor or repeatedly reading the same state.
After commit and final checks, only a page with a successor publishes a
[continuation](../../crates/connect-store/src/events/snapshots.rs). The continuation
preserves the original revision and watermark. Each use still needs current
authority. A failed attempt cannot evict an earlier continuation.

See the [current scope and results](connect-journal-validation-plan.md#service-verification)
for the Mac checks. The older Ubuntu results below cover their recorded revision.

## Historical Ubuntu verification

At the recorded revision, the regression tests counted three captures for
one credential and seven for two credentials. These are historical figures.

The Ubuntu verifier built the Store test binary, checked all three new names,
and passed 22 snapshot and 38 peer-authority functions, including the capture,
projection-coverage and current-key regressions. The same source-bound run
passed all 77 existing native functions and the installed Node control/recovery
journey for EdDSA and ES256 in 64.72 seconds. Its ten phases completed within
the unchanged four-second SDK, 15-second phase and 90-second function budgets;
all six original helpers and both servers joined, with zero physical peers and
media readers. Both no-grant movement refusals also passed in both algorithms.

Artifact 12842951491 from commit `8e7a8d21` verifies 8,077 unchanged inputs;
3,985 tracked sources were independently compared with that Git revision.
Compiled Store/server/CLI hashes and the full results are in the
[evidence record](../evidence/gate-6/snapshot-peer-revalidation.json).
The long CI phase was a 1,385.93-second server-library rebuild; Store compilation
took 55.53 seconds. Local Mac Rust execution remains explicitly skipped because
of the retained linker ENOSPC.

This proves the duplicate-work reduction and these functional/security scopes.
It does not establish the cause of every earlier timing failure or qualify a
performance profile, newer SDK receipt/audio scenes, full Node SDK or Gate 6.
