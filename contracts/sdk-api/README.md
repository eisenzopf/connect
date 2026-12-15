# Shared SDK contract proofs (G6-059)

These declarations and complete application outlines describe the target public
SDK surface. They are compile-only contract proofs, not transports, mock clients,
installed packages, or evidence of SDK runtime parity. The frozen method/result
contract is recorded in `contracts/sdk-gate-6-api.json` and
`docs/SDK_COMPATIBILITY.md`.

Revision 7 retains the 28 shared method targets and the 24 mutation descriptors
from revision 6. One additional descriptor, `session_codec_reconcile`, follows
[server-created codec work](../native-codec-profile.md#live-session-policy-reconciliation).
An accepted codec policy can finish before the devices apply it. The completed
Session exposes `codec_reconciliation()` in Rust and Python and
`codecReconciliation()` in Node and browser when live targets exist. Its
Operation supports authorized status, bounded waits and independent cancellation.
The server alone creates this operation. There is no new submission command.

The four mutation continuation shapes remain unchanged. Save the separate
codec operation with its Conversation, Session and `codec-reconciliation`
continuation. It binds the original record ID, policy operation ID and committed
topology revision. A restored handle must match those fields on authorized
observation. Only completion supplies counts, which may include refusals.
A local timeout cannot submit a cancellation or repeat a device update.

Revision 6 added explicit Conversation close, paged history and read reporting.
Close and read reports require saved logical IDs. History uses a separate
cursor and cannot emit a read receipt.

Each language expresses private send with separate delivery observations,
consultation, handoff, device move, status-first recovery, incoming invitations,
local wait cancellation versus a durable cancellation decision, capability
refusal, journal resumption, consultation return, and client/reader cleanup.
Existing public handles and saved application intent are explicit inputs. No
outline requires a Store, private route identifier, or provider API.

Mutations asynchronously return observable Operations. Explicit bounded `wait`
returns the typed completion. `waitUntilReady` observes operation state; it does
not prove decoded media. Stable logical mutation IDs are saved before I/O.
Recovery reconstructs the original Operation and queries status without another
mutation. Session, topology, conversation, and stream revisions are distinct.
Trusted provisioning is a separate administrative capability.

Run `bash scripts/prepare-dependencies.sh` first. Then, using a verification
Python with `mypy==2.4.0` installed:

```sh
python scripts/check-gate6-sdk-outlines.py --output .local/gate-6/sdk-contract/outlines-new
```

Saved-reference restoration also validates original command kind before any I/O.

The checker uses the repository's TypeScript compiler and Rust compiler, checks
browser and Node environments separately, targets Python 3.12, and requires six
unsuppressed negative diagnostics in each compiler target. Negative cases reject
mixed resource IDs, wrong revision families, two device-move targets, an empty
private audience, participant-client provisioning, and a message reference used
as a move Operation. Inputs and logs are hashed; private outputs stay ignored.
