# Orchestration reference model

The authoring file uses the JSON-compatible subset of YAML 1.2 so the compiler,
Rust build tooling and reviewer tools can share a document without custom tags,
merge keys or executable expressions. The design checker compiles it using
the Python standard library. [Model](model.yaml) · [Grammar](model.schema.json)
· [Behavior traces](model-traces.json).

A stable ORCH family groups the rows of one business operation. A row declares
an exact input, expected resource states, a conjunction of typed guards,
assignments and effect descriptors. A normalized input may appear on several
rows only when their source states are disjoint. An unmatched input produces an
out-of-state result. A false guard returns its name and preserves all region
values. Unknown or malformed inputs fail validation. The interpreter accepts
only the finite guard operators in the grammar.

Every region carries a resource key. A decision runs against the slice identified
by those keys under the authenticated resource owner. The frozen COS-02 model describes the original Conversation host. The selected implementation places live topology at the Rust Session owner and shared policy at the Conversation owner. The implementation must verify identical reducer semantics for that placement. [Runtime decision](../connect-session-runtime-proposal.html#selected-handoff-strategy). For example, a move
resolves an incumbent and candidate, the current Session, the original
operation, and its reserved outbox slot. Other Sessions and other operations
have their own region instances. The caller resolves those instances before
the pure decision and applies its full assignment set atomically. The fixture
interpreter takes one already resolved slice. Multi-owner routing, native
authentication, effect custody and durable replay are implementation work.

The five new wire families in the receiver/receipt profiles normalize into the
typed inputs as follows. The adapter validates the authenticated outer
correlation, current peer, direction, parameters, generation and track set.
The reducer receives immutable verified facts scoped to that request.

| Wire family | Native or model owner |
| --- | --- |
| `handoff.challenge` | Sent while the candidate is privately prepared. The adapter owns the original nonce, expiry, required tracks and physical bindings. |
| `handoff.readiness` | Successful decoder validation emits `decoder-ready`. `move.publish-request` rechecks authority, generations, finite deadline, all tracks and Session state before issuing `core.compareAndPublishOriginal`. |
| `handoff.published` | A Core `physical-publication` witness installs post-cut state and makes the original notice available. The endpoint processes the signed notice under its current local fence. |
| `handoff.received` | Enters `publication-receipt`. The original notice transitions to acknowledged and the receiver drain continues. |
| `handoff.presented` | Enters `move.presented` only after validation of the actual selected outputs for every required track in the original publication. Authenticated takeover or the earlier applicable cutoff retires the predecessor. |

The reference also exercises ordered inputs from the journal, provider status,
immutable Artifact verification, invitations, history sharing and receipt
preferences. A failed completion, an uncertain completion and a definitely
unsubmitted effect have distinct guards and recovery paths. A “ready” witness
belongs to a particular role. For example a gateway observation can establish
the gateway's contracted flow capability while handset playback requires its
own evidence. The profile registry specifies the required strength.

The authored table now lives in `orchestration/connect.yaml` (model version 2)
and `crates/connect-orchestration` compiles it into the typed reducer. This
directory's `model.yaml` is the reviewed reference copy; the checker reads the
production chart and fails if the two differ apart from the version stamp. The
Rust Session runtime (`crates/connect-session-runtime`) drives the move traces
M01–M04, M13 and M14 in `tests/reference_traces.rs` and must keep matching them.
The Store, service, server and native adapter implement the effect contracts.
The SDK supplies signed observations or typed intents through its normal
public entry points.

Production binding must establish the provenance of each guard. For example,
`appliedWitness` comes from the owner that performed the exact operation,
`reservedCapacity` comes from successful reservation, and `readyTracks` comes
from the receiver's validated observations. Mapping arbitrary wire booleans to
any of these facts would invalidate the design. Production tests must exercise
the reservation, decode, fencing and journal sites at those real boundaries.
Timeout is a typed event from an armed local timer with a resource incarnation,
kind and generation. Notice expiry, original preparation and predecessor drain
have independent clocks and cutoffs.

Run the two model checks from the repository root.

```sh
python3 scripts/check-orchestration-model.py
python3 -m unittest discover -s scripts/tests -p test_orchestration_model.py
```

The compiler checks declared types, complete public input-family assignments,
scope writes, guard/effect/contract/proof references, structurally reachable
states and ambiguous source matches. The selected traces check exact effects
and state across multiple turns, using bounded symbolic native observations.
Compiler counterexamples include removing audio readiness, issuing a second
physical cut on delivery retry and retiring a receiver on notice receipt.
Runtime qualification still requires the public server/SDK, actual decoded
media, held production controls and native resource cleanup specified in the
delivery plan.
