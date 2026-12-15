# Native codec update profile

An authenticated `connection.update` with `action: codec-renegotiate` requests
new RTP parameters on its exact retained native Connection. Conversation,
Session, Connection, operation ID and expected stream revision are required.
The physical peer, credential, configured wire scope and current parameter
confirmation must match the retained controller. A second physical peer cannot
borrow the same owner's Connection.

The broker retains the last successfully committed peer capability catalog and
substrate as metadata. An unconfirmed or failed offer cannot replace that catalog.
Later offers must still match the route’s physical substrate before they can
replace retained metadata. It grants no authority. Every transition still requires the original invocation's
explicit held current policy, and publication/forwarding require fresh current
media and audience grants. No synthetic offer or fabricated authorization proof
is used to reinterpret an update.

`codec_preferences` is a nonempty ordered list of at most 32 codec names. Names
are bounded and normalized; duplicate normalized names are invalid. `streams`,
when present, names a nonempty set of at most 32 unique existing logical streams.
When omitted, it selects all current RTP streams. Reliable data retains its
parameters; explicitly treating a data protocol as an RTP codec is unsupported.
`details` is not accepted for this action.

Every selected stream must have a compatible preference in the current server
and last confirmed peer direction-specific catalogs. The complete target set
is validated before preparation. An incompatible target refuses the complete
update. Other streams retain their selected parameters. Logical IDs, direction,
hold and source mute survive compatible transport replacement.

Core prepares the complete retained program and the server sends one scoped
`connection.offer` during the ongoing update. Its `native-prepared/1` setup names
the original update ID, next revision and exact logical/transport bindings. The
peer must return an authenticated, signed `connection.answer` with matching
scopes, operation, substrate, streams and setup. Parameter confirmation is not
readiness, flow or Participant presence. There is no initial `connection.answer`
to the update itself; after local commit, the fixture acknowledges an explicitly
labelled `local_codec_commit` result.

Until the valid confirmation and atomic commit, the old media program remains
available. Invalid answers, timeouts, cancellation or changed authority cannot
commit a partial program. Prepared native handles are burned even on failure;
retry cannot reuse an uncertain old handle. Following a successful replacement,
queued old media and old handles cannot satisfy new binding readiness. The new
binding needs actual permitted traffic before lifecycle events.

Ordinary packet forwarding preserves encoding and refuses a codec mismatch.
Managed audio scenes own transcoding; matching direct-relay codec updates do not
prove a managed-scene codec transition. `connection.ready` is a one-time event;
a replaced logical binding emits `stream.opened` only after its new actual flow.
New commands on the physical actor queue while an invocation owns the signed
parameter reply lane; their expected revision is rechecked when they run.

These APIs return historical local graph metadata, not durable operation receipts.
Production handlers must preserve the logical mutation ID and reconcile their
existing journal/current state after an uncertain result. Production canonical
Session/journal/Store installation, public subscriptions and end handling, initial
Participant/media admission, complete inactive semantics, automatic refresh and
full Gate 6 application lanes remain unfinished. Local TLS fixtures do not close
Linux ARM64, remote/native/browser or named provider qualification. Named external
rehearsals require bounded G6-093 configuration; publication is separate.

### Live Session policy reconciliation

A `session.update` codec policy change and the physical application of that
policy have distinct outcomes. When live reconciliation is required, admit
only if the bounded coordinator is available. Freeze each eligible target's
original generation, selection and revision. Commit the policy decision,
immutable target set, child obligations and `codec_reconciliation` reference
together. The reference carries a separate `operation_id` and `record_id`.
The policy receipt remains unchanged even if application later fails.

For each changed target, bind one attempt to the reconciliation original before
dispatch. Unchanged targets retain their bindings. Skip superseded unissued
work. Bind every applied or refused observation to its exact authorized target,
generation and attempt. Validate the matching v3 outcome before settlement.
Coalesce known target observations in one append where safe. Never resubmit
possible IO after loss, timeout or restart. Cancellation prevents further
issue and cannot erase a submitted attempt or restore an older policy.

Expose status and cancellation under current owner, membership, management
and original audience checks. Once all target outcomes are definitive, return
the aggregate disposition including any partial refusals without revealing
private Connection IDs. Pending, unknown and cancelled states carry no completed
result. Reconstruct the target set and individual outcomes from the journal
on restart. Test one refusal and one lost response in the same operation.
