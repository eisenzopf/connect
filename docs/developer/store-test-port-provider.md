# Provider dispatch and retention tests moved to the Session and journal owners

These 13 `connect-store` library tests cover code that commit ef7281a2c changed
when it removed polling. On 41a79d466, 11 failed because their setup or reads
used SQL tables the product no longer serves. The two retention tests already
passed; `store-test-port-b.md` records their port.

Results are from a Claude cloud sandbox (x86-64 Linux). They have not run on the
owner's Mac or the ARM VM.

## Product fault found and fixed

`Store::admit_provider_reconciliation` refused every status check with
`unsupported-connector-operation`. It looked for the connector's manifest in
the SQL table `connector_manifests`, but with a Session owner mounted
`register_connector_manifest` records the manifest in the owner's journal. Only
a manifest left in SQL by a prior installation was found. So
`Worker::reconcile` in `connect-server/src/providers.rs`, which registers the
manifest and then asks for admission, could not learn the outcome of an
uncertain send. The check now reads the owner's index, as `require_operation`
already did. Four of the tests below fail without the fix.

By reading, only server tests call `Worker::reconcile`; no other server code
does. Those server tests were not run here.

## Decisions

"Ported" keeps the behaviour under test. Every changed expectation is listed.

| Test | Decision | Changed setup or expectation |
| --- | --- | --- |
| `provider_dispatch::tests::current_source_changes_between_claim_and_dispatch_deny_without_admission` | ported | The job's state is read from the owner. The refusal now names which change was admitted. |
| `provider_dispatch::tests::dispatch_deadline_is_bounded_by_the_original_credential_expiry` | ported | The sender uses a real two-second credential instead of an edited SQL row. |
| `provider_dispatch::tests::recovery_distinguishes_unadmitted_local_claims_from_possible_effects_and_restored_pending` | ported, expectation changed | Recovery of a restored copy returns 0, not 1: it settles only claimed jobs. The queued job stays `pending` until the copy tries to claim it. That claim returns nothing and leaves it `uncertain` and never admitted. The end state is as before. |
| `provider_dispatch::tests::admitted_custody_and_queued_route_order_survive_backup_without_a_second_creation` | ported, expectation changed | Recovery returns 1, not 2, for the same reason. The second job now waits as `pending` behind the uncertain first one. The test then settles the first and checks that the copy still cannot send the second. "One admitted" is now checked per job. |
| `provider_dispatch::tests::restored_provider_recovery_drains_1030_conversations_in_bounded_exact_batches` | ported | Only jobs a prior installation left in SQL use these batches, so all 1,030 are written before the owner is mounted. Before, one came from a live send. Expectations unchanged. |
| `provider_dispatch::tests::context_revalidation_is_watermark_bounded_and_does_not_export_changed_session_metadata` | split | The message half stays, and now also checks the selected text. The Session half moved to `connect-service`, because only the Session owner there writes Session facts: `session_runtime::ending::tests::session_history::a_claimed_provider_request_keeps_the_session_state_it_selected`. It also checks that the next claim does select the end. |
| `provider_reconciliation::tests::reconciliation_is_read_only_exact_current_and_cannot_be_forwarded_into_creation` | product fault fixed | Test unchanged. |
| `provider_reconciliation::tests::status_custody_blocks_actual_source_retirement_until_transport_releases_it` | product fault fixed | Test unchanged. |
| `provider_reconciliation::tests::status_transport_retains_retired_runtime_kernel_ownership_until_cleanup` | product fault fixed | Added: retiring the owner cancels `ended()`, the wake that replaced polling. |
| `provider_reconciliation::tests::status_deadline_uses_original_source_credential_expiry_without_changing_the_attempt` | product fault fixed, ported | The sender uses a real three-second credential. |
| `transitions::provider_sessions::tests::fresh_provider_dispatch_caps_original_attempt_by_shortened_current_credential` | ported | The mounted grant's expiry is moved by the test-support fixture, because no command moves one. |
| `events::tests::runtime_history_retention_prunes_with_conversation_reader_held` | already ported | Added: the time each sweep returns for the next one. |
| `events::tests::runtime_history_retention_reuses_pages_across_one_hour_boundaries` | already ported | Unchanged. |

`provider_dispatch::tests::retired_worker_keeps_pending_authority_until_last_transport_clone_and_does_not_adopt`
already passed. It now also checks that retiring the worker cancels `ended()`.

## What makes each test fail

Each row is one break, switched on in a scratch build. With all breaks off, the
same binary passes.

| Test | Break |
| --- | --- |
| `current_source_changes...` | Dispatch admitted despite a revoked credential, a disabled route or a removed member (three breaks, each named by its own message); a rejected claim recorded as `uncertain`. |
| `dispatch_deadline...` | The sender's expiry left out of the deadline. |
| `recovery_distinguishes...` | Recovery treats an admitted claim as never sent, or an unadmitted one as possibly sent; a claim ignores that the job came from another installation. |
| `admitted_custody...` | A claim ignores the other installation, the unresolved first send, or the send in progress on the route. |
| `restored_provider_recovery...` | The 64-conversation limit removed; the file identity ignored; read authority taken instead of write. |
| `context_revalidation...` | The selection is rebuilt without its watermark. |
| `reconciliation_is_read_only...` | The permit allows an effect; the connector name is not compared. |
| `status_custody...` | The identity scopes are not held, so the revoke succeeds. |
| `status_deadline...` | The sender's expiry left out of the deadline. |
| `status_transport...` | The retired owner still counts as current; the permit does not hold the owner; retiring does not cancel `ended()`. |
| `fresh_provider_dispatch_caps...` | The original expiry is kept. |
| `runtime_history_retention_prunes...` | Rows a task needs are not protected; the scan position is not saved; the cutoff is off by a second; a full page asks for no next sweep; the next sweep ignores the minimum age. |
| `runtime_history_retention_reuses...` | The cutoff is off by a second. |
| `retired_worker_keeps...` | Retiring the worker does not cancel `ended()`. |
| `a_claimed_provider_request_keeps...` (`connect-service`) | The selection is rebuilt without its watermark, so the later end is read and the unchanged request is refused. |

Not proved by a break: the last refusal in `status_custody...` (`unauthorized`
after the revoke), and in `runtime_history_retention_reuses...` the refusal
while a reader is open and the page-reuse bound.

## Later changes: how an uncertain switch ends

The rules are in `connect-operations.md`, `native-handoff.md` and
`native-consultation.md`. These Store tests cover them, all under
`connection_control::tests`.

| Tests | What they hold |
| --- | --- |
| `open_movements` | A cancelled or expired handoff, consultation or return waits for its switch and finishes on the exact report. With nobody left to report, or after a restart, it ends `unknown`, and a late result changes nothing. A handoff, consultation or return that changed nothing ends `failed`; a refused return leaves the consultation private and another may follow. |
| `private_provider::released_claims` | An unknown consultation gives the Session back once the exact provider it holds has reported its end, and never for another record. |
| `consultation_attempts::refused` | A refused consultation ends `failed`, or `cancelled` when that was requested, and the caller is heard again. An interrupted report is finished by the next reader. A begin that gave its caller an error ends as unchanged. Once a caller got the attempt, only that attempt can say so, also after it is lost. |

Changed expectation: a movement that was refused, or never entered the media
engine, was `unknown` and is now `failed`.

## Server tests

`connector_contribution` could not run: it used the JSON line client, which no
longer reaches these operations. It now asks the running server's Store directly,
with the same credentials. What the provider receives, what is sent again after a
restart, and what is refused are checked as before. It no longer proves how these
operations look to a client over the wire: request and reply encoding, transport
authorization and error codes. The records in `docs/evidence/gate-5` and `gate-6`
that name this file describe an earlier version of it.

`connector_prism_stock` still uses the public SDK. One expectation changed: a held
back delivery is an ordinary `pending` job, no longer `blocked`.

`behaviour_private_consultation::private_switch_faults` makes the media engine
refuse a switch, stop inside it, or lose its answer, on a running server with
three people who speak. A handoff that stops half way ends the call; a consultation
or a return that does so leaves the call to be ended by its people. The faults exist only with `test-support`. A stopping
server still reports the one result it could not save.

`gate6_canonical_transitions` wrote devices, connections and participants into
tables that no longer hold a call, so none of its five tests could start. They now
run on a real two-party call with audio, a consulted person who accepted, and one
more device of the agent that gives every request twice: over the signed protocol
and over HTTP with the same credential. The five names are kept; two tests were
added. Nothing reads a table: what an operation is comes from its status on both
transports (which must agree), and from the Store's own answer to its owner for the
expiry.

| Test | What it requires |
| --- | --- |
| `canonical_http_transition_commands_…` | A consultation and a device move admitted over HTTP are the same operation over the signed protocol. A status read under another Session is forbidden. A cancel ends both as `cancelled`, the original request then answers with that end, and the call's revision has not moved. |
| `signed_consult_handoff_replace_…` | The same, admitted over the signed protocol. A replay with another revision is a `conflict` on both. The expiry of the consultation is unchanged by replay and cancel. The call can be moved again afterwards. |
| `an_unprepared_handoff_…` (new) | A handoff to a connection nobody prepared is `forbidden` on both, and leaves nothing to read, cancel or replay. |
| `a_signed_handoff_of_a_consulted_call_…` (new) | A handoff after a real private consultation, asked over the signed protocol, is the same operation over HTTP; both read the same `completed` record; a changed replay conflicts and a late cancel changes nothing. The caller hears the new speaker. |
| `http_first_transition_retains_original_expiry_…` | The expiry lies inside the allowed time and never changes. The receipt survives the consulted person's removal and is read by another full credential of the owner. A credential whose policy no longer reaches the other people is `forbidden` for the replay, the status and a new request. |
| `signed_transition_invalid_resource_…` | An unknown Session and a missing permission are `forbidden`, a device move without a connection is `invalid-request`, on both transports. None of the three names can be read afterwards, and each still admits a new request, which a recorded name would refuse. The three refusals on both transports leave the number of rows in `durable_journal_facts`, `durable_journal_deliveries`, `journal` and `operations` unchanged (the one place this file counts rows); an admission changes it. |
| `signed_and_http_transition_extensions_…` | Unknown fields are part of the request: reordered, removed or absent they are a `conflict` on both; one that stands in for a known field is `invalid-request`; the operation is unchanged and the exact original still answers. |
| `a_caller_with_rights_is_told_of_stale_state_…` (new) | Whether a caller may give a command is decided before the state of the call is told. A caller without the right is `forbidden` on both transports, also with a stale revision. A caller with it gets `conflict` for a consultation that already waits on both, and for a stale revision over HTTP; the signed protocol compares the revision at admission, where every refusal is `forbidden`. |

Changed expectations, each because the old one described rows that no longer
exist:

- A handoff or a device move toward something unprepared was admitted and then
  ended `failed` with a problem. It is now refused at once and records nothing.
  The pending device move in these tests goes to a provisioned second device
  that has not offered yet.
- The lost policy was made by rewriting the credential's recipients in its
  table. It is now a second credential of the same owner, issued with only the
  owner as recipient.
- The missing permission was made the same way and is now a credential issued
  without the transition rights.
- `operation.reconcile` with `record_transition_evidence`, and
  `claim_transition`, are not exercised any more: on a real call the Store
  answers both `forbidden` to the owner, and the evidence also to the
  administrator. `record_transition_evidence` refuses every native consultation, return,
  handoff and device move by its kind.
- Row counts of `operations`, `operation_effects`, `journal` and `connections`
  became the checks named in the table. That a refusal appends nothing to the
  journal is no longer shown here.
