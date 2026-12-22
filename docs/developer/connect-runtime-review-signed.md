# Signed operations, projections and termination

December 22, 2026 · Review by `independent_sdk118` · Local macOS ARM64 worktree based on `ef29bdcfe`

[Master contracts](connect-contract-master.html#transactions) · [Top-down index](connect-top-down-validation.html) · [Assignments](connect-runtime-workstreams.json) · [Tracker](session-runtime-migration-status.html#workstreams) · [Journal review](connect-runtime-review-journal.md)

I traced 10 transactions across 35 assignments. There are 34 distinct registered checks because RT-4 and RT-8 share [RTEST-511](validation/proof.html#RTEST-511). At review time the master showed 19 passed and 15 unrun. The tables distinguish registered results from earlier positive observations. Batch names identify local runs, with one row per group of related selectors. A positive selector in a mixed run counts only for that selector. The [receipt verifier](../../scripts/runtime_validation_receipts.py) determines whether the evidence still applies after edits.

## Operation decisions

The [SDK specification](../../contracts/sdk-gate-6-api.json) declares [SDK-022](validation/sdk.html#SDK-022) status, [SDK-023](validation/sdk.html#SDK-023) cancellation and [SDK-024](validation/sdk.html#SDK-024) reconciliation. I checked their [Rust](../../crates/connect-client/src/sdk/decisions.rs), [Python](../../sdk/python/connect_sdk/client.py), [Node](../../sdk/typescript/src/node_sdk.ts) and [browser](../../sdk/typescript/src/browser_sdk.ts) bindings. A decision carries its own mutation ID, identifies its original target and preserves the target scope. Status identifies the operation being read. Calling a binding does not establish qualification of any SDK profile.

The [operation contract](../../contracts/connect-operations.md) governs signed retry, allowed transitions, shared receipts and notices. [CO-R033](validation/model.html#CO-R033), [CO-R034](validation/model.html#CO-R034) and [CO-R035](validation/model.html#CO-R035) separate the original, its external effect and any later settlement. The [YAML rules](../../orchestration/connect.yaml) distinguish cancellation before submission, cancellation after possible submission, confirmed abort and uncertainty.

| Boundary | Source review and counter-evidence |
|---|---|
| Signed claim and projection | [Session decision admission](../../crates/connect-store/src/session_admission/access.rs) compares the original actor, claim and Session scope. [HTTP access](../../crates/connect-service/src/canonical_sessions.rs) checks current access to the target before disclosing a conflict. A settled Session has no outstanding action to cancel or reconcile. Joint 139 passed the current-access and withdrawn-decision cases. |
| Disposition | The [typed cancellation selector](../../crates/connect-store/src/runtime_membership/topology/attempts/control.rs) distinguishes an unsubmitted effect from an uncertain submission. [Store actions](../../crates/connect-store/src/transitions/actions.rs) verify exact replay intent and reject a decision as a decision target. A terminal result can be linked using attributed evidence. Neither an arbitrary verdict nor an unrelated witness proves an effect. |
| Original and recovery | [Canonical routing](../../crates/connect-service/src/canonical_operations.rs) resolves the current owner. [Replacement decisions](../../crates/connect-service/src/session_runtime/replace/decisions.rs) resolve a decision through the original and restrict replay to the matching identity. Joint 139 passed the crossed identity, duplicate delivery, foreign scope, busy retry and public SDK original-ID cases. A matching denial must remain a denial. |
| Durable boundary | [JRN-045](validation/storage.html#JRN-045) links existing evidence in one append. [JRN-046](validation/storage.html#JRN-046) permits an independent checkpoint for a newly issued external action. The [journal](../../crates/connect-durable/src/session_journal.rs) writes a fact batch and at most one addressed delivery batch per append. A live SQL compatibility path in a standalone fixture cannot qualify the mounted path. |

### Captured Store transactions

These are individual samples from focus 146b, covering one decision against one target. VM steps count SQLite instructions. They do not count Sessions, SQL statements or Rust instructions. These samples included zero data reads and zero trigger invocations. Transaction control is shown separately. They do not measure a network round trip, a provider call or the population of a carrier installation.

| Operation | Control statements | Fact inserts | Delivery inserts | VM steps | Elapsed |
|---|---:|---:|---:|---:|---:|
| Cancellation before submission | 2 | 1 | 1 | 168 | 11.697 ms |
| Private evidence on a terminal result | 2 | 1 | 0 | 142 | 1.066 ms |
| Confirmed terminal failure | 2 | 1 | 1 | 168 | 0.988 ms |
| Exact replay, per observation | 2 | 0 | 0 | 8 | 0.442–0.598 ms |

The corresponding pair of status reads used four control statements and 16 VM steps. The denied decision used no statements. The full focus run also had three failures outside these measured decisions.

## [RT-4](connect-runtime-workstreams.html#RT-4) · Durable journal

**Partial.** I accept the measured decisions and the registered Store results for their exercised scope. The file tests establish rule selection and capacity. They do not demonstrate a crash between staging file bytes and committing a range. Provider and assistant recoveries require their own installed-service evidence.

| Transactions and checks | Evidence |
|---|---|
| [TX-015](validation/storage.html#TX-015) · [RTEST-511](validation/proof.html#RTEST-511), [RTEST-1075](validation/proof.html#RTEST-1075) | Joint 122 separated reading history from marking a receipt. Joint 139 applied current preference and membership epoch. Both need current receipts. |
| [TX-016](validation/storage.html#TX-016), [TX-017](validation/storage.html#TX-017) · [RTEST-806](validation/proof.html#RTEST-806), [RTEST-807](validation/proof.html#RTEST-807) | Store 147 passed [file reservation and generation checks](../../crates/connect-store/src/artifacts/rules.rs). Frozen recipients, capacity, current authority and the correct applied witness are required. |
| [TX-018](validation/storage.html#TX-018) · [RTEST-001](validation/proof.html#RTEST-001), [RTEST-002](validation/proof.html#RTEST-002), [RTEST-155](validation/proof.html#RTEST-155) | Store 143 and focus 146b passed [immutable replay](../../crates/connect-store/tests/decision_journal.rs) and [linked decisions across recovery](../../crates/connect-store/src/transitions/tests/decision_journal.rs). |
| [RTEST-152](validation/proof.html#RTEST-152), [RTEST-410](validation/proof.html#RTEST-410) | Joint 139 reused the HTTP fence for an empty Core and needs a current receipt. Store 143 bounded decision depth and rejected cycles. |
| [TX-025](validation/storage.html#TX-025), [TX-027](validation/storage.html#TX-027) · [RTEST-044](validation/proof.html#RTEST-044), [RTEST-383](validation/proof.html#RTEST-383), [RTEST-1395](validation/proof.html#RTEST-1395) | Store 143 rejected colliding IDs in both directions after restart and released a captured frame on a full queue. Joint 139 passed [late failure rollback and ordered recovery](../../crates/connect-service/src/session_runtime/replace_recovery_batch_tests.rs). The last check needs a current receipt. |

## [RT-8](connect-runtime-workstreams.html#RT-8) · Status and selective views

**Partial.** The [operation witness](../../crates/connect-store/src/peer_authority/credential_witness/operation.rs) binds the delivering credential and reacquires current scope. [Session interests](../../crates/connect-service/src/canonical_session_lifecycle/interests.rs) preserve progress on a shared revision. An operation wake permits an authorized lookup. It cannot grant access to the target. A mounted status lookup with no data SQL is a different measurement from fetching a page of historical records.

| Transactions and checks | Evidence |
|---|---|
| [TX-015](validation/storage.html#TX-015), [TX-018](validation/storage.html#TX-018), [TX-020](validation/storage.html#TX-020) · [RTEST-177](validation/proof.html#RTEST-177), [RTEST-255](validation/proof.html#RTEST-255), [RTEST-511](validation/proof.html#RTEST-511) | Store 143 passed the real status page. Joint 139 passed [recovered and live owner lookup](../../crates/connect-service/src/session_runtime/offer_journal/tests/dispatch.rs). That check and the history case from Joint 122 need current receipts. |
| [TX-021](validation/storage.html#TX-021) · [RTEST-191](validation/proof.html#RTEST-191), [RTEST-202](validation/proof.html#RTEST-202), [RTEST-203](validation/proof.html#RTEST-203), [RTEST-204](validation/proof.html#RTEST-204) | Store 143 read one prefix and derived one key for the cursors. New sources require another admission on the original cursor. A departed source stays fenced. A delegated page projects only its authorized binding. |
| [RTEST-208](validation/proof.html#RTEST-208), [RTEST-214](validation/proof.html#RTEST-214), [RTEST-215](validation/proof.html#RTEST-215), [RTEST-216](validation/proof.html#RTEST-216) | Store 143 passed the [signed snapshot and resync cases](../../crates/connect-store/src/peer_authority/tests.rs). One captured view preserves each credential's current checks. A changed resync cannot advance the cursor. |
| [TX-022](validation/storage.html#TX-022) · [RTEST-260](validation/proof.html#RTEST-260), [RTEST-261](validation/proof.html#RTEST-261) | Store 143 required explicit resubmission for a new source and resumed only under the delivering credential's lease. End-to-end SDK idle, lost-wake and reconnect behavior requires separate proof. |

## [RT-10](connect-runtime-workstreams.html#RT-10) · Session and connection end

**Partial.** I found no source-level discrepancy in the examined normal end paths. All ten assigned checks require current receipts. I accept the earlier observed controller and recovery behavior within the recorded batches. [TX-004](validation/storage.html#TX-004) and [TX-027](validation/storage.html#TX-027) stay open for acceptance.

[Session.end](validation/sdk.html#SDK-015) follows [YAML-091](validation/rules.html#YAML-091). The [reservation](../../crates/connect-session-runtime/src/membership/lifecycle/staging/media.rs) binds issuer, deadline, model authorization, live revision and proposal. The [host](../../crates/connect-service/src/session_runtime/membership_journal/host.rs) captures both admitted attachments and Core holders while new devices are excluded. [Issue and settlement](../../crates/connect-service/src/session_runtime/membership_journal/end_attempt.rs) bind current authority at commit, the exact attempt, release class and frozen departures. The host joins the physical end, release and initializers. Identity and generation must still match before confirmation.

[Connection.end](validation/sdk.html#SDK-019) follows [YAML-094](validation/rules.html#YAML-094). [Signed control](../../crates/connect-service/src/session_runtime/offer_journal/control.rs) verifies the original command and parent, retired state, connection, endpoint, participant, membership epoch, next generation, revision and predecessor. The [native worker](../../crates/connect-service/src/canonical_native/worker.rs) retains the physical result through release. The [receipt verifier](../../crates/connect-service/src/session_runtime/offer_journal/control/witness.rs) requires affirmative completion for the right connection.

[Local release](validation/storage.html#JRN-007), [independent adapter release](validation/storage.html#JRN-008) and [addressed admission](validation/storage.html#JRN-009) have distinct checkpoint needs. After an uncertain issue, recovery can settle the old local Core incarnation. External legs require positive absence evidence for each original holder. The [recovery rules](validation/storage.html#JRN-063) distinguish cold reads, [bounded proved repairs](validation/storage.html#JRN-064) and [addressed outcomes](validation/storage.html#JRN-065). Replaying the authenticated settlement retains its original audience. A withdrawn recipient still loses current disclosure.

| Assigned checks | Evidence |
|---|---|
| [RTEST-470](validation/proof.html#RTEST-470), [RTEST-471](validation/proof.html#RTEST-471), [RTEST-772](validation/proof.html#RTEST-772) | Joint 139 passed all nine [physical end tests](../../crates/connect-service/src/session_runtime/membership_journal/tests/end_attempt.rs), including unjoined issue, swapped audience, duplicate proof and a single local recovery without dispatch. Also covered withdrawal before issue, withdrawal after issue, late device attachment, tampered release class and missing or confirmed external absence. |
| [RTEST-1240](validation/proof.html#RTEST-1240), [RTEST-1246](validation/proof.html#RTEST-1246) | Joint 139 retained the original failure after a cancelled [ingress wait](../../crates/connect-server/src/media_ingress.rs) and after losing the socket on a busy [lifecycle drain](../../crates/connect-server/src/media_lifecycle/bindings.rs). |
| [RTEST-831](validation/proof.html#RTEST-831), [RTEST-832](validation/proof.html#RTEST-832) | Joint 122 recovered the [same signed receipt and event](../../crates/connect-server/tests/behaviour/session_end/restart.rs). A [participant race](../../crates/connect-server/tests/behaviour/session_end/rights.rs) committed one end and restricted subsequent disclosure. |
| [RTEST-835](validation/proof.html#RTEST-835), [RTEST-836](validation/proof.html#RTEST-836), [RTEST-839](validation/proof.html#RTEST-839) | Joint 122 preserved [current member fanout](../../crates/connect-server/tests/behaviour/session_end/withdrawn.rs), excluded the re-admitted appearance and [refused the withdrawn guest after recovery](../../crates/connect-server/tests/behaviour/session_end/interrupted.rs). |

Joint 139 additionally passed end waking a dormant data wait. The separate End 143 run passed all seven [signed control tests](../../crates/connect-service/src/session_runtime/offer_journal/tests/controls.rs). Coverage includes busy cancellation without signalling, exact command and generation, rejected precommit substitution, partial codec answers and restart without redispatch. Two new cases passed for cancellation on both sides of dispatch and a stale revision without false retirement. Both require registration outside the ten assigned checks.

## Changes requiring another reviewer

I contributed to the signed SIP, retained programme and browser progress paths. My own review cannot accept these edits. [SDK-018](validation/sdk.html#SDK-018), [C022-011](validation/contracts.html#C022-011), [C022-019](validation/contracts.html#C022-019) and [CO-R043-P](validation/proof.html#CO-R043-P) require physical movement evidence and continuing protection of the permitted incumbent until confirmed takeover or the contracted cutoff. [Credential staging](../../crates/connect-service/src/canonical_media/owner_program/credential.rs) cannot itself authorize packets. The [independent SIP route](../../crates/connect-service/src/canonical_media/sip_installed/retained.rs) must reject a revoked candidate, expired authority, the wrong port and an unrelated listener. The [signed exercise](../../crates/connect-server/tests/support/canonical_native_connections/consultation/groups/replacement/telephone/initial/native_cut.rs) must retain real media, including after withdrawal of the other listener. The browser handoff requires actual decoded media. A progress notification only prompts the next authorized observation.
