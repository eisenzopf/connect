# Connect • Top-down validation plan

[Runtime and journal edit plan](connect-runtime-edit-plan.html) · **December 21, 2026 · Approved design and implementation checkpoints.** [Master validation index](connect-top-down-validation.html) · [Start with the 21 actions](connect-contract-master.html#actions) · [SDK transactions by method](#sdk-transactions) · [Interactive SDK routes](connect-contract-master.html#sdk) · [27 transaction groups](connect-contract-master.html#checkpoints) · [53 tracked findings](connect-contract-master.html#gaps) · [Checkpoint CSV](connect-journal-checkpoints.csv)

The six [VoIP 3 scopes](connect-voip3-uctp-design.html#verbs) and 21 actions are unchanged. The approved [production runtime](connect-voip3-uctp-design.html#VC-D05) owns live state in Rust. The ephemeral test profile has no restart guarantee. The [operations contract](../../contracts/connect-operations.md#L184), [YAML v3](../../orchestration/connect.yaml) and [SDK revision 7](../../contracts/sdk-gate-6-api.json#L69) now carry the decisions below.

**Current verification.** All 28 SDK methods have Rust, Node, browser and Python source links. The 225 review stages link 1,187 source sites. The 265 chart rows include 246 current selectors and 19 historical rules. 53 of 53 findings have source corrections. 0 await source changes. 28 batch items await sign-off, including 5 P1s. Read the [current results](connect-runtime-edit-plan.html#active-batch) and [earlier service results](#service-verification) before treating any implementation as qualified. Production work still includes explicit close with active children, signed event replay through restart and removing live SQL dependencies.

**Storage target.** Rust owns live state, grants, capacity, indexes, receipts and in-flight work. SQLite persists one immutable fact batch and, only for addressed events, one batch of recipient rows. No additional writes to domain, operation, outcome, effect, quota or lookup tables. Recovery and history may read the journal. Protected bytes and secrets have their own custody and IO costs. A direct reply alone does not require a delivery row.

**Review order.** Work from the public promise to the contract, YAML v3, server and SDK. Each finding below appears at its earliest review point. Resolve that decision before accepting changes downstream. A reference is evidence of scope. Qualification requires the selected rule, actual handler, durable facts, reconstructed state and observed client behavior on the same case.

## Pairing and handoff · December 21

[Contact pairing](../../contracts/contact-pairing-v1.md) is linked to [TX-026](connect-runtime-contract-audit.html#admin) for commands and [TX-020](connect-runtime-contract-audit.html#read) for state. On the Mac, a start, completion and revocation each used one private journal INSERT, two transaction controls and no triggers. A retry and completed replay wrote no data. Both paired and revoked lookups ran entirely in Rust. Logs contain statement counts and elapsed time, with the challenge excluded from saved receipts.

A conversation-scope handoff commits both role defaults in the same movement append. The new roster must match the Session, both epochs and the expected revision. A committed observer can resume only on successful settlement of the writer that suspended it. The [RT-7 workstream](connect-runtime-workstreams.html#RT-7) separates the Store evidence from signed end-to-end verification.

### Confirmed device handoff

The [replacement contract](../../contracts/connectors/profile-v2.md) and [device rules](../../contracts/device-replacement.md) require continuous authorized incumbent service until the replacement proves duplex media and the original cut is published. In [YAML v3](../../orchestration/connect.yaml), `ORCH-REPLACE/request-publish` emits the compare operation. The [Rust owner](../../crates/connect-session-runtime/src/session/cut.rs) keeps the old route current while the result is pending. The [route test](../../crates/connect-session-runtime/tests/routes.rs) observes the candidate only in the pending table. A refused or cancelled attempt leaves the authorized old path in service. Loss of its own authority stops that path immediately.

[TX-009](validation/storage.html#TX-009) and [TX-011](validation/storage.html#TX-011) have distinct checks. [RTEST-096](validation/proof.html#RTEST-096) measures a device switch using [decoded frames](../../crates/connect-server/tests/behaviour/replace_audio_probe/track.rs). On the Mac, run 118 produced the following elapsed times from the same media clock. Each trial required a maximum gap of 100 ms and fresh successor audio after the terminal result.

| Signer | Readiness acknowledgement | Last old receive | First public successor receive | Transition gap | Successor frames after completion |
| --- | ---: | ---: | ---: | ---: | ---: |
| EdDSA | 333.091 ms | 341.191 ms | 381.287 ms | 40.096 ms | 60 |
| ES256 | 302.418 ms | 320.470 ms | 361.356 ms | 40.887 ms | 60 |

[RTEST-097](validation/proof.html#RTEST-097), [RTEST-098](validation/proof.html#RTEST-098) and [RTEST-301](validation/proof.html#RTEST-301) passed preparation and revocation checks in the same native run. These figures describe local trials. They do not establish a carrier percentile or qualify Firefox and SIP.

The signed [CO-R038 journey](../../crates/connect-installation-conformance/tests/orchestration_qualification/conversation_journey.rs) moves a newly promoted speaker after the observer leaves. It requires more than ten distinct decoded old-route frames each way during 500 ms of private preparation. Both participants keep sending through the signed readiness reply and SDK selection. It verifies the retired, retained and new connection IDs, ends the Session and follows the recipient’s history cursor in order. The [four normal-build checks](connect-runtime-workstreams.html#supplemental) passed. A deliberate missing first Message reached the final comparison with only `journey-m2` and failed there. Its separate local log digest is `975345090f0ccf34ac579b7b7a2396d32afbe0a4d599d80dec510fa9be38b60f`.

## Installed movement and recovery · December 21

The [contract master](connect-contract-master.html) and [active batch](connect-runtime-edit-plan.html#active-batch) link the current implementation to each finding. Use [JRN-066](validation/storage.html#JRN-066) for a signed device switch and [JRN-067](validation/storage.html#JRN-067) for a telephone transfer. Both preserve the previous route until the new route confirms duplex media. A subsequent drain, hangup or retirement has its own boundary.

| One successful path | Appends | Fact INSERTs | Delivery INSERTs | Recovery obligation |
| --- | ---: | ---: | ---: | --- |
| Native or WebRTC device through movement settlement | 9 | 9 | 1 | Recover each issued effect, the selected target, the exact retired predecessor and the advanced Session revision. |
| Telephone transfer through movement settlement | 4 | 4 | 1 | Preserve the SIP dial and device cut as separate attempts. Settle both in one addressed batch. |

The [movement fold](../../crates/connect-durable/src/movement_ledger/fold.rs) replays facts in order. The [telephone reducer](../../crates/connect-durable/src/movement_ledger/telephone.rs) binds the SIP dialog and the device attempt. The [Session projection](../../crates/connect-service/src/session_runtime/membership_journal/replacement.rs) restores the committed change before reconnect workers start. A deferred lifecycle observation resumes at its required topology revision. A pending or uncertain effect cannot establish a successful switch. The counts above describe the path design. [Whole-command observations](connect-runtime-edit-plan.html#current-server-sql) include separate work after movement settlement.

### HTTP error alignment · ALIGN-037

[ALIGN-037](connect-runtime-batch-reviews.html#ALIGN-037) passed its original named tests while the generated application HTTP error schema still omitted three status codes. The [Rust codec](../../crates/connect-protocol/src/canonical_http.rs) is the source for these responses. The [application reference](../../contracts/openapi-application-http.json) now uses the same problem schema as the [canonical reference](../../contracts/openapi-canonical-http.json).

| Status | Category | Example reason |
| --- | --- | --- |
| [500](validation/contracts.html#C124-2970) | [internal](validation/contracts.html#C124-2988) | internal_error |
| [502](validation/contracts.html#C124-2983) | [provider](validation/contracts.html#C124-2987) | upstream_failed |
| [504](validation/contracts.html#C124-2985) | [timeout](validation/contracts.html#C124-2986) | deadline_exceeded |

The master checker now compares the two schemas, checks the generation inputs against source files and reconstructs the endpoint inventory. Its negative controls remove a status, a category and each set of input digests. The source inventory found references for all 29 explicit HTTP methods at 28 declarations. The schema runner passed 586 checks across 69 dispatch cases and 237 schemas. Neither check qualifies external endpoints.

### What the current checks cover

The [master validation index](connect-top-down-validation.html) connects the [28 findings](connect-runtime-edit-plan.html#active-batch) to 1,053 distinct regression references. The 2,581 finding-to-test links include shared checks. The counts below are named references in that batch. Full component invocations exercise additional cases.

| Area | Distinct references |
| --- | ---: |
| Store | 489 |
| Service | 257 |
| Server | 141 |
| Rust client | 45 |
| Durable | 31 |
| Session runtime | 18 |
| Installation conformance | 7 |
| Orchestration | 2 |
| Node and browser | 56 |
| Python | 7 |

- The [admission test](../../crates/connect-durable/tests/movement_ledger.rs) rejects a source-less mounted replacement both with and without a Session key. A valid request can reuse the original afterward.
- The [lifecycle tests](../../crates/connect-service/src/session_runtime/membership_journal/delivery/lifecycle/receipt/tests/native.rs) compare an earlier committed Ready receipt folded after a cut with the journal order. Only the matching predecessor and membership epoch retire. This test controls callback order directly.
- The [telephone restart](../../crates/connect-server/tests/behaviour/telephone.rs) restored the advanced topology revision and a completed result in 12 consecutive repeats. All six inspected files contained Admit, Dial, Issue, DialAnswer and Finish in order. The last two facts share one terminal append. The old operation, outcome and external-effect tables had zero rows.
- The [recovery fixture](../../crates/connect-service/src/session_runtime/replace_recovery_batch_tests.rs) forced the final batch to fail, confirmed rollback and retried 129 close-outs. The retry took two data statements, two transaction controls and 15,778 SQLite VM steps. The [malformed-result](../../crates/connect-service/src/session_runtime/durable_result_tests.rs) and [unscoped-operation](../../crates/connect-service/src/session_runtime/durable_journal_payload_tests.rs) fixtures close the raw writer and install a history reader. They retain the Store identity directory and require a valid, complete cursor page.
- The [public](../../crates/connect-server/tests/behaviour/replacement_stop.rs) and [private](../../crates/connect-server/tests/support/canonical_native_connections/consultation/groups/replacement/activation/private_continuation/publication_retirement.rs) revocation checks wait for publication only when a read reports transient authority unavailability. They retain the original deadline, cursor and generation assertions.

For repeatable local checks, run `python3 scripts/check-runtime-edit-plan.py --batch CHANGE-52 CHANGE-56` to generate the grouped selections for those two changes. The [change manifest](connect-runtime-change-review.json) retains the reviewed sources, test identities and result digests. The [review register](connect-runtime-batch-reviews.html) records independent judgments for each finding.

Four of five optional measurements now have results. The Mac ran the 100,000 background Session comparison and the release-mode [writer and page probes](../../crates/connect-durable/tests/pages.rs). At 1, 2, 16 and 256 recipients the journal used two data statements per fact, respectively 69, 92, 330 and 4,410 VM steps, and 3.216, 3.274, 4.005 and 7.660 pages written per fact. Fan-out still affects the second INSERT. In the [10,000-pair measurement](../../crates/connect-durable/tests/wall_time.rs), sequential submission took 6,458 ms and grouped submission took 323 ms. The grouped acknowledgement p99 reached 85,686 µs during concurrent compilation. Treat those timings as a loaded-host sample. The ten-million-row cold operation lookup remains outstanding. See the [checked log fingerprints](connect-runtime-supplemental.json).

The strict master reports 27 transaction groups and 12 wire claims with open evidence. All 126 orchestration selectors resolve. The 12 historical causal pairs still lack independent acceptance. The [migration tracker](session-runtime-migration-status.html#workstreams) retains the separate rollout requirements.

## Previous implementation evidence through 05d46ee87

All 28 items have code available for review. The [combined results](connect-runtime-edit-plan.html#combined-review) cover the previous checkpoint through 05d46ee87. The active batch distinguishes outstanding implementation work from behavioral verification. The source counts above do not qualify transports. The [remaining writers](connect-runtime-edit-plan.html#remaining-sql) prevent a journal-only sign-off. Review [the original cases and their replacement fixtures](connect-runtime-edit-plan.html#fixture-ports) before accepting the migrated tests.

For final sign-off, record the result on each [batch item](connect-runtime-active-batch.json). Set `coding` to `Verified`, clear `next` and add `verification` with the two independent non-author names in `reviewers` and repository paths under `docs/` in `evidence`. Reviewers check that the linked observations cover the normal route, counterexamples and recovery. For ALIGN-035 include the transport exercise for each bound envelope alongside the schema and transaction checks. The [tracker verifier](../../scripts/check-runtime-edit-plan.py) checks the record and named regressions. Reviewers determine whether the behavior meets the contracts. The [review baseline](connect-action-expectations.json) pins the sorted regression IDs for each finding so an unrelated pass cannot replace a required check.

The [master index](connect-top-down-validation.html) links the [transaction map](session-runtime-transactions.html), protocol, YAML and implementation. The [verification guide](connect-orchestration-verification-guide.md) describes evidence requirements.

The [active batch](connect-runtime-edit-plan.html#active-batch) lists all 28 changes and links each regression to its result. [Writer ownership](connect-writer-inventory.html) identifies the SQL that remains. Source review and product qualification have separate status.

The complete Store unit-test target compiles with the migrated fixtures. The Mac selection passed 281 Store unit checks with 2,208 others filtered out and all 11 selected integration checks. For [one controlled WebRTC connection](connect-runtime-edit-plan.html#native-phase-cost) in one Session, five successful phases executed 128 reads, 10 transaction controls and 10 journal inserts. The same calls recorded 25,664 SQLite progress callbacks at a one-instruction interval, zero trigger calls and 89.163 ms in total. The sum excludes a rollback, replay and revocation probe. Rust client passed 452 checks, protocol 92 and the Rust SDK contract two. Node and browser fixtures passed 417 checks and Python passed 94. The durable suite passed 237 with four ignored and Session runtime passed 372 with one ignored. The generated HTTP reference matches 69 dispatch routes and 237 schemas across 586 checks. These local selections carry no provider or matrix qualification.

The transaction checker compiles the parent bindings from the Store bootstrap at schema 162. All 18 retired Session tables are absent. The checked journal tables have no triggers. Both addressed readers and four provisioning queries compile. The two INSERT templates bound data writes per append. Use the [command traces](connect-runtime-edit-plan.html#combined-review) to assess reads, additional checkpoints, SQLite VM work and time for a whole operation.

Earlier combined runs found a missing catalog seed, stale SIP and signing-key fixtures, an assistant device lookup that bypassed the installed directory, and a race between invitation acceptance and cancellation. A competing decision now waits for publication or rollback under the original deadline and cannot pass a failed publication. A snapshot page uses Session-scoped indexes and the original connection generation and membership epoch. Tenant checks in read transactions reject a mismatched or withdrawn credential.

All 184 selected service and 45 server checks passed in the earlier combined run, including five assistant cases, ten connection replacements, four native Mac checks and twelve isolated runtime cases. Five further runs of the public accept and cancel race passed. The receipt read now waits for a queued lifecycle writer under the command’s original deadline. A third concurrent invitation is still unverified. If an unrelated proposal is already pending, the runtime can report temporary unavailability before checking staleness.

The [signed server measurements](connect-runtime-edit-plan.html#server-phase-cost) cover one Session per trace. An offer through retirement used seven appends and 12 inserts in 214 statements. A device move used ten appends and 12 inserts in 49 statements. Neither exceeded two inserts per append or ran other writes or triggers. Live SQL reads remain. The move observed a maximum audio gap of 42.13 ms. Timing and VM counters apply only to the named local cases.

| Finding | Paths to review | Required evidence |
| --- | --- | --- |
| [ALIGN-011](connect-runtime-edit-plan.html#batch-ALIGN-011) | Native command facts, stream observation, telephone replacement and release | Trace every phase from admission through retirement. Include failure, retry and recovery. |
| [ALIGN-012 and ALIGN-019](connect-runtime-edit-plan.html#batch-ALIGN-012) | Private consultation, return, SIP and handoff | Hold the incumbent until duplex confirmation. Replay each branch with a stale caller and a lost answer. |
| [ALIGN-051](connect-runtime-edit-plan.html#batch-ALIGN-051) | Protected parent, prepared connection and owner dispatch | Interrupt issue, capture, cut and adoption. A stale standalone reservation must never issue after activation. |
| [ALIGN-020 and ALIGN-027](connect-runtime-edit-plan.html#batch-ALIGN-027) | Session-end audience, enrollment, consent and credential withdrawal | Check exact historical visibility and current authority. Exercise bootstrap rotation, a stale handle, withdrawal and restart. |
| [ALIGN-029](connect-runtime-edit-plan.html#batch-ALIGN-029) | Provider and assistant restoration | Verify the same audience and cursor on two restarts. Unknown effects must stay unresolved until confirmed. |
| [ALIGN-034](connect-runtime-edit-plan.html#fixture-ports) | 77 invitation, decision, native and codec cases | Compare each port with the former assertion and exercise the real SDK routes. The earlier isolated run excluded these fixtures. |
| [ALIGN-037 and ALIGN-041](connect-runtime-edit-plan.html#batch-ALIGN-037) | Field ownership, YAML v3 rules, preparation producers and SDK decoders | Check positive and crossed examples in each transport. |

### Final SQLite batch after 05d46ee87

The [three implementation rows](connect-runtime-edit-plan.html#sqlite-cutover) link to the master index and the named cases. The [writer inventory](connect-writer-inventory.html) maps the append sites and the historical readers. The first combined run exposed a missing predicate on a partial index. The corrected lookup constrains the subject index and evaluates the identity JSON branch only for a signed assignment. The shared-file and collision tests now exercise opaque journal bodies on restart.

| Finding | Live Rust state | Durable boundary | Independent review and counterexample |
|---|---|---|---|
| [ALIGN-020](connect-runtime-edit-plan.html#batch-ALIGN-020) | Membership, adopted slots, route selection, availability, provider policy | Subject 49 stores encrypted changes. A repeated unchanged renewal needs no new fact. | Identity and contact reviewers checked epoch loss, device withdrawal and disclosure. The routing reviewer checked that START cannot restore jobs canceled by STOP. |
| [ALIGN-027](connect-runtime-edit-plan.html#batch-ALIGN-027) | Identity, alias, tenant, principal and current credential indexes | Subject 28 revision 3 commits a signed identity and its principal together. A first grant is a separate private decision. | The routing and contact reviewers checked startup, issuer and owner collisions and withdrawal. Their review caught a self-revocation rollback in standalone setup. The exception accepts the completed owner receipt only once. A failed assignment leaves the alias available. |
| [ALIGN-029](connect-runtime-edit-plan.html#batch-ALIGN-029) | Private contact holds, context selections, immutable telephone audiences, dispatch reservations, cursors and pending work | Subject 48 shares a commit with the addressed message or provider call. Context uses subject 46. Subject 50 separates the requested action, claim before external IO and observed result. An interrupted claim becomes uncertain once. | The identity reviewer checked the consent deadline and owner binding. The routing and contact reviewers checked overlapping end requests, old results and a claimed start canceled before transport. |

The first combined server and service run passed 219 cases and failed 27. The fixture corrections check both private identity assignments before counting command facts and install the same Session command host as the server. A cold snapshot now seeks the authenticated tenant and Conversation directly, then checks the Session address. It avoids a recursive search across all tenants. The signed-offer SQL classifier and its refusal of unclassified statements are unchanged. Separate cold history tests exercise a different tenant with the same Conversation and Session. Further measurements should include many Sessions in a single Conversation.

The second combined run passed 245 of 246 cases. All 27 earlier failures passed. The [device move](../../crates/connect-server/tests/behaviour/connection_replace.rs) returned a recorded application failure on the ES256 iteration after readiness. The SDK error did not identify the server cause. Keep this observation in the continuity review even if subsequent runs succeed. A move must keep the original connection until confirmed duplex media on its replacement.

The final combined Mac selection passed **246 of 246** without a code change between runs. The same move passed five additional isolated runs with both EdDSA and ES256. These repeats are excluded from the regression totals. [RT-6](session-runtime-migration-status.html#issues) still tracks the unexplained failure. The [server measurements](connect-runtime-edit-plan.html#current-server-sql) show the number of appends and the cost of the whole traced interval for one Session per row.

The latest local Store run passed 348 library tests with 2,162 filtered out and all 33 selected integration cases. The [eight Store traces](connect-runtime-edit-plan.html#sqlite-measurements) isolate an identity creation, one availability update and six phases of a single telephone call. Identity creation took 556 SQLite VM steps. Availability used 749. The measured call used three appends to record the start, a claim before the external action and its result. No trace recorded trigger work or other writes. These timings include tracing overhead.

An append uses one fact INSERT and at most one delivery INSERT. Replaying a receipt or coalescing a reconciliation signal requires no new append. The standalone telephone worker has no verified inbound Vapi callback. The [operator guide](../operations/README.md) describes its bounded signal. A provider result still requires a trusted connector response. The [schema probe](../../scripts/check-session-runtime-schema.py) checks the standalone receipt before any duplicate can mask an invalid identity or revision. It also checks the effect of a mounted denial and an existing tombstone.

**Session and SIP boundaries.** Matched runs on 05d46ee87 and this branch reproduced the same nine failures at line 85 of the native resource fixture. Five [media setup](../../crates/connect-store/src/tasks/tests/media_setup.rs) cases and four [binding](../../crates/connect-store/src/tasks/tests/media_setup_binding.rs) cases failed when [task invocation](../../crates/connect-store/src/tasks/tests/native_resource_fixture.rs) reached the [unsupported Session dispatch](../../crates/connect-store/src/operations/mutations.rs). RT-1 must route the task invocation through the Session host and preserve task authority, atomic effects and retry identity. The focused [context cases](../../crates/connect-store/src/tasks/tests/media_context.rs) use a test host and signed effect setup. They provide no evidence for production task invitations.

Reproduce this separate RT-1 check on each revision after dependency preparation. Both Mac runs failed with `unsupported-feature` and the same nine case names.

```sh
cargo test --locked --offline --features test-support -p connect-store --lib -- --test-threads=1 tasks::tests::media_setup
```

Early SIP recovery originally looked for journal-issued callers in ordinary identity rows. Now a [bounded historical reader](../../crates/connect-store/src/identity/offline.rs) folds signed ownership decisions preceding the attempt. It verifies the [enrolled device binding](../../crates/connect-store/src/enrollment/journal.rs) separately from the approving administrator. It rejects later grants, changed proofs and prior withdrawals. Later settlement can still record the outcome of the original attempt. Offline direct credentials remain a separate check. The [restart case](connect-runtime-edit-plan.html#CHANGE-52) must recover an attempted frame as unknown without sending it twice. Both reviewers checked the recovery inputs and issuer distinction. The [direct identity test RTEST-712](../../crates/connect-store/src/identity/directory/tests.rs) and [enrollment test RTEST-713](../../crates/connect-store/src/enrollment/tests.rs) passed. Neither an assignment that occurs later nor a subsequently modified proof can establish a historical grant.

SIP Dial and End now use the [signed command path](../../crates/connect-store/src/sip_legs/commands.rs) and [encrypted subject 50](../../crates/connect-store/src/sip_legs/journal.rs). A dispatch claim must commit before an external call. Its uncertain outcome retains the connection identity. A late end may settle that same attempt after restart. See [WR-022](connect-writer-inventory.html#WR-022) and [the Store guards](../../crates/connect-store/src/membership/journal/parent_schema.rs). Real provider qualification remains open.

**Scope still requiring separate work.** A new Conversation stores an address row for existing foreign keys. Unmounted setup, historical joins and mixed installations still have SQL paths. The read-only identity projection can enumerate the directory for historical queries. Activation refuses ambiguous ordinary telephone or contact work. These limits prevent a whole-server journal-only claim.

<a id="dec15-batch"></a>
## December 15 batch after 7aea77d0c

**Implemented paths.** Subject 12 records device movement, 13 records device operations and lifetime, 14 retires immutable answers, 15 records private Session signals and 16 records standalone Rust operation receipts. A public journal command cannot complete an admission reserved for subjects 12, 13 or 16. The same actor, audience and tenant checks run before a write and during recovery. Rebuild addressed delivery counts and outstanding reservations from journal order. Check refusal rollback, duplicate command replay, interruption, shutdown and current authorization before crediting any new results. Each measurement below identifies its scope.

The [current writer inventory](connect-writer-inventory.html) links all 27 transactions to current schema owners. Follow [the change groups](connect-runtime-edit-plan.html#changes) for source and regression identifiers. The installation verifies a keyed digest over movement facts, including the sequence, addressed delivery set, operation, attempt and complete typed body. A historical projection never grants IO.

| Boundary | Rust decision | Maximum data writes per append |
|---|---|---|
| Offer or control admission | Verify issuer, affected identities, current epochs and the original digest. Freeze the endpoint and device for a public lifetime. | Two for the original and issuer delivery |
| Device issue | Bind the committed admission to one device attempt before dispatch. | One private fact |
| Result and registered lifetime | Correlate the effect with the observation. A Ready or registered refusal has two fact sequences, with an issuer event and the frozen public audience. | Two across both sequences and all recipients |
| Later retirement | Require the original registered generation and current release evidence. An exact repeat spends no capacity. | Two when observed, zero on replay |
| Grouped retirement | Protect unknown outcomes, decision targets and active devices. Retire eligible scopes in bounded groups while preserving the mutation digest. | One private INSERT per batch |
| Admission denial or exact replay | Discard uncommitted work and keep current disclosure checks. | Zero committed changes. Count attempted statements separately. |

The per-append probe records total changed rows, including trigger work and work later rolled back. It separates the append from commit controls and end-to-end elapsed time. The measurements below use the December 15 local batch.

[Latest change summary](connect-runtime-edit-plan.html#dec15-batch) · Local Mac arm64, D2 storage. The durable suite passed 232 with four ignored. Seven Store integration cases passed. A separate test copy omitted obsolete modules for the isolated Store selection. The full Store library last reported 297 compile errors across 40 test files. Earlier client checks passed 444 Rust client cases, two shared Rust SDK checks, 413 Node and browser cases and 92 Python cases. The Session runtime passed 373 with one ignored. Each regression reference in the tracker requires a matching source digest.

| Work under review | Evidence | Still open |
| --- | --- | --- |
| Device offer | [One Session, one recipient](../../crates/connect-durable/tests/device_trace.rs) took 2.444 ms and 508 VM steps. Admission, issue and completion used 132, 99 and 277 steps. They used two, one and two INSERTs respectively, changed two, one and four rows, and used six transaction controls. No reads, triggers or trigger bodies. | Physical setup, authority outside the worker and later retirement are separate. |
| Signal | [TX-019](connect-runtime-edit-plan.html#TX-019) and [JRN-049](validation/storage.html#JRN-049) now count admission, issuance and disposition separately for one target. For N independent, issued targets, the writer uses 1 + 2N private appends. An unissued target has no attempt. Each immutable attempt precedes physical IO. The owner wake does not create a delivery row. | Verify production recovery after an injected storage failure and late revocation. |
| Device move | [Isolated writer trace](../../crates/connect-durable/tests/movement_trace.rs) for one replacement in one Session took 4.225 ms. Admission used 106 VM steps. Prepare, allocate and start each recorded issuance and confirmation, using 612 steps together. The cut attempt used 99 and settlement used 136. Total 953 VM steps, 10 journal INSERTs, 18 transaction controls, zero reads, triggers or trigger bodies. Nine checkpoints each used one INSERT except the last with two. | The fixture omits physical network work, Store admission, prior offer retirement and the HTTP or signed envelope. Measure them together on the installed server. |
| Joined close | The installed owner takes a roster cut, retains completed child evidence and requires joined outcomes before one terminal receipt. | Confirm signed and bearer paths, current disclosure rights, independent provider release and restart recovery. |
| Credential changes and movement inbox | Including queue release and withdrawal during cancellation, 182 passed in the isolated Store selection, 44 filtered. The test copy omitted unrelated legacy modules. New cases cover uncertain credentials, grace, current grants, cursor identity and revocation with a retained signed envelope. | Verify decoded audio, presence and live codec changes with a signed client. |
| Purge | [Full sweep trace](../../crates/connect-durable/tests/purge_trace.rs) for 64 operations in two batches of 32 used 212 VM steps with or without result blobs, 1.599 and 1.547 ms. Both runs used two INSERTs, four controls, zero reads, no DELETEs and no triggers. Scoped [journal retirement](../../crates/connect-durable/tests/device_ledger.rs) took 214 steps and 1.722 ms, also two INSERTs. The old 13,213-step run exceeded the unchanged 4,889 limit. | Verify retention policy and all remaining callers before unattended deployment. |

<a id="installed-trace"></a>
### Installed offer through retirement

The [signed server trace](../../crates/connect-server/tests/runtime_offer_cost.rs) covers one Session through retirement on macOS arm64. It used 280 SQL statements including 223 Store reads, 1 durable read and 12 journal INSERTs in 7 appends, comprising 7 fact batches and 5 delivery batches. The earlier run used 429 statements and 368 Store reads. The idle window includes the intentional 200 ms observation interval. VM progress counts are SQLite callbacks during a phase. They include preparation and differ from the statement VM steps in the isolated writer tests.

| Phase | SQL | Store SELECTs | Durable reads | INSERTs | Store VM progress | Durable VM progress | Elapsed ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Answer | 14 | 4 | 1 | 3 | 10,806 | 736 | 20.263 |
| Completed | 11 | 5 | 0 | 2 | 9,262 | 334 | 14.828 |
| Ready | 61 | 57 | 0 | 0 | 3,945 | 0 | 6.460 |
| Idle | 24 | 12 | 0 | 0 | 1,158 | 0 | 203.307 |
| End | 79 | 59 | 0 | 7 | 5,784 | 753 | 17.065 |
| Retired | 91 | 86 | 0 | 0 | 6,269 | 0 | 11.661 |
| **Total** | **280** | **223** | **1** | **12** | **37,224** | **1,823** | **273.584** |

### Installed replacement

The [HTTP controller and signed native target](../../crates/connect-server/tests/runtime_replace_cost.rs) moved one attachment in one Session. The run used 96 SQL statements including 43 Store reads, 1 durable read and 12 journal INSERTs in 10 appends, comprising 10 fact batches and 2 delivery batches. The reply arrived after 149.514 ms. The measured audio interval contained 10 frames and the largest gap was 34.830 ms. The last row includes the separate 200 ms post-reply trace.

| Phase | SQL | Store SELECTs | Durable reads | INSERTs | Store VM progress | Durable VM progress | Elapsed ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Submit | 14 | 5 | 1 | 2 | 319 | 676 | 6.968 |
| Preparing | 9 | 4 | 0 | 1 | 242 | 152 | 4.950 |
| Allocated | 13 | 5 | 0 | 2 | 536 | 298 | 11.297 |
| Media | 10 | 5 | 0 | 1 | 484 | 146 | 12.538 |
| Decoded | 16 | 9 | 0 | 1 | 726 | 152 | 82.500 |
| Ready | 7 | 5 | 0 | 0 | 484 | 0 | 8.479 |
| Result | 20 | 5 | 0 | 5 | 5,837 | 535 | 22.782 |
| Tail | 7 | 5 | 0 | 0 | 4,153 | 0 | 203.012 |
| **Total** | **96** | **43** | **1** | **12** | **12,781** | **1,959** | **352.526** |

Neither installed trace observed an append above two INSERTs, a trigger, Store DML or an extra durable write. The SQL work still includes Store reads, authority checks, transaction controls and pragmas. The measured reduction covers this fixture only. Carrier-scale concurrency and durable throughput remain unmeasured.

The earlier move check expected a terminal incumbent before the move. The registered offer instead has an immutable operation settlement and a still-live Ready generation. The current proof checks the exact subject 13 admission, signal, settlement and Ready audience, the separate subject 12 takeover and the Final on the original lifetime when observed. The counterexamples reject unrelated, unaddressed, premature and wrong-epoch retirements.

<a id="combined-local-verification"></a>
### Combined local verification

The December 15 service selection passed 233 cases with 542 filtered. The installed server selection passed 61 with 652 filtered. This includes all nine selected assistant cases, the interrupted replacement and 26 selected Gate 6 runtime cases. After a committed departure the same assistant can receive a fresh invitation. The tests check the original media resumes and the signed departure is observable. Lost setup replies stay uncertain. A confirmed cancellation before the cut cannot replace the incumbent.

The server and service builds used the same production code on D2. The service and Session runtime copy includes four later test-only fixture corrections. All 3,026 crate Rust files, SQL scripts and manifests in that copy matched the checkout. Raw logs stay local. [Regression references](connect-runtime-edit-plan.html#changes) identify the individual checks and source digests. Filtered cases and ignored benchmarks remain unqualified. Gates 1 through 5 still need affected behavior requalified. The full Gate 6 matrix, provider runs, Linux ARM64 and carrier-scale testing were outside this selection.

### Independent source review

Two reviewers checked the corrections against the master index. Both confirmed that [ALIGN-002](connect-runtime-edit-plan.html#ALIGN-002) now has an [aggregate operation](../../crates/connect-service/src/canonical_session_codecs/aggregate/coordinator.rs#L123), [recovered child outcomes](../../crates/connect-service/src/canonical_session_codecs/aggregate/journal.rs#L203) and [authorized status and cancellation](../../crates/connect-service/src/canonical_sessions.rs#L214). [CHANGE-16](connect-runtime-edit-plan.html#CHANGE-16) links the SDKs and regression tests. The combined server selection passed all three codec cases. Verification still requires a signed SDK case that combines withdrawal, mixed physical outcomes, cancellation and restart under one reference.

[JRN-005](validation/storage.html#JRN-005) covers a policy change without live reconciliation. [JRN-006](validation/storage.html#JRN-006) includes the addressed policy decision and private aggregate admission in one batch, then one private Final. The branches are alternatives. Charge each changed device admission, attempt and outcome to the [control path](validation/storage.html#JRN-014). An unissued target has no attempt. A lost response records a private observation in place of Final and leaves the result unknown. This follows the [live codec contract](../../contracts/native-codec-profile.md#L65) and [append rule](../../contracts/connect-operations.md#L198). A status reply adds no delivery.

Both reviewers also supported [ALIGN-016](connect-runtime-edit-plan.html#ALIGN-016) for SDK operation and event waits, [ALIGN-017](connect-runtime-edit-plan.html#ALIGN-017) for the idle scheduler and [ALIGN-046](connect-runtime-edit-plan.html#ALIGN-046) for explicit purge. These corrections do not retire the older idle close writer, remove all snapshot waits or enable background maintenance. [ALIGN-004](connect-runtime-edit-plan.html#ALIGN-004) remains open because missing release evidence can leave a conversation closing after restart. Assistant cleanup still needs a joined outcome. [ALIGN-050](connect-runtime-edit-plan.html#ALIGN-050) remains open because a shared permit miss still reads SQL capacity counters.

<a id="remaining-periodic-checks"></a>
### Remaining periodic checks

The Session reservation and settlement queues now wait for a command, a committed writer change or cancellation. No elapsed interval permits a second media dispatch. The following paths still need work before the no-polling requirement can close.

| Current path | Required event and failure case |
| --- | --- |
| [Initial telephone monitor](../../crates/connect-service/src/initial_telephone.rs#L879) wakes every 25 ms. | Subscribe to retirement of this exact dialog and to controller and input availability before inspecting state. Cover remote BYE, a lost mapping and a closed DTMF source with no further Store events. An event for a replacement call cannot retire the initial leg. |
| [SIP INFO dispatch](../../patches/rvoip/gate6-dtmf-info-route.patch#L113) and [DTMF routing](../../patches/rvoip/gate6-dtmf-routing.patch#L483) probe at 1 and 5 ms. | Signal route readiness or retirement, keep the original deadline, check the exact generation on wake and permit at most one send. Preserve the upstream patch and source-lock digests together. |
| [Rust snapshot](../../crates/connect-client/src/sdk/snapshot.rs#L77) retries a signed temporary metadata refusal after 125 ms. | Expose an authenticated readiness event or return the refusal. Keep the same page and budget. A denial, cancellation or uncertain IO must never cause a retry. |

**Record integrity.** The [change tracker](connect-runtime-edit-plan.html#changes) reconciled 468 passing regression references across 42 groups. These references overlap the suites above. The master index passed structural checks, including ten checkpoint counterexamples. Strict qualification still has 121 unbound cases, 27 transaction groups and 19 wire claims. The repository formatting check reports differences in 106 files outside this batch.

### Store test migration

The last full Store library build stopped at compilation. The isolated Store results omit obsolete test modules. The replacement fixtures must exercise current ownership through the same public effects. Retain the failure and recovery assertions and run the normal unfiltered suite before crediting the full library.

| Original fixture area | Where to exercise the contract now |
| --- | --- |
| Codec queue and settlement | Keep current target eligibility and credential tests in Store. Exercise scheduled attempts, refusal, unknown and restart in the [aggregate](../../crates/connect-service/src/canonical_session_codecs/aggregate.rs) and [membership journal](../../crates/connect-service/src/session_runtime/membership_journal/tests.rs#L903). |
| Invitation creation, recipients and peer replies | Verify the current credential at Store admission. Exercise original identity, recipient slots, resolution, withdrawal and relay with the [Session writer](../../crates/connect-service/src/session_runtime/membership_journal.rs) and [invitation entry points](../../crates/connect-service/src/canonical_invitations.rs). |
| Startup and end | Bind fixtures to the runtime journal. Recover joined outcomes from committed evidence, exercise metadata loss and assert that a cold installation has no live sockets. The [operation namespace tests](../../crates/connect-store/src/transitions/tests/operation_namespace.rs) demonstrate registration. |

### Review findings and counterexamples

| Scope | Failure to prevent | Change and validation |
| --- | --- | --- |
| [CHANGE-33](connect-runtime-edit-plan.html#CHANGE-33) | A generic fact claimed an installed writer’s terminal slot. | Reject foreign phases at append and replay. Test a legitimate owner completing after three rejected writes. Refuse malformed links on live reads and before startup. |
| [CHANGE-37](connect-runtime-edit-plan.html#CHANGE-37) | A valid numeric key could name a principal from another tenant. | Use the Rust provisioning directory for the issuer, frozen recipients and actual delivery. Inject a mismatched tenant before admission and at restart. |
| [CHANGE-33](connect-runtime-edit-plan.html#CHANGE-33) | A cancellation, writer commit or explicit retry could precede waiter registration. | Preserve one ordered ticket. Cover both arrival orders, deep duplicate queues, shutdown, rolled-back attempts and lost acknowledgments. Only a confirmed successor may retire the incumbent. |
| [CHANGE-35](connect-runtime-edit-plan.html#CHANGE-35) | Redundant authorization and competing codec activation. | Transfer one scoped admission reader into staging and release before external IO. Keep one fresh activation read, the original deadline and independent revocation checks. |

These checks address the selected paths. Assistant provider writes, remaining Store projections and a complete Gate 6 qualification remain open.

## 1. Model and public surface

| Findings | Approved direction and remaining proof |
| --- | --- |
| ALIGN-004 | [Explicit close](connect-voip3-uctp-design.html#state-model) fences new work and joins owned Sessions before closure. Only idle expiry requires an empty set at admission. The server still refuses active children. Bind the new close selectors to the owner and verify restart during release. |
| ALIGN-013 | Verify the three new shared methods through the normal server and all four SDK bindings. Retain the 25 original method IDs and their command mappings. |
| ALIGN-035, ALIGN-041 | For each open envelope specify sender, recipient and supported profile. Keep signed target preparation, media callbacks, ICE and transport-specific behavior on their owning adapter or specialized handle. Prove the reachable caller on every claimed platform. |

| Approved shared helper | Existing command and Rust precedent | Required proof |
| --- | --- | --- |
| `Conversation.close` | [conversation.close](../../crates/connect-client/src/canonical/calls.rs#L140) | A lost reply replays the original reason and receipt. `Client.close` only disconnects transport. |
| `Conversation.history` | [message.history](../../crates/connect-client/src/canonical/calls.rs#L252) | Return authorized messages and the next cursor. Distinguish historical pages from the live events subscription. |
| `Conversation.report_read` | [message.read](../../crates/connect-client/src/canonical/calls.rs#L353) | Require a stable mutation ID, current epoch and opt-in. Reject forged provider delivery and duplicate advancement. |

History and read reporting extend the existing Message actions. Reinvitation is a scoped variant of `session.invite`. Preserve the negotiation, role, leave, pause and resume handles. Operation status, cancellation and reconciliation are shared services across the model.

## 2. Contract

| Findings | Change or preserve |
| --- | --- |
| ALIGN-011, ALIGN-012, ALIGN-051 | Enforce the [two-table boundary](connect-durable-schema.md) and [operation replay requirements](../../contracts/connect-operations.md#L184). The [device](../../contracts/device-replacement.md#L185) and [ICE](../../contracts/webrtc-ice-restart.md#L109) profiles now require immutable evidence and protected references. Prove recovery of the exact request, baseline and answer under current authority. |
| ALIGN-003, ALIGN-016, ALIGN-046 | Use the [installation cursor](../../contracts/connect-events.md#L7), retention floors, resync and original digest tombstones. Bind [loss-safe waits](../../contracts/connect-operations.md#L163), reconnect recovery and actual deadlines. Prove progress after a dropped hint. |
| ALIGN-002, ALIGN-008, ALIGN-010, ALIGN-015 | Specify the aggregate codec operation and child evidence, immediate revocation during a joined end, protected signal correlation, and transient repair versus an explicit ICE restart. A lost result cannot authorize resubmission. |
| ALIGN-014, ALIGN-042, ALIGN-044, ALIGN-049 | Preserve [HTTP request and reply scopes](../../contracts/openapi-canonical-http.json) and all five departure causes. Verify initial invitations, reinvitations, peer replies and authorized settled-decision refusal without disclosing existence to denied callers. |
| ALIGN-039, ALIGN-040, ALIGN-045 | Prove the [revision 7 declaration](../../contracts/sdk-gate-6-api.json) in each binding. Verify required continuation fields, independent command-kind validation, language naming, optional capabilities, scoped decisions and raw access. Preserve the target ID and state at decision. |

**Checkpoint rule.** Coalesce only evidence that is already available, jointly authorized and safe across a crash. An issued attempt and its observed outcome can never share a checkpoint. An earlier queue acknowledgment needs its own append if issuance depends on later evidence. Record each genuinely new uncertainty once. Never replay physical work because a reply was lost. Count a child only once when its admission is already in its parent batch. The [65 paths](connect-contract-master.html#checkpoints) distinguish commands, child operations, events, partial paths and an intentionally unbatched example. They are design cases, not measured end-to-end budgets.

| Approved append budget by decision or path | Transaction IDs from the map |
| --- | --- |
| None in all 4 groups | `read`, `history`, `notice`, `transport` |
| At most one in 10 groups | `invite`, `reply`, `member`, `message`, `receipt`, `file`, `chunk`, `identity`, `admin`, `recovery` |
| Multiple on at least one path in 13 groups | `change`, `end`, `offer`, `control`, `repair`, `select`, `replace`, `consult`, `handoff`, `room`, `decision`, `signal`, `external` |

For example, a signed offer ready for dispatch can persist its issue and addressed acceptance together, then persist the observed result and delivery. That costs 2 + 2 writes. Accepting it while still cancellable in a queue requires a later private issue record before dispatch, costing 2 + 1 + 2. Both use only journal inserts. In the [CSV](connect-journal-checkpoints.csv), sum `writes_here` within one `branch_id`. The repeated `branch_writes` value is the total. Compare alternatives separately and include each child once.

## 3. YAML

| Findings | Expected selection and counter-test |
| --- | --- |
| ALIGN-018, ALIGN-030 | The [empty initial invitation](../../contracts/openapi-canonical-http.json#L638) selects [ORCH-INVITE/solo](../../orchestration/connect.yaml#L9327) in the Rust owner. The issuer is present with accepted intent. No target receives an invitation. Require public readiness before activation. The legacy open-solo selector is excluded. Verify normal server dispatch and race cancellation with acceptance. |
| ALIGN-007, ALIGN-019 | Require the correlated applied witness before successful control or movement settlement. Trace all consultation, return, role transfer and preparation variants. Inject refusal, a stale generation, withdrawal and unknown outcomes. Check the retained leg and absence of a second cut. |

Keep [YAML v3](../../orchestration/connect.yaml) as the sole executable transition authority. The review manifest records expected outcomes, representative rule IDs and counterexamples. It cannot select transitions. Test the rule actually selected at each real entry point. A composite action, a read or physical packet flow can have no separate mutation row.

## 4. Server

| Findings | Implementation order and exit condition |
| --- | --- |
| ALIGN-053 | The [fresh installation](connect-contract-master.html#review=recovery) writer passes its startup regression. Keep upgrade, stale-epoch denial and recovery checks with the original view semantics. |
| ALIGN-038, ALIGN-048, ALIGN-052, ALIGN-029 | Establish one scoped original namespace, versioned subject dispatch, complete phase fold and authorized delivery reader first. Recover across eviction, restart, mixed subjects and incomplete batches. Refuse serving on unknown versions or lost evidence. |
| ALIGN-009, ALIGN-020, ALIGN-027, ALIGN-050 | Move grant epochs and capacity reservations to Rust. Authorize at admission, permit at most one fresh precommit check, fence revocations immediately and restore held capacity before admitting work. Prove no live policy or quota SELECTs. |
| ALIGN-001, ALIGN-005, ALIGN-006, ALIGN-028 | Migrate cancellation receipts, private ICE, immutable decision links, assistants and telephone custody. Reconcile an uncertain physical attempt from the original rather than redialing. Preserve current denial and joined cleanup. |
| ALIGN-017, ALIGN-021, ALIGN-022, ALIGN-023, ALIGN-043 | Migrate lifecycle, membership, original display names, frozen recipients and monotone receipts. Test blocked close without polling, epoch changes and private replay. |
| ALIGN-024, ALIGN-025, ALIGN-026, ALIGN-036 | Move byte staging outside SQLite, bind publish to digest and generation, and journal task, record and policy results. Trace remaining library writers and readers before deleting old tables, triggers and tests. |

## 5. SDK

### SDK transactions

The [frozen SDK contract, revision 7](../../contracts/sdk-gate-6-api.json#L69) defines 28 shared methods. Each links to Rust, Node, browser and Python implementations. Follow a transaction group to its Rust owner and proposed journal checkpoints. A route can include alternative transports and a later retry or observation. Count only the path actually taken when measuring cost.

<!-- sdk-transactions:start -->

**28 methods map to 17 primary transaction groups.** 24 require a logical operation ID. The remaining calls are `conversation.snapshot`, `operation.status`, `events`, `message.history`.

| Frozen method ID | TypeScript target | UCTP command | Primary group | Awaited result | Coverage |
| --- | --- | --- | --- | --- | --- |
| [`conversation.create`](connect-contract-master.html#route=conversation.create) | `Client.conversations.create` | `conversation.create` | [`room`](connect-contract-master.html#review=room) | `Operation<Conversation>` | Shared sources |
| [`message.private`](connect-contract-master.html#route=message.private) | `Conversation.send` | `message.send` | [`message`](connect-contract-master.html#review=message) | `Operation<MessageAcceptance>` | Shared sources |
| [`conversation.snapshot`](connect-contract-master.html#route=conversation.snapshot) | `Conversation.refresh` | `conversation.get` | [`read`](connect-contract-master.html#review=read) | `ConversationSnapshot` | Shared sources |
| [`participant.add`](connect-contract-master.html#route=participant.add) | `Conversation.participants.add` | `conversation.participant.add` | [`member`](connect-contract-master.html#review=member) | `Operation<Participant>` | Shared sources |
| [`participant.update`](connect-contract-master.html#route=participant.update) | `Participant.update` | `conversation.participant.update` | [`member`](connect-contract-master.html#review=member) | `Operation<Participant>` | Shared sources |
| [`participant.remove`](connect-contract-master.html#route=participant.remove) | `Participant.remove` | `conversation.participant.remove` | [`member`](connect-contract-master.html#review=member) | `Operation<Participant>` | Shared sources |
| [`session.invite`](connect-contract-master.html#route=session.invite) | `Conversation.sessions.invite` | `session.invite` | [`invite`](connect-contract-master.html#review=invite) | `Operation<Session>` | Shared sources |
| [`session.accept`](connect-contract-master.html#route=session.accept) | `Session.accept` | `session.accept` | [`reply`](connect-contract-master.html#review=reply) | `Operation<Session>` | Shared sources |
| [`session.reject`](connect-contract-master.html#route=session.reject) | `Session.reject` | `session.reject` | [`reply`](connect-contract-master.html#review=reply) | `Operation<SessionDecision>` | Shared sources |
| [`session.cancel`](connect-contract-master.html#route=session.cancel) | `Session.cancelInvitation` | `session.cancel` | [`reply`](connect-contract-master.html#review=reply) | `Operation<SessionDecision>` | Shared sources |
| [`session.consult`](connect-contract-master.html#route=session.consult) | `Session.consult` | `session.consult` | [`consult`](connect-contract-master.html#review=consult) | `Operation<ConsultationResult>` | Shared sources |
| [`session.consult.return`](connect-contract-master.html#route=session.consult.return) | `ConsultationOperation.returnToRetained` | `session.consult.return` | [`consult`](connect-contract-master.html#review=consult) | `Operation<Session>` | Shared sources |
| [`session.handoff`](connect-contract-master.html#route=session.handoff) | `Session.handoff` | `session.handoff` | [`handoff`](connect-contract-master.html#review=handoff) | `Operation<HandoffResult>` | Shared sources |
| [`session.update`](connect-contract-master.html#route=session.update) | `Session.update` | `session.update` | [`change`](connect-contract-master.html#review=change) | `Operation<Session>` | Shared sources |
| [`session.end`](connect-contract-master.html#route=session.end) | `Session.end` | `session.end` | [`end`](connect-contract-master.html#review=end) | `Operation<Session>` | Shared sources |
| [`connection.offer`](connect-contract-master.html#route=connection.offer) | `Session.connections.offer` | `connection.offer` | [`offer`](connect-contract-master.html#review=offer) | `Operation<Connection>` | Shared sources |
| [`connection.update`](connect-contract-master.html#route=connection.update) | `Connection.update` | `connection.update` | [`control`](connect-contract-master.html#review=control) | `Operation<ConnectionUpdateReceipt>` | Shared sources |
| [`connection.replace`](connect-contract-master.html#route=connection.replace) | `Connection.replaceDevice` | `connection.replace` | [`replace`](connect-contract-master.html#review=replace) | `Operation<MoveResult>` | Shared sources |
| [`connection.end`](connect-contract-master.html#route=connection.end) | `Connection.end` | `connection.end` | [`end`](connect-contract-master.html#review=end) | `Operation<Connection>` | Shared sources |
| [`stream.subscribe`](connect-contract-master.html#route=stream.subscribe) | `Connection.streams.subscribe` | `stream.subscribe` | [`select`](connect-contract-master.html#review=select) | `Operation<StreamSelectionReceipt>` | Shared sources |
| [`stream.unsubscribe`](connect-contract-master.html#route=stream.unsubscribe) | `Connection.streams.unsubscribe` | `stream.unsubscribe` | [`select`](connect-contract-master.html#review=select) | `Operation<StreamSelectionReceipt>` | Shared sources |
| [`operation.status`](connect-contract-master.html#route=operation.status) | `Operation.status` | `operation.get` | [`read`](connect-contract-master.html#review=read) | `OperationSnapshot` | Shared sources |
| [`operation.cancel`](connect-contract-master.html#route=operation.cancel) | `Operation.cancel` | `operation.cancel` | [`decision`](connect-contract-master.html#review=decision) | `Operation<DecisionReceipt>` | Shared sources |
| [`operation.reconcile`](connect-contract-master.html#route=operation.reconcile) | `Operation.reconcile` | `operation.reconcile` | [`decision`](connect-contract-master.html#review=decision) | `Operation<DecisionReceipt>` | Shared sources |
| [`events`](connect-contract-master.html#route=events) | `Conversation.events` | `conversation.subscribe` | [`history`](connect-contract-master.html#review=history) | `EventStream` | Shared sources |
| [`conversation.close`](connect-contract-master.html#route=conversation.close) | `Conversation.close` | `conversation.close` | [`room`](connect-contract-master.html#review=room) | `Operation<Conversation>` | Shared sources |
| [`message.history`](connect-contract-master.html#route=message.history) | `Conversation.history` | `message.history` | [`history`](connect-contract-master.html#review=history) | `CanonicalHistoryPage` | Shared sources |
| [`message.read`](connect-contract-master.html#route=message.read) | `Conversation.reportRead` | `message.read` | [`receipt`](connect-contract-master.html#review=receipt) | `Operation<ReceiptAcknowledgement>` | Shared sources |

<!-- sdk-transactions:end -->

**How to read the mapping**

- `Conversation.events` subscribes to events via `conversation.subscribe`. The `Conversation.history` contract pages messages via `message.history`. Neither the subscription nor `Conversation.refresh` reports a read receipt.
- `Session.inviteParticipants` [reuses the invite command](../../contracts/sdk-gate-6-api.json#L560) for an existing Session. The `Conversation.close` contract is distinct from `Client.close`, which closes a transport.
- `connection.update` maps primarily to `control`. Its chart also covers `select`, `repair` and `signal` where the negotiated profile permits them. [Browser ICE restart](../../contracts/sdk-gate-6-api.json#L569) is a specialized repair path. Verify the actual selector and adapter for each operation.
- Review [SDK declarations and specialized calls](connect-contract-master.html#bindings) for additional entry points, including [`Conversation.receipts`](../../crates/connect-client/src/sdk/receipts.rs#L47) for observations, `AdministrativeClient.provision` and local accessors. The frozen list alone cannot prove coverage of these surfaces.

### Transaction groups without a dedicated frozen method

These 10 groups complete the 27-group review. Each link leads to its own sources, proposed journal behavior and open questions. Check the indicated entry point before proposing a new public method.

| Group | Entry point or owner to verify |
| --- | --- |
| [`repair`](connect-contract-master.html#review=repair) | Browser `restartIce` and the transport adapter for candidate exchange. |
| [`file`](connect-contract-master.html#review=file) | HTTP artifact operations begin, finish or delete a file. |
| [`chunk`](connect-contract-master.html#review=chunk) | HTTP upload handlers accept bytes for a staged artifact. |
| [`signal`](connect-contract-master.html#review=signal) | Native signaling, `dtmf.send` and negotiated connection controls. |
| [`notice`](connect-contract-master.html#review=notice) | Server notifications and SDK event or media consumers. |
| [`identity`](connect-contract-master.html#review=identity) | Trusted provisioning, enrollment and delegation handlers. |
| [`transport`](connect-contract-master.html#review=transport) | Client connection, authentication and protocol service messages. |
| [`external`](connect-contract-master.html#review=external) | Assistant and telephone adapters, provider work and webhooks. |
| [`admin`](connect-contract-master.html#review=admin) | Policy, task and record operations through their service or HTTP endpoints. |
| [`recovery`](connect-contract-master.html#review=recovery) | Check that server startup and recovery workers can reconstruct state from journal facts. |

### SDK acceptance

| Findings | Exit condition |
| --- | --- |
| ALIGN-047 | Validate browser restore with independent result-kind provenance. Refuse altered references before network IO. Round-trip every approved handle, reply, error, status, replay and recovery case across the applicable Rust, Node, browser and Python paths. Compare against the approved contract before updating package proofs. |

## 6. Evidence

| Findings | Exit condition |
| --- | --- |
| ALIGN-031, ALIGN-032, ALIGN-033 | The SDK source verifier now follows the Rust owner. Conversation, membership and event generators now preserve the family overlay. The [current writer inventory](connect-writer-inventory.html) covers the Rust owners and SQL callbacks. Validate every regeneration with the source index. Preserve original assertions and historical scope. |
| ALIGN-034, ALIGN-037 | Bind each positive and counterexample case to a real test. Show actual v3 rule selection, SDK result or refusal, Rust state and journal trace in both directions. Compare before and after restart. Obtain two independent reviews for critical changes. Preserve original gate and failure IDs. |

### Service verification

The [December 15 batch](#dec15-batch) supersedes these historical counts where the same checks ran again.

**December 14 · P1 changes after `acfc236c0`.** The first local checkpoint is `70bfe8a57`. The subsequent changes include mixed-transport projection, HTTP client expiry and per-append measurement. Use the [completion tracker](connect-runtime-edit-plan.html#gaps) to filter the original 50 findings and the three additions by priority and test result. Follow the [current review groups](connect-runtime-edit-plan.html#changes) and [two-way validation index](connect-top-down-validation.html). Keep the source review, the executed selection and the release evidence separate. The native signal profile governs signed submission and receipt. The frozen chart rows remain unchanged.

| Scope on Mac arm64 using D2 | Observation | Next verification |
| --- | --- | --- |
| Ordered writer | 206 passed and 1 failed across 31 test summaries. Four release benchmarks were skipped. Confirmed movement consumes one fact INSERT and one delivery INSERT without a SQL sequence read. Rejection, rollback, fencing and restart passed. Both the scoped replacement witness and lost COMMIT acknowledgement tests passed. The expiry tests include 257 originals, both explicit purge APIs, repeated IDs under distinct principals and a retired stream selection. The non-replacement witnesses survive reopen. | Signed and HTTP replacement checks cover expired retry, status, cancellation, changed intent and revocation. Check other commands independently. |
| Maintenance | Period drop now passes. Two 32-operation purges took four data statements and four controls. Using primary-key membership to check for payloads reduced this run from 14,345 to 14,155 VM steps. The 4,889 ceiling still fails. The earlier run used 13,193 steps, of which 6,438 came from the two expiry INSERTs. | The current meter also excludes a separate transaction to read the closed cutoff. Fold that read into the first purge before qualifying it. Keep the 4,889 limit and measure expiry and legacy cleanup separately. |
| Store | Seven integration cases passed on schema 158. The expanded isolated Store run passed 135 cases, including refusal of new movement during negotiation and reconnect grace. Scope checks isolate the earlier delegated credential. Signed snapshot and continuation tests cover current membership, revocation, a changed topology and refused publication. The mixed capacity test checks seven and eight available slots with real task cancellation and offer retirement. The two new ICE tests exercise committed backup, restoration, changed proposal rejection and authenticated public status. The 15 DTMF cases now pass. | The controlled Rust host restores the original admitted participants and epochs on reopen. Verify a full Service restart and signed server delivery. The isolated selection omits unrelated test modules and cannot establish a normal library pass. |
| Service | 143 focused checks passed after correcting the obsolete SQL expectation. A foreign principal miss needs zero reads on the live Rust ledger. The test requires one read after the handle drops. The run includes the first result after 1,024 later mutations and reopen, current authority at commit, explicit closure refusal without a roster and distinct decision and target IDs. | The combined selection includes the final guards, signed update pilot and handoff source fences. Check production delivery on the server. The passing selection does not qualify the whole server. |
| Runtime and SDK | 371 runtime checks and all 444 Rust client library tests passed. The explicit 100,000-Session probe was skipped. The expanded SDK selection passed 383 Node and browser cases and 65 Python cases. Another 362 lower-level browser checks passed after the signature fixture was installed in the isolated test directory. The shared surface has 24 mutation descriptors and one separate server-created operation. The reader selection passed 86 Node and browser cases and 22 Python cases. Tests cover 24 operation descriptors, four continuation families, and consultation identity. | Include signed export, reauthentication, method dispatch and restart. |

### Admission and event delivery

[CHANGE-11](connect-runtime-edit-plan.html#CHANGE-11) covers held reads and the signed update pilot.
Current scopes include every credential. A changed source refuses the page without
advancing its cursor. An event read checks only the Session generations that
contributed to its projection. A full snapshot checks the whole roster. Readers
publish a continuation only when a validated first page has a successor.
The pilot awaits the initial signed grant's release and one bounded authority
acquisition. Its observer waits for distinct participants to finish writing.
Verify queued delivery across withdrawal, rejoining with the same epoch and
credential revocation before accepting the pilot.

### Signed client waits

On December 15, the full client library run passed all 444 tests with no skips.
The first run had 53 failures. Two native fixtures replied with a pending state
and then waited for a second read without notifying the owner that the operation
had completed. A signed notice after the confirmed answer removed 52 failures.
The notice contains no result. The client still needs an authorized read.

The remaining test now waits for the physical reader to close after a malformed
hint. The retired native handle returns `Cancelled`. A late operation waiter
gets `Protocol`, retains the original key and reports a read-only error. Both
reviewers traced those separate outcomes to the worker shutdown order.
The signed native control fixture now arms its first status read after a pending
acknowledgement. Each subsequent read requires a matching notice. An early
notice received before the acknowledgement is retained. The independent
`wait_slots` test helper still samples connection counts.

### Invitation entry points

[SDK-007](validation/sdk.html#SDK-007) has two entry points in
[TX-001](connect-runtime-edit-plan.html#TX-001).
[Open](validation/sdk.html#VAR-004) accepts an empty audience for a solo Session.
The request omits the topology precondition. The signed response echoes null.
[Extend](validation/sdk.html#VAR-005) requires at least one target and the existing
media, intent, capability offer and topology revision. An explicit zero is valid.
The returned Session topology advances exactly once. The operation revision is
independent. Each variant links to its model action, contracts, envelope, YAML
selectors, shared helper and four public bindings.

The signed browser counterexample initially accepted a stale topology.
The new tests distinguish a malformed admission, where the original outcome
is uncertain, from a malformed status after admission. Rust and browser fixtures
require the command, record, expected revision and Session receipt to agree.
A direct Rust or browser handle also checks the returned record on its first
status read. The portable reference format is unchanged. Node and Python exercise
the typed helper boundary. These results cover the SDK
mapping for [both entry points](connect-runtime-edit-plan.html#CHANGE-32). Server delivery,
activation and replay remain separate checks.

### Device and transport continuity

[CHANGE-21](connect-runtime-edit-plan.html#CHANGE-21) connects
[device replacement](connect-runtime-edit-plan.html#TX-009) and
[responsibility transfer](connect-runtime-edit-plan.html#TX-011).
The existing authorized route remains live through preparation. A target must
demonstrate current duplex readiness and any required endpoint confirmation
before the atomic cut. A loss before the cut leaves the incumbent in service.
After publication, losing the successor cannot reinstate a retired device.

- The Session owner supplies engagement to Rust. The SDK cannot set it.
  A negotiated attachment can exchange media before a committed
  [Session start](validation/rules.html#YAML-043).
  Fresh movement requires an open, active Session outside reconnect grace.
  Exact replay remains subject to current access.
- Both [replacement](validation/rules.html#YAML-052) rows and all four
  [handoff](validation/rules.html#YAML-053) rows have counterexamples for
  every inactive state. The tests reuse the same original after activation
  and require the incumbent route to remain unchanged on refusal.
- Two independent reviewers traced a race when the first public flow
  published a new roster after allocation. Two earlier Mac cases received no
  private audio and one got a 403. The corrected fixtures require marked
  public audio in both directions and a scoped signed start before movement.
  The pre-start counterexample checks refusal on HTTP and signed native,
  then submits the unchanged command after activation.
  The media clock sends a frame every 20 ms. Control and readiness wait
  for observations under one deadline. The 220 ms clean gap and 1,020 ms
  transition limits are unchanged.

The two transfer paths share 23 YAML selectors. Seven apply only to
replacement and ten only to handoff, including the consultation outcomes.
The checker compares each transaction with its SDK route in both directions.
The receiver drain belongs to replacement. A handoff retry cannot inherit
an unstarted reservation from another Session generation, even with the
same public ID. The generation check uses Rust state and no SQL.

### Server checks and open failures

The first 11-case run passed four cases. It exposed dependencies on retired
read paths and two places where the fixture could obscure the result.

| Check | What the failure established | Required verification |
| --- | --- | --- |
| [Pending offer](connect-runtime-edit-plan.html#CHANGE-09) | The shared room setup already receives and validates the sole signed acceptance. The replay check waited for a second one. | Keep the shared acceptance assertions. Check the conflicting and exact requests in order, then read the original after a signed completion hint. |
| [Initial telephone selection](connect-runtime-edit-plan.html#CHANGE-15) | Both SIP tests stopped at the cancelled stream subscription before signal delivery. The Session selection path enumerates native publishers. | Bind the initial telephone leg, receiver and two current authorities in Rust. Require the precise source to survive the physical cut. |
| [Signed signal](connect-runtime-edit-plan.html#CHANGE-15) | DTMF admission returned forbidden. Its path still projects a native admission from the old SQL source. | Admit scoped DTMF on the current Rust lease. Retain original identity, revocation and replay without granting additional controls. |
| [Sibling presence](connect-runtime-edit-plan.html#CHANGE-22) | Ending a sibling returned forbidden. Callback acceptance could precede publication. | Arm a scoped event listener before the authenticated read. Wait only for the original to settle before using a sibling. Recheck actual presence and end authority. |
| [Codec changes](connect-runtime-edit-plan.html#CHANGE-16) | One test timed out awaiting decoded PCMA. Another was denied during credential rotation. The bad-confirmation case passed. | Check the exact current generation, exclude competing controls and publish the credential successor atomically. Prove decoded media and the aggregate result separately. |

**Earlier checkpoint at 7aea77d0c · 32 review groups.** The manifest at that checkpoint
linked 302 distinct regression references. That selection had 291 passes,
11 failures and no missing runs. Each reference counts once across groups.
A failure in either the combined run or the critical repeat takes precedence.
The two audio timing unit cases in the cost binary are outside this count.
The [completion tracker](connect-runtime-edit-plan.html#gaps) keeps source
corrections separate from execution results. The 121 orchestration cases without
bindings, all 27 transaction qualifications and 19 wire qualifications remain
open in strict mode. Production qualification also requires the frozen SDK evidence.

**Earlier checkpoint at 7aea77d0c · Consolidated results.** The general server selection passed
7 of 12 tests. All three offer cases passed, including replay and its authenticated
read after the signed completion notice. The sibling correlation counter-test
passed. Ending the second physical connection still returned 403 after its
offer was confirmed, so the publication barrier alone did not fix presence.

The replacement selection passed 12 of 14 tests, including a jitter check.
Successful paths include the signed switch, retained audio, loss before cut,
target and controller revocation, interruption and retry. Two operations returned
`refused` during preparation, before the restart or late-loss assertion.
Both succeeded in a five-test repeat. These two failures remain open.

The same repeat reproduced the presence refusal. Codec capture passed in the
general selection but timed out on decoded PCMA in the repeat. The policy
case first reported `unknown`, then encountered a credential refusal on repeat.
Both remain failed in the index. The negative case with a bad confirmation
passed. No result here qualifies the Gate 6 matrix.

### Live server costs

One HTTP move changed devices in a single established Session with a signed native target and a retained speaker. Private decoding preceded public audio. The last old packet and first public replacement packet were 28.95 ms apart. That result covers this device pair. A transport switch, a failed preparation and revocation require separate evidence. [Handoff requirement](../../contracts/device-replacement.md#L419) · [device test](../../crates/connect-server/tests/runtime_replace_cost.rs) · [offer test](../../crates/connect-server/tests/runtime_offer_cost.rs)

| Single-Session measurement | SQL executed | Legacy append scopes × writes | Other durable DML | Elapsed |
| --- | ---: | ---: | ---: | ---: |
| One reserved move including the 200 ms tail | 105 | 2 × 1 | 6 | 357.0 ms |
| One signed offer through end and retirement, including the idle window | 658 | 5 × 1 | 12 | 297.1 ms |
| Repeat device move including the tail | 95 | 2 × 1 | 6 | 336.6 ms |
| Repeat signed offer through retirement | 644 | 5 × 1 | 12 | 281.8 ms |
| Device move after the Rust sequence change | 90 | 2 × 1 | 6 | 319.3 ms |
| Signed offer through retirement in the same batch | 420 | 5 × 1 | 12 | 266.8 ms |
| Device move with the engagement and generation checks | 90 | 2 × 1 | 6 | 333.9 ms |
| Signed offer through retirement with the same checks | 420 | 5 × 1 | 12 | 266.0 ms |

The final move returned in 133.0 ms, with a maximum public audio gap of
43.67 ms. Its 73 Store and 17 writer statements used 14,829 SQLite progress
callbacks. There were six trigger notifications and no executed trigger bodies.
The final offer used 388 Store and 32 writer statements, 52,512 progress
callbacks, 16 trigger notifications and no executed trigger bodies. Both tests
counted zero canonical fact and delivery inserts. The two-write limit applies
to each append. It cannot authorize the six or twelve additional writes.

The earlier 90-statement sample included 73 Store statements, 17 ordered-writer statements, six trigger notifications and zero trigger bodies. The SQLite progress counters recorded 13,097 and 1,732 steps respectively, or 14,829 total across one Session. The terminal reply took 117.6 ms. The largest observed public audio gap was 44.43 ms. Both server checks still rejected the legacy append destinations. These samples predate the stricter engagement check.

The repeat move used 73 Store and 22 ordered-writer statements, 14,845 SQLite progress callbacks and six trigger notifications with zero trigger bodies. The reply arrived at 134.6 ms and the measured audio gap was 42.36 ms. Both repeats failed the destination check. Neither wrote a canonical fact or delivery. These are single samples taken during development.

The first move used 15,066 SQLite progress callbacks across Store and the ordered writer. The reply arrived after 154.5 ms. Both samples used zero Store DML. The six extra move writes admitted and advanced the operation, recorded and confirmed the effect, then stored final state and outcome. The signed offer included observation requests. Six causal page reads beginning with a SQL comment were initially classified as nested SQL. The adjusted meter recognizes only the complete calibrated read. Reclassification cannot lower the executed statement count.

**Budget.** [JRN-022](connect-journal-checkpoints.json#L526) requires acceptance, issue and addressed completion. These are three appends with four INSERTs in total. The two-write ceiling applies separately to each append. [JRN-025](connect-journal-checkpoints.json#L590) also requires measuring the actual signed preparation and target effects. [JRN-027](connect-journal-checkpoints.json#L706) counts a later drain only when independently observed. It cannot modify a terminal receipt. The original two single-write scopes are legacy appends. Neither sample meets the two-table requirement.

### Decision costs

These are complete public Store decision calls on Mac arm64 with D2 using the test SQL tracer. They include admission and transaction control. The advancing branches include test-only insertion guards. Each call has two transaction controls. VM progress includes preparation. Trigger markers identify invocations. Nested traces also include non-trigger work. Time is a single instrumented observation.

| Decision | Revision | Reads | Top-level writes | Trigger markers | Other nested traces | Executed statements | VM progress | Time (µs) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Cancel | Advances | 53 | 7 | 45 | 52 | 114 | 24,482 | 19,848 |
| Cancel | Unchanged | 38 | 3 | 8 | 12 | 55 | 14,751 | 14,347 |
| Reconcile | Advances | 49 | 5 | 33 | 40 | 96 | 24,144 | 18,003 |
| Reconcile | Unchanged | 48 | 3 | 9 | 13 | 66 | 8,293 | 2,011 |

All four restart retries assert zero DML and zero write triggers. The original decision and target remain independently readable. See the [decision tests](../../crates/connect-store/tests/decision_journal.rs) and [immutable linkage review](connect-runtime-edit-plan.html#CHANGE-01). The legacy path still requires migration. Fold changes into the Rust owner, append each required checkpoint once, then publish. The two-write budget applies to a complete journal append and includes any trigger writes.

### Independent review

Both reviewers accepted the keyed DTMF witness and the cause and epoch of a disconnected appearance at source. The outstanding physical delivery tests include SIP and a resumed, authorized event cursor after loss. Two follow-up reviews checked the committed ICE backup, original status after a changed retry, and decision recovery on both revision branches. Both reviewers also verified the provisioned display-name guard. A real rename with a fresh membership epoch remains unqualified. Expiry coverage outside replacement and the purge cost remain open.

Reviewers checked the master links in both directions. The entries below record findings and follow-up work. Each link opens the applicable transaction, requirement and test references. An author cannot sign off on their own change.

| Change | Independent checks and defects found | Remaining evidence |
| --- | --- | --- |
| [11 · event order](connect-runtime-edit-plan.html#CHANGE-11) | Reviewers checked reversed clocks, gaps, rollback, restart and a one-item page. The added ceiling test distinguishes a stale lease from a different credential. | Signed reconnect after pruning. |
| [12 · commit guard](connect-runtime-edit-plan.html#CHANGE-12) | Reviewers traced the blocked shard and last-job withdrawal to the guard held through publication. | Signed call with a lost commit acknowledgement. |
| [13 · scoped identity](connect-runtime-edit-plan.html#CHANGE-13) | Review exposed the 257-key range and opposite Store admission order. Reopen rejects duplicate names and unissued owners. | Review found two retirement races. The RAM check now covers observations held across a purge, and a lost commit acknowledgement blocks disclosure until verified recovery. Verify the new RAM check and [HTTP 410 response](../../contracts/connect-uctp.md#L179) on both sides of restart. The maintenance budget remains open. |
| [14 · cancellation](connect-runtime-edit-plan.html#CHANGE-14) | Reviewers challenged current target access, concurrent registration, and generation reuse before signaling. | Recovery under changed permission and a lost acknowledgement for each route. |
| [15 · signal](connect-runtime-edit-plan.html#CHANGE-15) | Review found three missing typed signal guards. The signed submit and SIP receive paths now check the frozen chart selectors. A second review identified timed retries. | Verify no idle probes, private evidence only, absent audience and physical restart. |
| [16 · codec policy](connect-runtime-edit-plan.html#CHANGE-16) | The reviewers identified lost child correlation, silent target lookup errors, success without issue and malformed Rust references. All three languages now reject null and positional policy references. Paired transport tests require both signed wake observations. | Recheck mixed terminal states, child evidence, authority loss and restart. |
| [17 · joined display name](connect-runtime-edit-plan.html#CHANGE-17) | One reviewer checked exact identity and appearance epoch. A second found that the old directory can survive a generation bump before submission. | Test invalidation on both sides of submission and live versus resumed names. |
| [18 · retained result](connect-runtime-edit-plan.html#CHANGE-18) | Review required an installed-service comparison after 1,024 later updates in addition to the shard test. Both reviewers inspected the new restart and changed-intent assertions. | The installed-service test passed. Verify signed status separately. |
| [19 · protected descriptions](connect-runtime-edit-plan.html#CHANGE-19) | Reviewers found unprotected replacement writes, setup evidence and a concurrent activation cleanup window. | Prove restoration through candidate replacement, inventory, backup and the initial offer. |
| [20 · SDK provenance](connect-runtime-edit-plan.html#CHANGE-20) | Both reviewers checked 24 command descriptors and four continuation families. Copies and a changed retained leg previously bypassed validation. Node must retain the first observed record across export. | Signed recovery and the separate data profile still need coverage. |
| [21 · device or transport switch](connect-runtime-edit-plan.html#CHANGE-21) | Keep the healthy authorized incumbent active until exact successor readiness and atomic publication. Reviewers traced CO-R040 through CO-R046, all six start selectors and YAML-057. They identified the activation race and the interval between controller admission and target allocation. The controller generation now remains pinned throughout that interval. | Check audio before and after the cut and on target failure. A device exercise cannot qualify all provider transports. |
| [22 · departure cause](connect-runtime-edit-plan.html#CHANGE-22) | Review found that disconnect could replace an explicit cause and that a pending successor could cause a false departure. A signed envelope ID cannot serve as an original journal key. | Check the exact epoch, grace, successor, committed physical end, and restart before and after the matched fact. |
| [23 · control evidence](connect-runtime-edit-plan.html#CHANGE-23) | Review found incomplete codec comparison at the same revision, generic refusal without proof of no effect, and remembered formats published too early. | Recheck full selections and crossed responses through the normal server. |
| [24 · Session end](connect-runtime-edit-plan.html#CHANGE-24) | Two reviewers traced the held caller and deadline to the physical fence. The final group guard remains separate. | An independent adapter still needs its own durable attempt before dispatch and recovery without reissue. Local join tests cannot close that gap. |
| [25 · invitation delivery](connect-runtime-edit-plan.html#CHANGE-25) | The fixture used retired Store APIs. Review traced the new installed Rust slots to the original recipient and called out the need for a separate wrong-recipient check. | Run the signed and HTTP fixture through first delivery, replay, withdrawal and reinvitation. |
| [26 · explicit close startup](connect-runtime-edit-plan.html#CHANGE-26) | Two reviewers checked the registered subject, missing roster, startup order and zero-history capacity. The counter-test swaps two child generations with the same release count. Review found that a refused empty close could strand the room. Definite rejection now releases the reservation, and an abandoned waiter cannot abandon an enqueued close. | Production cannot yet supply the original directory. Routing an explicit close with active Sessions, addressed publication and recovery remain open. |
| [27 · server costs](connect-runtime-edit-plan.html#CHANGE-27) | Two reviewers found the whole-move cap contradicted JRN-022. They also identified a post-terminal drain fixture, a wrong-recipient counterexample and replay checks that missed unclassified SQL. The revised probe checks destination, order and the committed envelope independently, with separate accounting for setup and retirement. | The typed effect, generation, cause and full authorized audience still need to be verified against the actual writer. Both live cost checks remain open. |
| [28 · mixed transport](connect-runtime-edit-plan.html#CHANGE-28) | Signed invite and HTTP acceptance now use the installation namespace for Core. The public view keeps the business tenant. The first six cases stopped at acceptance. Five passed after correcting the binding and matching the queued replies. The last reached private audio readiness but timed out. | Use sample-based PCMU timestamps, preserve real gaps and verify target loss on each side of the cut. Repeat across actual transports. |
| [29 · uncertain outcomes](connect-runtime-edit-plan.html#CHANGE-29) | A reviewer traced the missing post-commit wake to two filters on the replacement path. Session end also omitted its wake after unresolved teardown. The test holds the finish and requires silence until commit. The connection control owner publishes status before waking readers. Both browser waits now re-read on a matching signed unknown notice and ignore crossed IDs. | Check current authorization and the exact unresolved status through a real signed reader, then verify restart without a second issue. |
| [30 · confirmed movement](connect-runtime-edit-plan.html#CHANGE-30) | Review moved approval to the final guarded commit, refused movement after close began and required rollback even if the caller selected commit on drop. The worker adopts committed original IDs before the next job. A lost acknowledgement stops the writer. | Trace the full installed route through recovery, including retirement. The old effect and operation writers still run on the server. |
| [31 · journal capacity](connect-runtime-edit-plan.html#CHANGE-31) | Independent review checked preemption, duplicate refusal and rollback. Warm holds and an immediate append reuse the same reserved capacity without an occupancy read. | The five cold reads became one statement with nine scalar counts. Review found a finish-only commit group could bypass the installation check. Every group now checks the installation. Test simultaneous admission and restart with both receipt budgets. Installation checks cover the file identity or private memory URI, activation, ordinary commits and maintenance. The service and Store recovery ledgers still need to share all outstanding promises. |
| [32 · Session invitations](connect-runtime-edit-plan.html#CHANGE-32) | Review caught a helper link that skipped extension, a changed intent in a positive Python case, and stale or mismatched signed browser results. Each variant now pins its own entry point, model action and contract declarations. | Exercise the production server under concurrent topology changes and restart. |

**December 14 · Earlier change review at `acfc236c0`.** [Ten change groups](connect-runtime-edit-plan.html#changes) map 112 changed files since `1150622b5` to the [master index](connect-top-down-validation.html). The manifest covers the product, contracts, generated SDK output and tests. The comparison rejected a new unlisted file and 43 induced edits, including a missing reverse link from a Rust function. The log checker rejected a suite total without individual names, an unrelated test, a mismatched fingerprint and five namesakes from other modules, classes or targets. The 25 regression references are separate from CO-R behavior bindings.

**Index review.** Two independent reviewers checked the corrections to SDK history and stream selection, the production authority function, the complete regression name and the HTTP completion assertions. All ten change groups matched the index. One reviewer independently reconstructed 206 links to 135 distinct targets and checked both directions. On final review, one reviewer verified all 25 references against seven logs. The second confirmed three successful runs of [RTEST-016 for CHANGE-09](connect-runtime-edit-plan.html#CHANGE-09) and checked its pinned log against the source, CSV and index. A reviewer also identified that a different module could report the same test name. The verifier now checks the runner, Rust module and Cargo target or Python module and class. The independent recheck rejected altered targets, unrelated modules and the wrong runner even with recalculated log fingerprints.

**Event waits.** The Rust operation selection passed 15 cases. The isolated Node and browser suite passed 1,335 tests and both type checks. All 241 cases in the latest Python discovery run passed. The SDK contract check found 28 shared methods and still reports the older generic Python Session result difference. Browser leases can linger for up to ten seconds after local detachment because the protocol has no explicit unsubscribe. Managed IPC and Node and Python reader timers remain open.

**Review findings.** Two reviewers independently flagged that the previous outbound policy would reject operation-only frames and that omitted scope fields could prevent delivery. The new path retains the authorized scope, compares any supplied resource IDs, and requires the original record, operation and physical reader. Other corrections cover a completion between admission and reader registration, concurrent Gets, rollback, overflow and revocation. Use [CHANGE-09](connect-runtime-edit-plan.html#CHANGE-09) and [CHANGE-10](connect-runtime-edit-plan.html#CHANGE-10) to inspect the checks. Review of an edit does not qualify it.

**Session End paths.** The expanded selection initially passed 74 of 75. The old test assumed a direct Store refusal followed by a separate two-stage operation. The [Store adapter](../../crates/connect-store/src/sessions/commands.rs#L104) now uses the [installed Session handler](../../crates/connect-service/src/session_runtime/membership_journal/routed.rs#L9). The revised [test](../../crates/connect-service/src/session_runtime/ending/tests/local.rs) checks refusal for a read-only caller, a single immediate fact for a solo end, exact replay through all three entry points and absence of a second operation row. A dispatch with a separate irreversible attempt has a different checkpoint schedule.

**Runtime verification.** The corrected selection passed all 75 service tests. All seven selected Store module cases passed in an isolated D2 copy. The ordinary integration targets passed two decision checks and one fresh installation and restart check. No full matrix, external provider or carrier load run.

**Earlier signed server evidence.** The first run encountered the earlier signed guest acceptance. The [offer replay test](../../crates/connect-server/tests/behaviour/connection_offer_replay.rs#L10) then verified that response before checking FIFO order. The current shared setup owns that check. It passed on all three subsequent local runs. A second signed QUIC reader saw the pending record, received a result-free completion notice without polling and confirmed the original ID and revision on a fresh read. HTTP returned the same completed record and revision. The manifest pins the first corrected run. All 25 named references across seven logs now have scoped passes. Reconnect, refusal parity across transports and the full Store test target remain open.

**Store qualification remains blocked.** The normal Store library test target reports 297 compiler errors in 40 files that still use retired interfaces. The isolated diagnostic compiled the same [commit and rollback tests](../../crates/connect-store/src/authority_writer_boundary/store_changes.rs) and [delivery test](../../crates/connect-store/src/peer_authority/tests/operation_delivery.rs) with unrelated tests excluded in a private copy. The normal integration checks and service runs used the integration checkout. No isolated result closes a full Store failure.

| Store source area | Compiler errors | Validation path to restore |
| --- | ---: | --- |
| Connection control | 110 | [Control and codec ownership](connect-runtime-edit-plan.html#TX-006) |
| Peer authority | 79 | [Signed admission](connect-runtime-edit-plan.html#TX-023) and [invitation decisions](connect-runtime-edit-plan.html#TX-002) |
| Session control tests | 66 | [Invitations](connect-runtime-edit-plan.html#TX-001), [changes](connect-runtime-edit-plan.html#TX-003) and [end](connect-runtime-edit-plan.html#TX-004) |
| Transitions | 16 | [Offer](connect-runtime-edit-plan.html#TX-005) and [replacement](connect-runtime-edit-plan.html#TX-009) |
| Writer boundary | 11 | [Commit uncertainty](connect-runtime-edit-plan.html#TX-027) |
| Records | 8 | [Current-authorized reads](connect-runtime-edit-plan.html#TX-020) |
| Session presence, observation, events and epoch | 7 | [Event delivery](connect-runtime-edit-plan.html#TX-022) and [recovery](connect-runtime-edit-plan.html#TX-027) |

Reproduce the full-target blocker with `cargo test --locked --offline -p connect-store --lib -- --test-threads=1 authority_writer_boundary::store_changes::tests:: peer_authority::tests::operation_delivery::`. The compiler builds unrelated library tests before applying the filters.

**December 14 · Runtime edit plan.** The [ordered edits](connect-runtime-edit-plan.html#order) cover 27 transactions, 65 checkpoint paths and twelve concrete replacements for periodic waits. Check the [event contract](../../contracts/connect-operations.md#L163) before changing a timer. The 81 proposed tests are additions to the design review. They do not bind a CO-R case.

**Focused results on the Mac with D2 build storage.** Fresh schema 156 startup passed. Both [decision journal tests](../../crates/connect-store/tests/decision_journal.rs) passed for active and terminal cancellation. A target link is written at insertion and the installed immutability trigger rejects relinking in an isolated copy. A direct unauthorized update is also denied on the original database. Operation and effect tables still receive writes. The two-write limit per append still needs verification across the full request. Five Rust client conversation tests, 751 Node and browser checks and 82 Python checks passed in their respective runs. This earlier run preceded the signed and HTTP offer check above.

**Expanded service check.** The next run passed 61 of 63. The grouped withdrawal fixture skipped publication of the accepted revision. The retained-original fixture skipped seeding the main Session from the catalog on reopen. The [withdrawal fixture](../../crates/connect-service/src/session_runtime/membership_journal/races.rs) now goes through the grouped writer. The [reopen fixture](../../crates/connect-service/src/session_runtime/membership_journal/tests/retained_original.rs) uses the startup catalog and retains exact receipt equality. The corrected selection passed 65 of 65 on December 14 before the new signed delivery work.

```sh
bash scripts/prepare-dependencies.sh
PYTHONPATH=sdk/python python3 -B -m unittest discover -s sdk/tests -p 'test_*.py' -v
cargo test --locked --offline -p connect-store --test durable_startup --test decision_journal -- --test-threads=1
cargo test --locked --offline -p connect-client --lib -- --test-threads=1 canonical::tests::sdk_worker::conversation:: sdk::conversation_commands::
cargo test --locked --offline -p connect-service --lib -- --test-threads=1 control_precommit session_runtime::replace_submit::tests session_runtime::durable_keys::tests session_runtime::offer_journal::tests:: session_runtime::membership_journal::tests session_runtime::membership_journal::races conversation_close session_runtime::membership_journal::delivery::lifecycle::reconcile final_observation_guard settled_session_decisions_require_current_http_target_access canonical_session_lifecycle::interests operation_delivery success_writes_accept_one_committing_attempt_and_one_finish local_and_authenticated_session_end_share_one_runtime_record_without_a_store_bypass
cargo test --locked --offline -p connect-client --lib -- --test-threads=1 operation_hints sdk_worker::operation_wait sdk_decisions::status_wait sdk_worker::conversation sdk::conversation_commands
cargo test --locked --offline -p connect-server --features test-support --test behaviour_connection_offer connection_offer::replay::pending_offer_replay_preserves_the_callback_record_scope_and_fifo -- --exact --test-threads=1
```

**December 14 follow-up.** The [fresh Store regression](../../crates/connect-store/tests/durable_startup.rs#L82) passes with the [real writer](../../crates/connect-durable/src/schema.rs#L71). A clean install creates the final media column without reparsing the visibility view during a rename. Existing installations keep their upgrade path. The grouped writer, journal, membership staging, control and close suites passed 33 focused cases on the Mac. In the first expanded service run, 34 of 40 passed. Six offer and lifetime fixtures still entered without their Session host. The [shared writer fixture](../../crates/connect-service/src/session_runtime/offer_journal/tests.rs#L52) now admits real membership. Repeat those cases and the new recovery tests before qualification.

**SDK checks.** Focused runs passed 82 Rust, 733 Node and browser, and 80 Python cases. Fifteen browser admission unit checks also passed. Four saved continuation fixtures survived an independent Node, Python and browser round trip. The public close path still needs a complete roster, durable child joins, verified replay and final audience delivery.

**Original failures.** On December 14, the focused service run passed 12 of 24 tests and failed 12. Serial execution of the same binary produced the same failures. This run covered the receipt change before the final historical selector exclusions. The orchestration and Session runtime suites checked those exclusions separately.

| What ran | Result and evidence |
| --- | --- |
| Replacement receipt and admission | 12 passed. The [receipt check](../../crates/connect-service/src/session_runtime/replace_submit_tests.rs#L186) verifies target ID, observed state, disposition, scope and refusal when cancellation was never registered. Independent durable replay after the target changes remains open. |
| Offer and control | 11 failed during [snapshot setup](../../crates/connect-service/src/session_runtime/durable_open.rs#L349). The [fixture](../../crates/connect-service/src/session_runtime/offer_journal/tests.rs#L41) asks for a snapshot before loading [current membership](../../crates/connect-store/src/audience.rs#L50). Start the real host with its shared writer and repeat the original signed and HTTP assertions. |
| Offline identity provisioning | 1 failed at [key provisioning](../../crates/connect-service/src/session_runtime/replace_submit_tests.rs#L523). A separate [direct open check](../../crates/connect-service/src/session_runtime/durable_keys.rs#L71) reproduced the storage failure before key assignment. Neither changing the fixture disk nor serial execution eliminated the failures. |

**Original fresh database control.** The writer opened an empty file. Opening a fresh Store at schema 155 failed with and without the transition callback. Bundled SQLite 3.46.0 reparses `visible_journal` during the [migration 012 rename](../../crates/connect-durable/migrations/012_media_reservation.sql#L4). [Durable open](../../crates/connect-durable/src/worker_open.rs#L127) runs migrations before callback registration. An isolated DDL replay failed first on `connect_session_source_v1` and then on `connect_session_original_v1`. Registering both names with their [actual arities](../../crates/connect-store/src/runtime_membership/journal_audience.rs#L14) let the DDL parse without invoking either function. That control only checked parsing. The real writer must preserve current audience checks.

Reproduce the service checks on isolated Mac fixtures after dependency preparation. The second command adds the direct open diagnostic outside the 24-test run.

```sh
cargo test --offline --locked -p connect-service --lib -- --test-threads=1 session_runtime::replace_submit::tests session_runtime::offer_journal::tests::dispatch session_runtime::offer_journal::tests::controls
cargo test --offline --locked -p connect-service --lib -- --exact session_runtime::durable_keys::tests::keys_are_assigned_once_and_carried_by_the_credential_binding
```

### Validation commands

Run from the integration checkout. The first commands check mapping integrity and induced faults. The alignment probe must pass. Strict qualification still rejects unresolved implementation and test obligations.

```sh
python3 -B scripts/check-orchestration-verification.py
python3 -B scripts/check-orchestration-contract-audit.py
python3 -B scripts/check-runtime-contract-audit.py
python3 -B scripts/check-contract-master.py --self-test
python3 -B scripts/check-top-down-validation.py --self-test
python3 -B scripts/check-runtime-edit-plan.py --diff --self-test
python3 -B scripts/check-top-down-validation.py --strict
python3 -B scripts/probe-contract-alignment.py
```

Use the Gate 6 verification Python for the schema probe. A reviewed change to the model, contracts, v3 or checkpoint schedule requires a deliberate update to the [expected links and source signatures](connect-action-expectations.json). Regeneration with `--write` cannot approve those changes. Keep the [orchestration ledger](connect-orchestration-state-machine-plan.json) authoritative for test bindings. Of 126 planned positive and counterexample cases, 121 currently lack a binding. A binding alone does not demonstrate a passing behavior.

The ledger records a digest of the review manifest. It pins the canonical VoIP 3 design, all 168 tracked contract files, the 21 action routes, v3 chart, transaction descriptions and checkpoint budgets. For a deliberate change, review the diff from the earliest affected layer, follow its dependent cases in both directions, then update the manifest and ledger digest together. The strict check reports the current open findings. Each resolution needs reviewed evidence and a corresponding change to the finding and its checks. A clean regeneration cannot close one.

Measure writes per checkpoint and total SQL per request, with reads, affected rows, controls, trigger invocations and bodies, VM steps, elapsed time, recipient and Session counts. Exercise replay, revocation, interrupted effects and lost acknowledgments at each boundary. The design ceiling applies to every append including trigger writes. Structural checks do not run the product or lift the matrix hold.
