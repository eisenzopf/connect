# Connect orchestration: design, implementation and proof

The canonical [architecture design](connect-voip3-uctp-design.html), its five
linked diagrams and [implementation workplan](connect-orchestration-state-machine-plan.html)
are repository documents. They are not temporary test-run artifacts.
The [HTML verification dashboard](connect-orchestration-verification.html)
is generated from the existing
[task and verification ledger](connect-orchestration-state-machine-plan.json).
Do not create another independently edited status tracker.

The Connect UCTP v2 contract governs the server and SDK. COS-01 records completed specifications for VC-D03, VC-D04 and VC-D08. COS-02 and COS-03 carry scoped local component evidence. The chosen handoff strategy now has six prospective work packets for production integration and qualification. Each packet retains its assigned owner, independent reviewer and evidence boundary. [Decision 018](../decisions/018-orchestration-handoff-and-file-contracts.md) · [Selected handoff packets](connect-orchestration-verification.html#handoff-strategy-verification)

Use the [master validation index](connect-top-down-validation.html) for bidirectional links between the design, contracts, YAML rules, SDKs, server, runtime, journal and proof cases. The [numbering and maintenance guide](connect-top-down-validation.md) explains how to update it.

## What is tracked

- 63 initial design requirements, with stable `CO-Rnnn` IDs.
- 126 specified positive and causal counter-tests, not executed tests.
- The existing 10 tasks, 2 subtasks, 9 component proof specifications,
  16 vision proof specifications and RA-F01–12 failure mappings.
- Every design section, classified as an obligation mapping or source provenance.
- All 93 original acceptance items across Gates 1–6, with initial requirement
  mappings awaiting impact review, plus the separate carrier qualification scope.

Each requirement names its design section, contract sources, responsible
boundary, task/proof IDs, owner, independent reviewer, test expectations,
production bindings, evidence and decision dependencies. The COS-01 inventory preserves the 207 UCTP clause IDs and documents their reviewed scope. Production bindings and receipts remain per-requirement work. An independent reviewer must split compound obligations or add missing
rows before accepting coverage. Never silently renumber existing IDs.

## Local documentation checks

From the repository root, using Python 3.10 or later:

```sh
python3 scripts/check-orchestration-verification.py --write
python3 scripts/check-orchestration-verification.py
python3 -m unittest discover -s scripts/tests -p 'test_orchestration_verification.py'
```

These commands validate traceability, evidence provenance and generated HTML.
They do not build Connect, initialize databases, start VMs, contact providers,
run browsers or execute the media matrix. No upstream preparation is required
for these standard-library documentation checks.

`--write` regenerates only the dashboard; it does not repair stale source hashes
or promote statuses. A changed design section requires reviewing its obligation
mapping and explicitly updating the recorded digest. Update the workplan/artifact
hashes after reviewed document edits. Evidence remains invalid until rerun or
reassessed for those changed inputs. Never refresh evidence hashes to make an old
run appear current.

```sh
python3 scripts/check-orchestration-verification.py --ready
```

This is a readiness assertion, not a test runner. It intentionally fails now:
integrated production evidence, independent reviews and gate impact decisions
are pending. Even a future successful readiness check does not authorize a
matrix run, waive gate criteria or establish carrier qualification.

## Delivery loop

Use the [implementation, test and verification loop](connect-orchestration-delivery-loop.html)
for entry checks, causal experiments, integrated cohorts, independent review and
failure handling. The existing ledger owns `delivery_loop.task_execution` and
`delivery_loop.work_packets`. Component milestones are separate from requirement
verification; task dependencies must not wait for downstream integration evidence
that cannot exist until those dependencies are implemented. Detailed task outputs
and verification methods are in the generated dashboard. No packet is started by
this documentation change.

## Verifying the selected handoff strategy

The selected design gives one Rust owner authority over each live Session, keeps SQLite as the durable ledger, and sends asynchronous revision hints to authorized subscribers whose view changed. The six work packets below refine the existing 126 planned proof cases. Each packet’s fixture, positive observation, intended causal failure, restored result and promotion condition appear in the generated dashboard. [Strategy](connect-session-runtime-proposal.html#selected-handoff-strategy) · [Assigned verification packets](connect-orchestration-verification.html#handoff-strategy-verification) · [Original proof selectors](orchestration-readiness/planned-proofs.json)

| Packet | Review question |
| --- | --- |
| [COS-04](connect-orchestration-verification.html#packet-COS-04-session-authority-fence) | Does revocation withdraw exactly the affected generation while unrelated established media continues under control and Store contention? |
| [COS-05](connect-orchestration-verification.html#packet-COS-05-rust-session-handoff) | Does the signed public handoff select exactly once and recover the same original through uncertainty? |
| [COS-07A](connect-orchestration-verification.html#packet-COS-07A-media-continuity) | Which generation is audible or visible before, during and after selection, and where does a measured gap first appear? |
| [COS-08](connect-orchestration-verification.html#packet-COS-08-selective-session-views) | Who receives each signed revision hint for their authorized local or whole-Session interest, and how does a slow or reconnected reader converge? |
| [COS-09](connect-orchestration-verification.html#packet-COS-09-runtime-comparison) | Do matched, repeated observations meet the pre-agreed continuity and control criteria? |
| [COS-10](connect-orchestration-verification.html#packet-COS-10-runtime-rollout) | Can the deployment advance, stop or roll back safely, and which scopes have measured qualification? |

**Before execution.** The coordinator pins the source, dependencies, server/SDK build, statechart, signing profile, artifact identities, exact selectors, cohort schedule, sample size, fault timing and expected assertion IDs. The proof inventory retains prospective selectors for scopes awaiting qualification. The ordinary signed Native fixture already exercises two successive handoffs, using the production server and public Rust SDK. After preparing dependencies, run its exact case from the workspace root.

```sh
cargo test --locked --offline -p connect-installation-conformance --test orchestration_qualification \
  successive::co_r025_successive_signed_handoffs_keep_the_retained_physical_connection \
  -- --exact --test-threads=1
```

To run the successful two-handoff control and the seven fault cases together on the Mac, use the shared module-name prefix.

```sh
cargo test --locked --offline -p connect-installation-conformance --test orchestration_qualification \
  successive -- --test-threads=1 --nocapture
```

The cancellation case submits the signed decision before reservation and then supplies late duplex. The stale-readiness checks wait for decoded duplex on the exact candidate, then force its loss before reservation, after reservation but before the first physical attempt, and while its durable retirement is delayed. They check physical attempt counts and preserve the identity and state of any reserved intent. The three interruption cases kill a child listener before any handoff effect, after the physical switch but before it is recorded, and after its observation commits but before the Session roles are projected. Two signed endpoints in the surviving process probe the old QUIC connections across listener death and restart. Fresh signed clients restore and resubmit the original. An independent journal reader checks the recorded effect, observation digest, role epochs and completion events. A per-operation counter in each server process checks physical publication.

To run only the recorded-switch case on the Mac, first run `scripts/prepare-dependencies.sh`, then run

```sh
cargo test --locked --offline -p connect-installation-conformance --test orchestration_qualification \
  successive_interruption::co_r025_server_death_after_recorded_second_switch_before_completion \
  -- --exact --test-threads=1 --nocapture
```

Omit the selector and `--exact` to run the full signed native fixture serially. G6-058 has a separate transport matrix runner.

For the cross-version qualification on a Mac, use the following command from a
committed checkout. Set `CARGO_TARGET_DIR` and `--work-dir` to a build volume
with sufficient space. The script builds the same source with each reviewed
chart, runs both signed directions serially, and saves the binary hashes, crash
receipts and per-direction logs in a private run directory.

```sh
python3 scripts/check-native-handoff-model-recovery.py --work-dir .local/cos-05/model-recovery
```

The supported direction checks the original admission binding, the confirmed
effect, and the physical switch count. The unsupported direction also checks
the refusal on a signed read and replay, an independent operation on that
server, and a later compatible reopen of the same original.

The participant reconnection check runs separately on the Mac. Prepare the dependencies
with `bash scripts/prepare-dependencies.sh`, then select the exact case.

```sh
cargo test --locked --offline -p connect-installation-conformance --test orchestration_qualification \
  successive_interruption::co_r025_fresh_connections_resume_audio_after_recorded_switch_restart \
  -- --exact --test-threads=1 --nocapture
```

The crash falls after the second physical switch is recorded and before Session
role projection. On restart, each participant signs a fresh Connection offer in
the same Session. Compare the decoded PCMU source markers on the new Streams
with the probes on the surviving old Connections. Check the original's pinned
admission, confirmed effect, applied observation, revision and physical switch
count before and after exact signed replay. The receipt line begins with
`native-reconnect-receipt`.

To test the outgoing participant’s publishing permission at this crash boundary,
request send/receive on its fresh Connection. The signed case runs on the Mac.

```sh
cargo test --locked --offline -p connect-installation-conformance --test orchestration_qualification \
  successive_interruption::co_r025_outgoing_sendrecv_reconnect_while_handoff_unknown \
  -- --exact --test-threads=1 --nocapture
```

Compare the role captured in the physical switch with the Session role stored at
reconnect. Inspect the server-selected stream direction, the signed receiver
subscriptions and the outgoing source markers decoded at each receiver. Exact
replay must preserve the original operation and its physical switch count.
The receipt line begins with `native-sendrecv-reconnect-receipt`.

To check publication after the Session owner commits the outgoing participant’s
Observer role, run the following Mac case.

```sh
cargo test --locked --offline -p connect-installation-conformance --test orchestration_qualification \
  successive_interruption::co_r025_committed_outgoing_observer_on_active_and_fresh_connections \
  -- --exact --test-threads=1 --nocapture
```

The signed case first submits a stale topology revision. That update must fail
while the outgoing participant is still audible to both subscribers. It then
commits the Observer role at the current revision. Verify that the acknowledged
role matches the stored membership and that neither receiver decodes any
source marker generated after acknowledgment, on the active connection or a
fresh send/receive connection. Each phase records the Observer’s incoming
audio and the audio exchanged between the other two peers. Exact replay must
preserve the original handoff’s confirmed effect. The receipt line begins
with `native-committed-observer-receipt`.

The Store regression checks a retained packet grant, a grant installed after
demotion, the listening direction, an unrelated route, and a later promotion.

```sh
cargo test --locked --offline -p connect-store --lib \
  connection_control::tests::handoff_custody::installed_routes::committed_observer_fences_existing_and_reinstalled_rtp_publish_routes_only \
  -- --exact --test-threads=1
```

Confirm the executable lists the exact selector and that one test actually ran. Preserve the normal-build artifact identity for the positive and restored observations. A case requiring mutation can use an isolated derived artifact or a phase-specific fault at a real production boundary. Record its digest, injection, expected assertion and actual failure. An unrelated timeout cannot supply a causal negative.

**Measure the same events.** Freeze the three-party PCMU media workload plus four signed control-only members. For the participant-local byte oracle, reconcile seven signed barriers to per-recipient write completions, original signed frame lengths and measured UDP payload totals. Add whole-Session interest as a separate case. For media use source and generation identities to connect submission, relay and receiver decoding across the physical cut. Record control-ready-to-publication, SDK-to-publication, SDK-to-terminal, first decoded duplex, the continuing Observer gap and distinct markers. A playout claim requires a playout observation. The pilot’s slow application reader and a saturated transport writer exercise different boundaries.

**Promotion decision.** Compare the agreed configurations serially on the Mac using balanced order and independent Session state. Have the owner and reviewer freeze a continuity tolerance, estimator, confidence rule, workload and stopping rule before results are visible. A missing receipt, an unexplained widening outside that tolerance, or an inconclusive comparison keeps default rollout open. Preserve every attempt in the existing ledger. Scope 100,000 resident Sessions, active media, carrier failover and G6-058 separately. The full matrix requires explicit owner approval. [Matched pilot results](connect-native-session-handoff-pilot.html#selective-delivery-results) · [Capacity proposal](connect-session-runtime-proposal.html#latency-and-capacity-proposal)

## Advancement rules

1. **Specified:** behavior, positive and counterexample expectations, boundary,
   owner and reviewer are recorded. A planned test has `binding: null`.
2. **Implemented:** `production_bindings` names real repository `path`, `symbol`,
   `boundary` and normal `entry_point`. Source text must contain the symbol.
3. **Wired:** every test has an actual repository `path`, executable `selector`,
   local invocation `command` and a specific `assertion_id` present in that source.
   Source presence is a structural check; the reviewer must establish that the
   ordinary SDK/server route actually reaches it. Inventory production entries
   independently; do not infer completeness from the ledger itself.
4. **Verified:** each case has integrated normal-entry evidence with an independent
   accepted review tied to the exact evidence IDs. Positive cases pass;
   counterexamples fail at the intended assertion. Startup failure or an unrelated
   timeout cannot satisfy the causal negative. Component results remain supporting
   evidence in their existing task records and do not close requirements.

A causal negative uses a declared immutable fault injection or restores the
specific boundary in an isolated derived build, never the shared working tree. Record the patch/injection digest in
the evidence inputs, then restore the fix. Do not ship the counterexample. Pair it with a positive and restored-positive
attempt, preserving all three identities and the exact perturbation. The current
checker compares evidence inputs to the working candidate; a separately built
counterfactual must not be laundered into that schema by replacing its hashes.
COS-09 must implement and test explicit baseline/derived-build validation before
those derived-build receipts can close a requirement. An immutable runtime
injection can share the baseline inputs while recording its actual configuration.
Do not weaken acceptance thresholds to make the positive pass.

## Evidence format

Add evidence to `verification.evidence_records` and reference its ID from the
requirement. Each record needs:

- `id`, `requirement_id`, `case_id`, `level: integrated-normal-entry`,
  `outcome: pass` or `expected-failure`, and the actual `observed_assertion`.
- Full `source_commit`, `executed_at`, declared `profile` and `binary_identity`
  (including browser/native helper versions when applicable).
- `dependency_digest` for `dependencies/source-lock.json`, nonempty `model_paths`,
  and `model_digest` computed as SHA-256 of Python `json.dumps` with `sort_keys=True`
  over the map of model paths to current SHA-256 digests.
- `input_sha256`: all relevant contract, production, test, model, fixture,
  dependency and injection inputs. The checker requires each requirement's
  declared contract/production/test inputs and source lock; additional recorded
  inputs are also verified. `design-section:<id>` contains the digest of that
  exact section's inner HTML. The independent reviewer checks input completeness.
- Repository-relative `summary_path` and `summary_sha256` for a sanitized evidence
  summary with command, injected boundary, decoded-media/quality measurements,
  intended assertion result and cleanup outcome. Keep private/raw logs under
  ignored `.local/`; summaries should identify their retained evidence bundle
  and digest without secrets or machine-specific public links.

The requirement's `review` needs `reviewer`, `decision: accepted`, `reviewed_at`
and exactly the accepted `evidence_ids`. The reviewer must differ from the author
and match the assigned reviewer. Role names are accountability metadata, not
cryptographic signatures; this checker cannot establish that a human or agent
actually reviewed the evidence. Review the attached receipts and code.

The checker refuses unknown IDs, missing positive/counter-tests, missing paths
or source selectors, stale relevant inputs, mismatched outcomes/assertions,
self-review, unreviewed contract changes, orphan evidence and stale generated
HTML. It does not prove native behavior, execute the tests, discover every
production ingress or replace the future model compiler/wiring checker.

## Gate reassessment policy

**Gate 6 remains the current product and acceptance contract.** This redesign
changes the implementation strategy; it does not reset its task IDs, erase its
failures, approve new wire semantics or reduce its acceptance criteria. G6-058
matrix qualification and G6-094 independent conformance retain their existing
scope and dependencies. The approved readiness/release, receipt recovery and file-reference directions
need exact contract specifications and independent review before their implementation.

**Review all gates for impact, then requalify affected behavior.** Preserve Gates
1–5 evidence for the exact versions/platforms/profiles it tested. Do not transfer
those passes to the redesigned runtime. Because this change spans authority,
state, SDK ingress and media, broad regression qualification is expected; the
impact register is not a pretext for avoiding it. All 93 exact acceptance IDs are inventoried now with initial requirement mappings.
At COS-01, port the original test selectors to the affected current production
bindings and obtain independent impact review. At COS-09/10, verify current equivalents
through supported current APIs. Do not recreate obsolete pre-alpha compatibility.

For each acceptance item record unchanged-with-rationale, affected-needs-rerun,
requalified-with-evidence, or explicitly superseded by an approved contract
change. Unknown impact means further investigation or broader qualification,
never an assumed pass. Unchanged acceptance requires a reviewed dependency
argument; changed evidence requires new results. A gate cannot be declared
qualified on the new runtime while required affected obligations remain open.

The dashboard starts all six gate assessments as `impact-review-required` with
preliminary coverage areas. Exact acceptance IDs and initial requirement mappings are populated from the
original gate records. Test bindings, impact decisions and new runtime evidence
remain pending rather than invented. During implementation, the coordinator maintains
these entries alongside requirement status and the existing gate ledgers.
Historical gate ledgers are not rewritten by this design preparation.

**Carrier deployment is separate.** Declare capacity/latency objectives, load and
soak, supported-protocol interoperability, node/process failure, ownership fencing,
durable failover, security and operational tests. A local 32-cell matrix pass
alone does not qualify a carrier deployment. Keep those gaps visible.

## Repository and review workflow

Keep the design at `docs/developer/connect-voip3-uctp-design.html` to preserve its
stable path and anchors. README, the architecture guide and contributor
instructions link to it. Update design, contract mapping, tasks, proof bindings
and the generated dashboard in the same change whenever their meaning changes.

The documentation PR is based on `d2297bd9` and carries no pending product changes
from audited source `725b8a5e`. Portable source receipts retain audit identities;
they do not assert that current main contains that product implementation.
Product porting/integration still belongs to the workplan and must be verified.

Only local documentation-tool tests run for this PR. Its commit uses `[skip ci]`
to suppress automatic push/pull-request workflows under the owner's local-only
execution direction; see [GitHub's documented skip semantics](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/skip-workflow-runs).
No merge or release is implied. Future implementation and test authorization
must follow the current owner instruction, with the full matrix separately
approved.

The ledger records the owner’s decision and the independent review of its specification separately. VC-D03, VC-D04 and VC-D08 each have an approved decision, a complete specification, a repository reference and a named reviewer. Runtime qualification requires implementation evidence for each obligation.


## Contract investigation and detailed implementation

The [bidirectional register](connect-contract-master.html) opens at the [action view](connect-contract-master.html#actions). Use the [SDK paths](connect-sdk-routes.json) and
[findings](connect-contract-gaps.json) as the structured inputs for this checkpoint.
The [CSV](connect-contract-master.csv) has the same identifiers as the page.
A call row identifies a source location on a traced route. Its position is a
review sequence, including conditional branches, setup and response paths.
The reverse view groups by function label and module. Scope associations are
candidates, including SQL references in shared helper bodies. A missing static
reference cannot establish that a table is unused.

The [SDK transaction list](connect-journal-validation-plan.md#sdk-transactions)
and [interactive SDK view](connect-contract-master.html#sdk) show the 28 frozen
methods in contract order. The checker compares the displayed list with the
frozen targets, commands, awaited results and reviewed primary assignments.
`--write` refreshes only the marked table and coverage text inside the plan.
Use [SDK declarations](connect-contract-master.html#bindings) for additional
entry points and profile-specific behavior.

Follow the [top-down plan](connect-journal-validation-plan.md). The
[action expectations](connect-action-expectations.json) pin model scope,
reviewed contract files, SDK command and result shapes, chart and checkpoint
signatures. Review the affected promises before changing any fingerprint.
The [journal map](connect-journal-checkpoints.json) is checked against all
27 groups. The [checkpoint CSV](connect-journal-checkpoints.csv) lists each
point once. For a branch sum `writes_here`, not the repeated branch totals.
A no-append branch has one zero row. Never total alternative branches or mix
an example with its component steps.

The [transaction review](connect-contract-master.html#transactions) groups SDK
source sites by stage and separates setup, alternate branches and effects. The
[comparisons](connect-contract-master.html#savings) identify specific branches,
likely savings and the behaviors that must survive. Review the
[structured input](connect-transaction-review.json) and
[CSV](connect-transaction-review.csv) together. The CSV joins each Site to
its Proposal IDs. Group and Gap rows use the same transaction keys. Some sites
have multiple proposals. Every site requires an explicit treatment and guard.

1. Start from the [model actions](connect-contract-master.html#actions). Use
   the first affected layer on each gap to find where a decision is needed.
   Follow the contract and actual v3 selection through server ownership and
   the public SDK. Document cross-cutting work and deliberate exceptions.
2. Trace back from the client result through its producer and persistence to
   the rule and contract. Test the failure case and restart under changed
   authority. Preserve original gate IDs and independent reviews.
3. Compare identical workloads, isolating setup, warm and cold reads, fresh
   commits, retries and recovery. Include fanout and number of Sessions.
   Record SQL reads, data writes, controls, affected rows, triggers and their
   bodies, VM steps and elapsed time by phase and across the entire command.
   Check the maximum of two data statements per journal append independently.
   Do not sum overlapping alternatives or mark static savings as measured.

Each stage ends at the inclusive site number in the ordered SDK route.
The route hash covers the complete ordered chain encoded with sorted JSON
keys and compact separators. Revisit sites and their decisions before changing
the hash. The original route and review remain separate inputs.

Run the source checks after preparing the pinned dependencies. Use the Gate 6 verification environment with `jsonschema` for the master self-test and the shape probe.

```sh
python3 -B scripts/check-contract-master.py --self-test
python3 -B scripts/check-contract-master.py --strict
python3 -B scripts/probe-contract-alignment.py
```

Two more checks compare the reviewed files with the source text:

```sh
python3 -B scripts/check-source-ref-texts.py
python3 -B scripts/check-chart-callers.py
```

The first one reports every `file:line` reference that no longer names the line
that was reviewed. Move such a reference with `scripts/reanchor-source-refs.py`,
or review the new line, and only then record it with `--accept`. The second one
reports each v3 event and generated runtime type that no server code uses and
that `docs/developer/connect-chart-callers.json` does not list with a reason. A
rule without a caller is not proven, however many tests run the chart itself.

The master self-test checks coverage, source fingerprints, JSON pointers and deliberately broken mappings. It runs `scripts/check-contract-fields.py` to exercise schema examples, counterexamples and dispatch samples. These structural checks cannot qualify live encoders or transport behavior. The strict check
also rejects unresolved findings and missing qualification. The final probe uses
the Gate 6 verification environment with jsonschema. It compares current source
payloads and the HTTP request schema with their consumers. Exit 1 reports
disagreements. Exit 2 requires a probe update. The shape probe now passes. Strict qualification remains
open for implementation gaps and unbound tests. Review affected references, case IDs, counter-tests and
scope before using `--write` on the mapping checker. This refreshes the HTML
and all three CSV files together. Keep this historical checkpoint distinct from future gate
acceptance.

The ledger pins the validation manifest, which covers every tracked contract,
action link, chart and transaction budget. Review a proposed change at its
origin and compare the affected cases before updating that fingerprint.
`--strict` reports the open baseline. Resolving it requires an evidence review
and updating the recorded findings. Regeneration never promotes a finding.

The [December 14 runtime audit](connect-runtime-contract-audit.html) compares
product `950e310f6` with the current contracts, v3, scoped model actions and the
migration targets. It preserves the original audit below. Run
`python3 -B scripts/check-runtime-contract-audit.py` to check the source map,
references and generated report. Review any changed observations and their source
revision before using `--write`. Keep gate and proof status in the existing ledger.
The review inventory and proposed counter-tests confer no qualification.

The [contract audit](connect-orchestration-contract-audit.html) fingerprints all 168 audited contract artifacts and preserves all 207 UCTP clause IDs. The [implementation specification](connect-orchestration-implementation-details.html) records proposed transition rules, wire-profile drafts, native boundaries, source modules, implementation tasks and failure injections. These are source/design records, not runtime qualification. Broad prose-section candidate mappings are labelled; independent rule/writer review remains explicit.

Regenerate and check these documentation artifacts locally:

```sh
python3 scripts/render-orchestration-contract-audit.py
python3 scripts/check-orchestration-contract-audit.py
python3 -m unittest discover -s scripts/tests -p 'test_orchestration*.py'
```

Use `--source /absolute/path/to/audited-worktree` on the audit checker to recheck receipt hashes and excerpts against the frozen implementation source. It does not build or run product tests. The source worktree and documentation main baseline intentionally differ; the 32 contract deltas require explicit reconciliation before runtime migration.


## Starting the implementation

The [reviewed implementation entry](connect-orchestration-readiness.html) records the original COS-02 start conditions. The [selected handoff packets](connect-orchestration-verification.html#handoff-strategy-verification) show the subsequent work and its verification criteria. The [entry package](orchestration-readiness/README.md) contains source reconciliation, the executable design model, profile defaults, writer policy and the original gate porting scopes. The start checker validates design inputs. The separate product readiness check continues to require observed product evidence.
