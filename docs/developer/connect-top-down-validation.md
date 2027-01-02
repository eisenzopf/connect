# Connect master validation index

[Runtime and journal edit plan](connect-runtime-edit-plan.html) · [Review every numbered item](connect-top-down-validation.html) · [Download the cross-reference](connect-top-down-validation.csv) · [Implementation plan](connect-journal-validation-plan.md) · [Evidence ledger](connect-orchestration-state-machine-plan.json)

Start at a VoIP 3 action, follow the governing contract and selected YAML rule, then check the SDK request and observed result through the real server. Start at a Rust function or SQL operation to audit the same path in reverse. Scope links identify what to inspect. A passing case needs a real execution trace, its refusal or recovery case and independent review.

## Reading the identifiers

Use the same identifier in a review comment, a test description or a link. A document code identifies the authority and a number identifies the item. The [ID register](connect-validation-ids.json) retains each published number across edits and reordering. Use the existing contract, gate, rule and failure identifiers alongside these codes. Source line numbers only help navigation.

| Code | Source and responsibility |
| --- | --- |
| NOUN, DES, VC-D, ADR | The model nouns, design sections and approved decisions explain scope. |
| VOIP | [VoIP 3 actions](connect-voip3-uctp-design.html#verbs) define what a participant can do. Preserve the existing VC decisions and proofs. |
| CO-R, COS | [Requirements, owners, tests and independent review](connect-orchestration-verification.html) govern acceptance. |
| C001 … | Each file under [contracts](../../contracts/) has its own code. The second number identifies an indexed clause, section, declaration, schema, vector or fixture. |
| WIRE, U6-REQ, HTTP | [UCTP](../../contracts/connect-uctp.md) and the [server endpoint inventory](../../contracts/http-endpoints.json) govern wire scope, correlation and refusals. |
| YAML, EVT, GRD, EFF | [YAML v3](../../orchestration/connect.yaml) alone defines executable rules, signals, guards and effects. Preserve retired rows for history and exclude them from runtime selection. |
| REG, FACT, TYPE, BIND | State regions, facts, types and wire binding metadata describe the chart inputs. |
| SDK | [Shared SDK specification](../../contracts/sdk-gate-6-api.json) defines methods, command types, mutation IDs and results. Verify per-language and specialized paths independently. |
| TX, JRN | [Transaction groups](connect-contract-master.html#transactions) and [journal paths](connect-contract-master.html#checkpoints) define the Rust owner, append boundaries, evidence and SQL budget. |
| RUST, VAR, ADP, BRG | Rust SDK handles, specialized variants, transports and managed adapters. |
| STEP, RS, TS, PY | Reviewed route positions and actual Rust, TypeScript and Python functions. A historical name points at its replacement. |
| SQL, DDL | Referenced tables and the migration or inventory that declares each one. A table without a traced caller still requires a writer audit. |
| PROD, EVID, FAIL | Production bindings, evidence and original failures in the verification ledger. |
| OPS | [Runtime ownership and journal checkpoints](../../contracts/connect-operations.md#L313) govern every transaction, including internal workers and adapters. |
| G1 … G6 | Gate acceptance items retain their original IDs and historical evidence limits. Require requalification for changed paths. |
| ALIGN | [Findings](connect-contract-master.html#gaps) point to the earliest layer to correct. Priority and evidence come from the existing review register and orchestration ledger. |
| CHANGE | [Change review](connect-runtime-edit-plan.html#changes) connects edited files to applicable transactions, requirements, runtime obligations, SDK methods, findings and indexed functions. |
| RTEST | A named regression in source. Only recorded execution establishes its outcome. |

## Required checks for every applicable path

| Item | Invariant | Counterexample to exercise |
| --- | --- | --- |
| [OPS-001](../../contracts/connect-operations.md#L320) | Rust owns live state and indexes. | Remove access to legacy tables during a live read. No result cache may mask a dependency. |
| [OPS-002](../../contracts/connect-operations.md#L327) | One immutable fact INSERT plus at most one batched delivery INSERT per append, including trigger work. | Fail the second INSERT. Neither batch may persist. Compare one recipient with many. |
| [OPS-003](../../contracts/connect-operations.md#L338) | Publish the Rust change and issue the receipt after confirmed commit. | Lose the commit acknowledgement and retry the same logical ID. |
| [OPS-004](../../contracts/connect-operations.md#L345) | Split only at distinct decision or physical evidence boundaries. | Interrupt between issue and observation. Recover without a second dispatch. |
| [OPS-005](../../contracts/connect-operations.md#L355) | Validate the correlated physical witness and YAML disposition before commit. | Deliver a stale generation, refusal or unknown outcome. |
| [OPS-006](../../contracts/connect-operations.md#L365) | Authorize at admission, allow at most one fresh precommit check and fence revocation immediately. | Withdraw authority while jobs share a pending commit. |
| [OPS-007](../../contracts/connect-operations.md#L376) | Rebuild from the ordered journal before admission. | Reopen after eviction, missing evidence or an unsupported version. |
| [OPS-008](../../contracts/connect-operations.md#L386) | Keep protected bytes out of general journal fields. | Inspect retained facts, receipts and logs after restart. |
| [OPS-009](../../contracts/connect-operations.md#L394) | Record Sessions, recipients, elapsed time, reads, writes, trigger work and VM steps per append and for the full operation. | Vary fanout and compare distinct paths without summing alternatives. |
| [OPS-010](../../contracts/connect-operations.md#L226) | Wait on registered wakes and actual deadlines. | Drop a hint or race subscription with publication. No periodic probes or lost completion. |

## Validation order

Review an item's approved meaning and all affected variants before editing the downstream owner. Correct P1 findings before P2 except for dependencies needed to exercise a P1. Preserve the original failure, bind the positive and counterexample cases and compare precommit, publication, restart and SDK observations. A source edit alone leaves behavior unqualified. Gate 6 matrix execution and publication require separate approval.

## Using the edit plan

The [transaction map](connect-runtime-edit-plan.html#transactions) gives each numbered transaction a primary implementation stage, named owner, removal list, checkpoint rationale and three proposed regression cases. Search for an ALIGN, SDK or transaction code. Follow a path to its card and return via the TX number. Every card inherits [common checks](connect-runtime-edit-plan.html#proof) and [event-driven waits](connect-runtime-edit-plan.html#waits). The [edit source](connect-runtime-edits.json) holds proposals. The validation register and verification ledger remain authoritative for identity and qualification.

## Linked chapters

[Model](validation/model.html) · [Contract library](validation/contracts.html) · [UCTP and HTTP](validation/wire.html) · [YAML v3](validation/rules.html) · [SDK](validation/sdk.html) · [Transactions](validation/storage.html) · [Source functions](validation/code.html) · [Verification](validation/proof.html)

For a complete example, follow [VOIP-007](validation/model.html#VOIP-007), [WIRE-013](validation/wire.html#WIRE-013) and [SDK-007](validation/sdk.html#SDK-007). Inspect the same invitation from [Rust](validation/code.html#RS-053), [Node](validation/code.html#TS-013), [browser](validation/code.html#TS-014) or [Python](validation/code.html#PY-007).

[Revision 7](../../contracts/sdk-gate-6-api.json#/session_codec_reconciliation) exposes a separate codec operation on the Session receipt. The [policy](validation/sdk.html#SDK-014) is unchanged by later physical outcomes. Follow the saved reference to [status](validation/sdk.html#SDK-022) or [cancel](validation/sdk.html#SDK-023). The operation has no SDK submission method. All 24 shared mutation descriptors and the server-created descriptor link to each language declaration. The master validator checks each route in both directions.

The three revision 6 additions have separate routes for [close](validation/sdk.html#SDK-026), [history](validation/sdk.html#SDK-027) and [reporting a read](validation/sdk.html#SDK-028). An ordered route includes conditional branches. A browser call does not pass through the Node helper. History does not generate a read receipt.

For a change review, look up the requirement and its counterexample, inspect the active YAML selector and the exact SDK or service entry point, then open its primary transaction. Check each journal path independently. Follow the function links back to the same method and action. Read the [latest recorded results](connect-journal-validation-plan.md#service-verification) before deciding whether the case has behavioral evidence.

## Reviewing a change

Under [SDK-007](validation/sdk.html#SDK-007), select [VAR-004](validation/sdk.html#VAR-004) to open a Session or [VAR-005](validation/sdk.html#VAR-005) to extend one. Each variant leads to its declarations, public entry points, UCTP command and applicable v3 rules. [CHANGE-32](validation/proof.html#CHANGE-32) links the positive and refusal cases for both. The shared command name alone cannot distinguish an omitted revision from an explicit zero.

Open [CHANGE-09](validation/proof.html#CHANGE-09) to follow a signed operation wake. Start with [Operation.status](validation/sdk.html#SDK-022), inspect the read and notice transactions, then check the admission, delivery and publication functions. Return from any listed function to its change group. The group links to the actual tests. Check the [executed results](connect-journal-validation-plan.md#service-verification) and remaining evidence before making a qualification decision.

The [change manifest](connect-runtime-change-review.json) records the reviewed integration baseline and the SHA-256 of each changed file under `contracts/`, `orchestration/`, `crates/` and `sdk/`. It includes generated SDK outputs and tests. Use `--diff` from a checkout containing the baseline commit. This compares tracked, staged and new unignored files to the recorded inventory. A source change must be inspected against the linked transactions, tests and obligations before updating its digest. For a deletion, retire or redirect the affected source references and explicitly update the baseline after review. Keep the original evidence and published numbers.

1. Find each changed path in `git diff --name-status 1150622b5 -- contracts orchestration crates sdk` and check `git ls-files --others --exclude-standard -- contracts orchestration crates sdk`.
2. Verify applicability from the action through the contract and active selector, including any transaction without an SDK method. Review the reverse path. Use `shasum -a 256 <path>` on the inspected file. List the exact tests and scope still to be verified.
3. Regenerate the source index and run the checks below. Confirm tests with actual behavior and a second independent review. Keep unexecuted cases, refusals and failures visible.

### Checking a batch

Select change groups in the [edit tracker](connect-runtime-edit-plan.html#changes).
The following command checks the current source against the index, then prints
test commands for device movement, handoff and journal sequence ownership.

~~~sh
python3 -B scripts/check-runtime-edit-plan.py --diff --batch CHANGE-21 CHANGE-30
~~~

The generator uses the same module, target, class and browser variants as the
receipt verifier. Shared cases appear once. It groups Rust tests by crate and
uses exact test names. Review the printed selection before running it on the
approved host with the configured build directory on D2. Use a single
build queue for each Cargo target directory. SDK tests use the repository's
built TypeScript package and the local Python package.

The command only prints a selection. It grants no matrix or provider approval.
Rust still compiles the complete selected targets. An obsolete Store fixture
can stop a library test target at compile time. Record any isolated run and
omitted fixtures separately. Keep release qualifications and full-suite
results separate from the focused runs. Check every expected ID against its
test output, including empty filters, ignored cases and failures.

### Checking recorded results

The manifest lists run scope, source hashes for every associated change group, names, outcomes and a SHA-256 fingerprint of each executed log. The log contents stay under ignored `.local/`. An ordinary check verifies the manifest against the numbered index. Add `--log RUN FILE` to verify a local log against its fingerprint and match individual test names and outcomes. Repeat that option for additional runs. For example, use `--log client .local/client.log` with the original Rust client log. A new run needs its own fingerprint. Check Rust module paths and Cargo binaries against the source declarations. For Python, record the discovery module and test class. The verifier rejects a runner that disagrees with the source extension and ignores same-named tests from other modules or targets. Confirm all four combinations for the parameterized browser test before recording a pass.

The `inputs_sha256` field covers files in the associated review groups. It cannot establish which sources were compiled. Record exclusions or modified fixtures in the run scope and check the actual build inputs separately.

A reference is counted once by its numbered declaration. This differs from the test runner count. Read the execution scope before applying a result to a different build, platform or transport. The [qualification ledger](connect-orchestration-verification.html) controls the original acceptance cases.

## Maintenance

Run from the repository root. The normal integrity check uses the committed function index and verifies its source fingerprints. The first command checks references and deliberately breaks sample mappings in memory. The strict command also checks qualification and will fail while findings and planned cases remain open.

```sh
python3 -B scripts/check-top-down-validation.py --self-test
python3 -B scripts/check-runtime-edit-plan.py --diff --self-test
python3 -B scripts/check-top-down-validation.py --strict --sdk-results .local/gate-6/sdk-011
```

For regeneration after reviewing the existing [master links and source references](connect-orchestration-verification-guide.md), first regenerate the underlying contract register. A new canonical item needs an explicit number allocation. Review additions to the number register before committing. Never recycle an issued number.

```sh
python3 -m pip install -r scripts/validation-requirements.txt
python3 -B scripts/check-runtime-writer-inventory.py --write --self-test
python3 -B scripts/index-validation-functions.py --write
python3 -B scripts/check-top-down-validation.py --write --allocate
python3 -B scripts/check-runtime-edit-plan.py --diff --write --self-test
python3 -B scripts/check-top-down-validation.py --self-test
```

The function index checks the writer inventory before indexing. Use the same Python environment for both scripts and review changed writer ownership in the [writer inventory](connect-writer-inventory.html).

The syntax index covers the reviewed references, including the shared SDK and server routes. It records enclosing definitions and calls at the cited lines. It does not infer runtime dispatch from matching names. Implementation steps, document pointers and shared scope remain separate from executable behavior. The strict check follows the ledger and rejects unqualified work.

Strict verification checks the G6-070 evidence from the same clean commit. Preserve the
installed Node files, package archives, Linux executables, result table and per-test logs
under the run directory. The frozen API records the specification at approval. Its historical
flags stay unchanged. See the [v0.1.1 release checks](../releases/v0.1.1.md).

## Runtime workstreams

The [runtime evidence page](connect-runtime-workstreams.html) joins the 14 migration workstreams to the 27 transactions and the original 254 outstanding checks. A listed transaction must have a reviewed path through a selected RTEST. The [supplemental register](connect-runtime-supplemental.json) tracks additional tests without renumbering older evidence.

Run `python3 scripts/check-runtime-workstreams.py` after regenerating the master and top-down index. Use `--log-dir` with the local proof directory to verify exact Cargo binaries, module paths, results, runner lists and log fingerprints. `--write` regenerates the linked report after review. Raw logs stay outside the repository.
