# Connect orchestration implementation entry

**The reviewed product baseline is `725b8a5ea266bdc562a82aa018902c515758689c`. [COS-02 component results and working documents](../cos-02-progress.md) record local verification of the Rust reducer.** This package freezes the reviewed contract inputs for the reusable Connect orchestration library. Production implementation and subsequent qualification have their own milestones in the [task ledger](../connect-orchestration-state-machine-plan.json).

| Review | Implementer deliverable |
| --- | --- |
| CR-01, contract coverage | [Contract bindings](contract-bindings.json) tie the 168 existing artifacts and 207 UCTP clauses to 27 semantic families or 12 named boundaries. Each of the 32 differences from the documentation branch has a disposition. The manifest separates existing production symbols, historical checks and proposed test selectors. |
| CR-02, wire behavior and bounds | [Profiles](profiles.json), [typed payload schemas](wire-profiles.schema.json) and [wire examples](profile-vectors.json) specify all three approved decisions. The 67 existing envelope families retain their identities. Five negotiated extension families carry challenge, readiness, publication, receipt and takeover. |
| CR-03, executable statechart design | The [model](model.yaml), [schema](model.schema.json) and [guide](model-guide.md) define the normalized inputs, scoped regions, guard predicates, effects and outcome transitions. The [scenario traces](model-traces.json) give the expected final state and side effects across duplicate, stale, delayed and refused operations. |
| CR-04, media isolation | The [writer rules](writer-rules.json) classify the schema-135 tables and dependencies, including trigger and foreign-key effects, administration, grant expiry and native callbacks. Eleven planned integrated cases identify the actual writer barrier, media oracle and expected affected scope. |
| Verification and gate impact | [Planned proofs](planned-proofs.json) bind 126 cases to requirements. The [porting map](gate-porting.json) carries the original assertions and scope for all 93 acceptance items across Gates 1–6. [Reviews](design-reviews.json) pin the reviewed inputs. |

## First implementation packet

1. Start from the audited product revision in a separate code worktree. The documentation branch starts at `d2297bd9`. Apply the design files to the product branch without replacing its newer contract tree. Verify the source receipts first.
2. Implement COS-02 in `crates/connect-orchestration`. Use the reviewed model as the initial version of `orchestration/connect.yaml` and generate the Rust transition table from this single authored model. The reducer takes a typed event and current facts, and returns state assignments and effect requests. Drive the same scenario corpus through the Rust reducer and compare the state, effect identity, refusal and original-operation outcome at every step.
3. COS-03 verified scoped ownership and bounded effect custody on its recorded build. For further implementation the [selected strategy](../connect-session-runtime-proposal.html#selected-handoff-strategy) assigns Conversation policy to the Conversation and live topology to a Rust Session owner. SQLite retains durable intent, effect and receipt custody. COS-04 installs exact authority fences. COS-07A supplies the minimum Core/native overlap and publication primitives. COS-05 combines these through the normal Native client and server path. Use the [dependency tracker](../connect-orchestration-state-machine-plan.json) for subsequent work.
4. In that first end-to-end slice, hold terminal SQL while an authorized successor privately decodes every track required by that profile. The first signed native profile requires PCMU audio. A profile carrying both audio and video also requires a decoded video keyframe before publication. Observe the incumbent playing through preparation. Publish the new selection once, drop its first notice, recover the same switch, and measure actual decoded output. Repeat with a genuine withdrawal and verify that only the affected route stops. Retain the baseline, controlled failure and restored-positive evidence. In parallel, specify the post-commit participant-local view and preserve the full authorized topology and journal subscriptions. COS-09 compares identical cohorts and tests the slow Observer’s decoded gap before COS-10 enables the new profile.

## Local profile decisions

The initial engineering defaults are 10 seconds for preparation, 5 seconds for decoder readiness, 500 milliseconds for the old receive-only drain and 5 seconds for notice delivery. The issuer caps each by its original authority and deadline. Actual takeover can retire the old receiver sooner. A receipt confirms delivery of the notice. Evidence that the successor presented every required track can release the old receiver. Notification retries preserve the original drain deadline.

Receiver eligibility for 500 milliseconds is a maximum overlap. G6-058 continues to measure the actual audio/video gaps, source identity, frame rate, skew, duplicates, privacy and cleanup against its existing profile. Carrier sizing and tuning require deployment measurements.

## How proofs enter the ledger

Each planned case names its entry point, outcome and counterexample. Requirements involving installed SDKs also require separate consumer receipts. Tooling obligations identify the manifest, compiler or provenance check. A human reviewer signs the gate and carrier-scope decisions. COS-09 must implement evidence ingestion for each declared lane, including derived counterfactual builds and their input digests. A passing tooling check cannot close a media or installed-SDK obligation. Current product evidence fields stay empty until each actual implementation and observation exists.

## Run the design checks locally

Use a Python virtual environment with the schema-checking dependency `jsonschema==4.25.1`. Run these from the documentation checkout, substituting the path to the frozen product checkout for `PRODUCT_WORKTREE`.

```sh
python3 -m venv .local/orchestration-design-tools
.local/orchestration-design-tools/bin/pip install 'jsonschema==4.25.1'
.local/orchestration-design-tools/bin/python scripts/check-orchestration-profiles.py
python3 scripts/check-orchestration-model.py
python3 scripts/check-orchestration-contract-audit.py --source "$PRODUCT_WORKTREE"
python3 scripts/check-orchestration-start.py --source "$PRODUCT_WORKTREE"
python3 scripts/check-orchestration-verification.py
python3 -m unittest discover -s scripts/tests -p 'test_orchestration*.py'
```

The implementation-entry check validates the reviewed source, bindings and design inputs. The separate `check-orchestration-verification.py --ready` command checks product qualification and expects executed integration evidence. Focused system testing starts on the local Mac. A full serial matrix requires the owner’s separate permission.
