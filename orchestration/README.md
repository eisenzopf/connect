# Connect orchestration statechart

[Browse the compiled transitions](review/index.html) or [read the transition table on GitHub](review/transitions.md). Both views, the [registry](review/registry.json) and the [region graphs](review/regions.mmd) come from [the authored chart](connect.yaml). Each carries its SHA-256.

The pure Rust reducer accepts one resolved resource footprint, a normalized event and verified facts. It returns the next state, the deciding transition or refusal and ordered effect descriptors. The caller owns identity resolution, actual authorization observations, native effects and journal writes. The packet path has no reason to invoke the reducer.

## Local component verification

Run from the workspace root after dependency preparation.

```sh
bash scripts/prepare-dependencies.sh
cargo test --locked --offline -p connect-orchestration
python3 scripts/check-orchestration-entries.py
python3 scripts/check-chart-callers.py
python3 -m unittest discover -s scripts/tests -p test_orchestration_entries.py
```

When the chart changes, regenerate the tracked review views before running the tests. The tests compare the published files byte for byte with the compiler output.

```sh
cargo run --locked --offline -p connect-orchestration --example export_review -- orchestration/review
```

[Reviewed scenarios](../docs/developer/orchestration-readiness/model-traces.json) · [Implementation plan](../docs/developer/connect-orchestration-state-machine-plan.html) · [Component results and qualification boundaries](../docs/developer/cos-02-progress.md).

## Native handoff recovery across model releases

The original handoff records the model release number and the SHA-256 of the exact chart bytes compiled into the writer. The build checks that pair against the [release catalog](native-handoff-recovery.json). Each reader accepts its own exact pair and the pairs explicitly listed as readable predecessors for native handoff history. There is no transitive compatibility inference. This decision concerns the recorded handoff witness. Current authorization and physical publication checks still apply independently.

| Compiled reader | V1 original | V2 original | V3 original |
| --- | --- | --- | --- |
| V1 | Supported | Unsupported | Unsupported |
| V2 | Supported | Supported | Unsupported |
| V3 | Supported | Supported | Supported |

V2 adds the release number to the authored chart. The [compatibility test](../crates/connect-orchestration/tests/native_handoff_model_versions.rs) compares every other chart field against the [frozen V1 source](history/v1.yaml), including all transition rows, guards, effects and wire bindings. It verifies the V1 bytes against the original CR-03 review, verifies the compiled V2 digest, and rejects swapped version/digest pairs and unreviewed edges.

V3 adds the session runtime rules the owner approved on December 13, 2026 (D1–D14, with D7 corrected so that only operations ending Unknown are re-held at restart) and the legitimate runtime transitions that V2 did not state. It changes and removes nothing: every V2 region keeps its initial state, scope and states as a prefix, every V2 event, guard, effect, fact and wire binding is byte-for-byte equal, and the 145 V2 transitions are the first 145 V3 transitions in the same order. Where an approved rule replaces a V2 rule for the same input, the V2 row stays for the existing service path and the V3 rule uses its own input name; both are listed in the [V3 change record](history/v3-changes.md). The [frozen V2 source](history/v2.yaml) is the reviewed V2 release, and the [compatibility test](../crates/connect-orchestration/tests/native_handoff_model_versions.rs) checks this superset property, which is why V3 lists V1 and V2 as readable predecessors. `scripts/check-orchestration-model.py` checks the same property against the reviewed V1 reference copy.

Nine prior V3 digests remain readable for original handoff history through the explicit `readable_original_sha256` list. The preparation release added three failure events with explicit settlement. The reconciliation release requires a matching subscription record for internal stream reconciliation. The December 14 corrections separate empty and addressed invitations, wait for joined release on explicit close, and validate control and return outcomes. Only the current V3 digest can start an owner or write a new witness.

The [chart before contact pairing](history/v3-before-contact-pairing.yaml) is readable for original handoff witnesses. The nine new contact rules select private application mutations under [TX-026](../docs/developer/validation/storage.html#TX-026). Contact state reads do not dispatch a mutation.

The [chart before late confirmations](history/v3-before-abort-applied.yaml) is readable for original handoff witnesses too. One new rule lets an operation that is being cancelled or has expired still finish as applied, when its exact confirmation arrives.

The [chart before a lost person](history/v3-before-party-gone.yaml) is readable for original handoff witnesses too. Twenty-one new rules decide what happens when a person is gone from a private consultation, as the [contract](../contracts/private-consultation.md#when-someone-is-gone) describes.

Rows 288 to 290 came next. A handoff out of a private consultation needs that Connect has heard the consultant, and a handoff whose media switch stopped half way ends the Session. The [chart before them](history/v3-before-handoff-heard.yaml) is readable for original handoff witnesses.

The [previous chart](history/v3-before-lost-calls.yaml) is readable for original handoff witnesses too. Rows 291 to 298 are the last additions. Eight new rules separate what a lost telephone call holds from its outcome. The [settlement design](../docs/developer/telephone-unknown-settlement.md), its [addendum](../docs/developer/telephone-release-addendum.md) for calls of another copy, and the [release of unanswered calls](../docs/developer/telephone-unanswered-release.md) describe them.

The compiled registry contains the full history of 298 rows. The [supersession manifest](superseded-v2-rows.json) excludes 18 V2 rows, the previous activating `session.open:solo` shortcut, fourteen previous consultation, return and handoff rows, and the previous `capacity.release` and `capacity.live` rows from runtime groups and typed steps. The resulting 263 rows are eligible for runtime dispatch. Its 21 `history_only` entries are refused by the service interpreter as well. Callers normalize the physical facts for one selector. Prior chart bytes can identify handoff evidence, never start a new owner.

The [V3 change record](history/v3-changes.md) lists each V3 addition with its approved rule or inventory row and the runtime code it states. Transitions do not carry a note field (the chart format rejects unknown fields), so each row's rule reference is kept in that record.

For the two-release Mac qualification, build an ordinary installation from the current checkout. In a second isolated checkout of the same source revision, copy `orchestration/history/v1.yaml` to `orchestration/connect.yaml` before building. Leave the release catalog as shipped. Both binaries include original-model persistence. The only chart input that differs between them is the selected release. Historical installations that predate the recorded identity require their own recovery evidence.
