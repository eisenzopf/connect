# Connect orchestration statechart

[Browse the compiled transitions](review/index.html) or [read the transition table on GitHub](review/transitions.md). Both views, the [registry](review/registry.json) and the [region graphs](review/regions.mmd) come from [the authored chart](connect.yaml). Each carries its SHA-256.

The pure Rust reducer accepts one resolved resource footprint, a normalized event and verified facts. It returns the next state, the deciding transition or refusal and ordered effect descriptors. The caller owns identity resolution, actual authorization observations, native effects and journal writes. The packet path has no reason to invoke the reducer.

## Local component verification

Run from the workspace root after dependency preparation.

```sh
bash scripts/prepare-dependencies.sh
cargo test --locked --offline -p connect-orchestration
python3 scripts/check-orchestration-entries.py
python3 -m unittest discover -s scripts/tests -p test_orchestration_entries.py
```

When the chart changes, regenerate the tracked review views before running the tests. The tests compare the published files byte for byte with the compiler output.

```sh
cargo run --locked --offline -p connect-orchestration --example export_review -- orchestration/review
```

[Reviewed scenarios](../docs/developer/orchestration-readiness/model-traces.json) · [Implementation plan](../docs/developer/connect-orchestration-state-machine-plan.html) · [Component results and qualification boundaries](../docs/developer/cos-02-progress.md).

## Native handoff recovery across model releases

The original handoff records the model release number and the SHA-256 of the exact chart bytes compiled into the writer. The build checks that pair against the [release catalog](native-handoff-recovery.json). Each reader accepts its own exact pair and the pairs explicitly listed as readable predecessors for native handoff history. There is no transitive compatibility inference. This decision concerns the recorded handoff witness. Current authorization and physical publication checks still apply independently.

| Compiled reader | V1 original | V2 original |
| --- | --- | --- |
| V1 | Supported | Unsupported |
| V2 | Supported | Supported |

V2 adds the release number to the authored chart. The [compatibility test](../crates/connect-orchestration/tests/native_handoff_model_versions.rs) compares every other chart field against the [frozen V1 source](history/v1.yaml), including all transition rows, guards, effects and wire bindings. It verifies the V1 bytes against the original CR-03 review, verifies the compiled V2 digest, and rejects swapped version/digest pairs and unreviewed edges.

For the two-release Mac qualification, build an ordinary installation from the current checkout. In a second isolated checkout of the same source revision, copy `orchestration/history/v1.yaml` to `orchestration/connect.yaml` before building. Leave the release catalog as shipped. Both binaries include original-model persistence. The only chart input that differs between them is the selected release. Historical installations that predate the recorded identity require their own recovery evidence.
