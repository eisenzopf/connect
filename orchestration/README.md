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
