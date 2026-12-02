"""Emit step-by-step expectations from the reviewed Python interpreter for Rust tests."""

import json
import runpy
import sys
from pathlib import Path


def main():
    root = Path(sys.argv[1])
    checker = runpy.run_path(str(root / "scripts/check-orchestration-model.py"))
    model, audit, proofs = checker["load"]()
    index = checker["compile_model"](model, audit, proofs)
    traces = checker["read"](checker["DIRECTORY"] / "model-traces.json")
    # Check the human-reviewed expectations before exporting any oracle results.
    checker["validate_traces"](model, index, traces)
    cases = []
    for case in traces["cases"]:
        overrides = case.get("initial", {})
        state = {name: region["initial"] for name, region in model["regions"].items()} | overrides
        steps = []
        cases.append({"id": case["id"], "overrides": overrides, "initial": state, "steps": steps})
        facts = traces["facts"] | case.get("facts", {})
        for step in case["steps"]:
            event = step["event"]
            fields = model["events"][event]["fields"]
            arguments = {key: traces["event_defaults"][key] for key in fields} | step.get("inputs", {})
            step_facts = facts | step.get("facts", {})
            state, effects, result = checker["decide"](model, index, state, event, arguments, step_facts)
            steps.append({
                "event": event,
                "arguments": arguments,
                "facts": step_facts,
                "state": state,
                "result": result,
                "effects": [{"id": effect, **model["effects"][effect]} for effect in effects],
            })
    json.dump(cases, sys.stdout)


if __name__ == "__main__":
    main()
