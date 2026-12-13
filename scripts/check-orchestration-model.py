#!/usr/bin/env python3
"""Compile and exercise the design reference tables using standard Python only."""

import itertools
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs/developer"
DIRECTORY = DOCS / "orchestration-readiness"


def read(path):
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Duplicate document key {key}")
            result[key] = value
        return result

    return json.loads(path.read_text(), object_pairs_hook=unique_pairs)


def check(condition, failure):
    if not condition:
        raise ValueError(failure)


def shape(value, schema, path="model"):
    """Evaluate every JSON Schema assertion used by the checked-in design grammar."""
    supported = {
        "$schema", "$id", "const", "enum", "type", "required", "properties",
        "additionalProperties", "items", "minItems", "uniqueItems", "minLength",
    }
    check(set(schema) <= supported, f"{path}: unsupported schema keyword")
    if "const" in schema:
        check(value == schema["const"], f"{path}: unexpected constant")
    if "enum" in schema:
        check(value in schema["enum"], f"{path}: unknown symbol")
    kind = {dict: "object", list: "array", str: "string", type(None): "null"}.get(type(value))
    expected = schema.get("type", kind)
    check(kind in (expected if isinstance(expected, list) else [expected]), f"{path}: wrong type")
    if isinstance(value, dict):
        check(set(schema.get("required", [])) <= value.keys(), f"{path}: missing fields")
        for key, child in value.items():
            child_schema = schema.get("properties", {}).get(key, schema.get("additionalProperties", {}))
            check(child_schema is not False, f"{path}: unexpected field {key}")
            shape(child, child_schema, f"{path}.{key}")
    if isinstance(value, list):
        check(len(value) >= schema.get("minItems", 0), f"{path}: too few items")
        if schema.get("uniqueItems"):
            check(len(set(map(json.dumps, value))) == len(value), f"{path}: duplicate items")
        for child in value:
            shape(child, schema.get("items", {}), path)
    if isinstance(value, str):
        check(len(value) >= schema.get("minLength", 0), f"{path}: empty string")


def compile_model(model, audit, proofs):
    shape(model, read(DIRECTORY / "model.schema.json"))
    regions = model["regions"]
    for name, region in regions.items():
        check(region["initial"] in region["states"], f"{name}: invalid initial state")
    registry = model["events"]
    families = {row["id"]: set(row["events"]) for row in audit["proposed_transition_rows"]}
    seen = {family: set() for family in families}
    grammar_types = set(model["types"])
    check(grammar_types == {"token", "bool", "u64", "trackSet"}, "Unsupported primitive types")
    rows_by_event = {}
    ids = set()
    used_guards = set()
    used_effects = set()
    required_event_fields = {event: set() for event in registry}
    for row in model["transitions"]:
        identity = row["id"]
        check(identity not in ids, f"Duplicate transition {identity}")
        ids.add(identity)
        event = row["on"]
        check(event in registry and row["family"] in families, f"{identity}: missing event/family")
        seen[row["family"]].add(registry[event]["source"])
        check(row["proof"] in proofs, f"{identity}: unresolved proof")
        paths = {artifact["path"] for artifact in audit["artifacts"]}
        for path in row["contract_paths"]:
            check(path in paths or path.startswith("docs/decisions/") and (ROOT / path).is_file(),
                  f"{identity}: unresolved contract {path}")
        check(bool(row["from"]), f"{identity}: unconditional state match")
        for region, states in row["from"].items():
            check(region in regions and set(states) <= set(regions[region]["states"]),
                  f"{identity}: invalid source state")
        for region, state in row["assign"].items():
            check(region in row["from"] and state in regions[region]["states"],
                  f"{identity}: invalid assignment")
        for name in row["guards"]:
            check(name in model["guards"], f"{identity}: unknown guard")
            used_guards.add(name)
            guard = model["guards"][name]
            input_types = []
            for operand in [guard["left"], guard["right"]]:
                if operand is None:
                    continue
                namespace, key = operand.split(".", 1)
                check(namespace in {"fact", "event"}, f"{identity}: unknown operand source")
                types = model["facts"] if namespace == "fact" else registry[event]["fields"]
                check(key in types, f"{identity}: missing typed guard input {operand}")
                input_types.append(types[key])
                if namespace == "event":
                    required_event_fields[event].add(key)
            op = guard["operator"]
            allowed = {"true": [["bool"]], "eq": [[t, t] for t in grammar_types],
                       "seteq": [["trackSet", "trackSet"]], "lt": [["u64", "u64"]],
                       "ge": [["u64", "u64"]]}
            check(input_types in allowed[op], f"{identity}: incompatible guard operands")
        check(set(row["emit"]) <= model["effects"].keys(), f"{identity}: unknown effect")
        used_effects.update(row["emit"])
        rows_by_event.setdefault(event, []).append(row)

    for family, expected in families.items():
        check(expected <= seen[family], f"{family}: missing public inputs {expected-seen[family]}")
    check(set(registry) == set(rows_by_event), "Unconsumed event symbol")
    check(used_guards == set(model["guards"]), "Unreferenced guards")
    check(used_effects == set(model["effects"]), "Unreferenced effects")
    for event, rows in rows_by_event.items():
        check(required_event_fields[event] == registry[event]["fields"].keys(),
              f"{event}: unconsumed normalized input")
        for left, right in itertools.combinations(rows, 2):
            disjoint = any(
                not set(states).intersection(right["from"][region])
                for region, states in left["from"].items() if region in right["from"]
            )
            check(disjoint, f"{event}: ambiguous state match")
    # Structural reachability per region. Cross-region races are checked by traces.
    reachable = {k: {r["initial"]} for k, r in regions.items()}
    previous = None
    while reachable != previous:
        previous = {k: set(states) for k, states in reachable.items()}
        for row in model["transitions"]:
            if all(set(states) & reachable[region] for region, states in row["from"].items()):
                for region, state in row["assign"].items():
                    reachable[region].add(state)
    for region, reached in reachable.items():
        check(reached == set(regions[region]["states"]), f"{region}: unreachable states")
    return rows_by_event


def valid(value, type_name):
    if type_name == "bool":
        return type(value) is bool
    if type_name == "u64":
        return type(value) is int and 0 <= value < 2**64
    if type_name == "token":
        return isinstance(value, str) and 0 < len(value.encode()) <= 128
    return (isinstance(value, list) and 0 < len(value) <= 16 and
            all(valid(token, "token") for token in value) and len(set(value)) == len(value))


def predicate(guard, operands):
    left = operands[guard["left"]]
    right = operands.get(guard["right"])
    op = guard["operator"]
    if op == "true":
        return left is True
    if op == "eq":
        return left == right
    if op == "seteq":
        return set(left) == set(right)
    if op == "lt":
        return left < right
    if op == "ge":
        return left >= right
    raise ValueError(f"Unknown operator {op}")


def decide(model, index, state, event, arguments, facts):
    """Reduce one authenticated normalized event for one resolved resource footprint."""
    check(event in index, f"Unregistered event {event}")
    fields = model["events"][event]["fields"]
    check(arguments.keys() == fields.keys(), f"{event}: payload field mismatch")
    check(all(valid(value, fields[key]) for key, value in arguments.items()), f"{event}: malformed input")
    matches = [
        row for row in index[event]
        if all(state[region] in states for region, states in row["from"].items())
    ]
    if not matches:
        return state, [], "out-of-state"
    row, = matches
    inputs = {f"event.{k}": value for k, value in arguments.items()}
    for name in row["guards"]:
        guard = model["guards"][name]
        for field in (guard["left"], guard["right"]):
            if field and field.startswith("fact."):
                key = field[5:]
                check(key in facts and valid(facts[key], model["facts"][key]),
                      f"{event}: invalid or missing fact {key}")
                inputs[field] = facts[key]
        if not predicate(guard, inputs):
            return state, [], name
    return state | row["assign"], row["emit"], row["id"]


def validate_traces(model, index, traces):
    for case in traces["cases"]:
        state = {name: region["initial"] for name, region in model["regions"].items()}
        for region, value in case.get("initial", {}).items():
            check(value in model["regions"][region]["states"], "Bad scenario initial state")
            state[region] = value
        facts = traces["facts"] | case.get("facts", {})
        for step in case["steps"]:
            event = step["event"]
            arguments = {key: traces["event_defaults"][key] for key in model["events"][event]["fields"]}
            arguments.update(step.get("inputs", {}))
            state, effects, result = decide(model, index, state, event, arguments, facts | step.get("facts", {}))
            label = f"{case['id']}/{event}"
            check(result == step["result"], f"{label}: observed {result}, expected {step['result']}")
            check(effects == step["effects"], f"{label}: effect sequence mismatch")
            check(all(state[k] == v for k, v in step.get("state", {}).items()), f"{label}: wrong result state")


def superseded_rows():
    """V2 rows replaced by an approved rule (see superseded-v2-rows.json)."""
    return {row["id"] for row in read(ROOT / "orchestration" / "superseded-v2-rows.json")["rows"]}


def removable_rows(catalog, version):
    """Listed rows a release may drop: none while it reads V1 or V2 originals."""
    entry, = [row for row in catalog["models"] if row["version"] == version]
    if {1, 2} & set(entry["readable_predecessors"]):
        return set()
    return superseded_rows()


def contains(model, reference, superseded=frozenset()):
    """Every reference element is present unchanged; later releases only add.

    The one permitted removal is a transition listed in `superseded`, with any
    event, guard or effect that only the removed rows referenced.
    """
    present = {row["id"] for row in model.get("transitions", [])}
    kept = [row for row in reference["transitions"] if row["id"] in present]
    removed = [row for row in reference["transitions"] if row["id"] not in present]
    if any(row["id"] not in superseded for row in removed):
        return False

    def names(rows):
        return {name for row in rows for name in [row["on"], *row["guards"], *row["emit"]]}

    orphaned = names(removed) - names(kept)
    for key, value in reference.items():
        grown = model.get(key)
        if key == "regions":
            for name, region in value.items():
                other = grown.get(name, {})
                if (other.get("initial"), other.get("scope")) != (region["initial"], region["scope"]) \
                        or other.get("states", [])[:len(region["states"])] != region["states"]:
                    return False
        elif key == "transitions":
            if grown[:len(kept)] != kept:
                return False
        elif isinstance(value, dict):
            for name, entry in value.items():
                removable = key in {"events", "guards", "effects"} and name in orphaned \
                    and name not in grown
                if not removable and grown.get(name) != entry:
                    return False
        elif isinstance(value, list):
            if grown[:len(value)] != value:
                return False
        elif grown != value:
            return False
    return True


def load():
    # The production chart is authoritative. The reviewed reference copy is
    # the V1 chart; later releases keep every reviewed element unchanged and
    # only add (see orchestration/README.md).
    model = read(ROOT / "orchestration" / "connect.yaml")
    reference = read(DIRECTORY / "model.yaml")
    check(
        contains({k: v for k, v in model.items() if k != "model_version"}, reference,
                 removable_rows(read(ROOT / "orchestration" / "native-handoff-recovery.json"),
                                model["model_version"])),
        "orchestration/connect.yaml changes or removes an element of orchestration-readiness/model.yaml",
    )
    model = reference
    audit = read(DOCS / "connect-orchestration-contract-audit.json")
    ledger = read(DOCS / "connect-orchestration-state-machine-plan.json")
    return model, audit, {p["id"] for p in ledger["proof_specs"] + ledger["vision_proofs"]}


if __name__ == "__main__":
    model, audit, proofs = load()
    index = compile_model(model, audit, proofs)
    traces = read(DIRECTORY / "model-traces.json")
    validate_traces(model, index, traces)
    print(f"Reference model validated: {len(model['transitions'])} rows, "
          f"{len(index)} normalized events, {len(traces['cases'])} scenario traces.")
