"""Exact Mac replacement inventory and Rust libtest evidence checks.

The public targets run in full. For shared Gate 6 binaries, only the listed
local groups run. Two crash children start inside their parent tests. The
third is an entry point for a separate remote fixture. None is a test result.
"""

import json
from pathlib import Path
import re

from .replacement_cost import COST, cost_sample

INVENTORY = Path(__file__).resolve().parents[1] / "fixtures/replacement-switch.json"
NATIVE = "canonical_native_connections::consultation::groups::replacement::"
VIDEO = "sdk_handles::replacement_video_recovery::"
RUNTIME = "gate6_canonical_runtime"
MUTANT_PREFIX = {
    RUNTIME: "canonical_native_connections::consultation::groups::",
    "gate6_canonical_webtransport": "replace_inspection::",
    "gate6_replacement_video": VIDEO,
}
PUBLIC = ("behaviour_connection_replace", "runtime_replace_cost", "behaviour_replace_mac", "behaviour_telephone", "behaviour_sip")
MEASURE = "sip_phone::one_call_statements_and_release"
NAME = r"[a-zA-Z0-9_]+(?:::[a-zA-Z0-9_]+)*"


def unique(names):
    if len(names) != len(set(names)) or any(not re.fullmatch(NAME, n) for n in names):
        raise ValueError("duplicate or invalid libtest name")
    return set(names)


def schedule():
    data = json.loads(INVENTORY.read_text())
    plan = {t: data[t] for t in PUBLIC}
    for target, prefix in MUTANT_PREFIX.items():
        plan[target] = [prefix + "replace_strict::e_e_mutants::" + n for n in data["mutants"]]
    plan[RUNTIME] += [NATIVE + n for n in data["qa"] + data["native"]]
    plan["gate6_replacement_video"] += [VIDEO + "readiness::representative::" + n for n in data["retirement"]]
    if not all(unique(names) for names in plan.values()):
        raise ValueError("empty replacement group")
    return plan, unique([NATIVE + n for n in data["children"]])


def listing(text):
    lines = [line for line in text.splitlines() if line]
    if not lines or not re.fullmatch(rf"{len(lines)-1} tests?, 0 benchmarks?", lines[-1]):
        raise ValueError("invalid or incomplete libtest inventory")
    if not all(s.endswith(": test") for s in lines[:-1]):
        raise ValueError("unexpected libtest listing row")
    return unique([s[:-6] for s in lines[:-1]])


def preflight(target, expected, available, ignored, children):
    """A marked ignore cannot become an accepted pass via --include-ignored."""
    required = unique(expected)
    if not required or not ignored <= available:
        raise ValueError("empty selection or inconsistent ignored list")
    if target == RUNTIME:
        if not children <= ignored or children & required:
            raise ValueError("replacement fixture child inventory changed")
    if target in PUBLIC:
        covered = available
    else:
        prefixes = [MUTANT_PREFIX[target] + "replace_strict::e_e_mutants::"]
        if target == RUNTIME:
            prefixes.append(NATIVE)
        covered = {n for n in available if n.startswith(tuple(prefixes))} - children
    missing = required - available
    unexpected = covered - required
    disabled = (required & ignored) - {MEASURE}
    if missing or unexpected or disabled:
        raise ValueError(f"missing={sorted(missing)}, unexpected={sorted(unexpected)}, ignored={sorted(disabled)}")


def check_results(text, cases, available, exit_code):
    """Validate names, counts and output from --show-output --format pretty."""
    expected = unique(cases)
    if not expected or not expected <= available or exit_code != 0:
        raise ValueError("empty or unavailable selection, or unsuccessful exit")
    if re.search(r"(?im)\bskipped\s*:|^\s*skip(?:ped)?\b|^test .* \.\.\. (?:ignored|FAILED)", text):
        raise ValueError("test output reported skip or failure")
    count = len(expected)
    headers = re.findall(r"^running .*", text, re.MULTILINE)
    if len(headers) != 1 or not re.fullmatch(rf"running {count} tests?", headers[0]):
        raise ValueError("incorrect or duplicate test header")
    rows = re.findall(r"^test (?!result:)(.*)$", text, re.MULTILINE)
    if any(not r.endswith(" ... ok") for r in rows) or unique([r[:-7] for r in rows]) != expected:
        raise ValueError("libtest rows do not match the exact required case names")
    # Shared targets can have unrelated cases. Derive that number from the
    # same binary. Every requested case must have its own successful row.
    filtered = len(available) - count
    summaries = re.findall(r"^test result:.*", text, re.MULTILINE)
    pattern = (rf"test result: ok\. {count} passed; 0 failed; 0 ignored; 0 measured; "
               rf"{filtered} filtered out; finished in [0-9]+(?:\.[0-9]+)?s")
    if len(summaries) != 1 or not re.fullmatch(pattern, summaries[0]):
        raise ValueError("wrong or ambiguous libtest result summary")
    if COST in expected:
        if expected != {COST} or available != expected:
            raise ValueError("replacement cost requires its own binary")
        return cost_sample(text)
    if MEASURE in expected:
        matches = re.findall(r"^MEASURE .*", text, re.MULTILINE)
        sample = (r"MEASURE path=runtime store_statements_setup=[0-9]+ store_dml_setup=[0-9]+ "
                  r"store_vm_steps_setup=[0-9]+ durable_statements_setup=[1-9][0-9]* "
                  r"durable_vm_steps_setup=[1-9][0-9]* release_ms=[0-9]+(?:[.][0-9]+)?")
        if len(matches) != 1 or not re.fullmatch(sample, matches[0]):
            raise ValueError("missing or ambiguous SIP runtime measurement")
        return matches[0]
