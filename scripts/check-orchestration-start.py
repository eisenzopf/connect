#!/usr/bin/env python3
"""Validate the frozen inputs for starting implementation. Optionally recheck audited sources."""
import argparse
import hashlib
import json
import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs/developer"
PACK = DOCS / "orchestration-readiness"


def load(path):
    return json.loads(path.read_text())


def checksum(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def distinct(rows, field):
    values = {row[field] for row in rows}
    require(len(values) == len(rows), f"Duplicate {field}")
    return values


def check_source(source, bindings, writers, gates):
    def check_anchor(ref):
        path = source / ref["path"]
        require(checksum(path) == ref["file_sha256"], f"Changed {path}")
        needle = ref.get("symbol") or ref.get("symbol_or_literal")
        require(needle in path.read_text().splitlines()[ref["line"] - 1], f"Stale symbol {needle} in {path}")

    for row in bindings["artifacts"]:
        require(checksum(source / row["path"]) == row["sha256"], row["path"])
    for rule in bindings["rule_bindings"].values():
        for ref in rule["production_anchors"] + ([rule["existing_test_anchor"]] if rule["existing_test_anchor"] else []):
            check_anchor(ref)
    for gate in gates:
        require(checksum(source / gate["port_starting_point"]) == gate["source_sha256"], gate["id"])
    for anchor in writers["anchors"].values():
        check_anchor(anchor)
    for test in writers["test_plan"]:
        check_anchor(test["existing_source_test"])

    db = sqlite3.connect(":memory:")
    try:
        for filename, digest in sorted(writers["sources"]["migration_source_sha256"].items()):
            migration = source / "crates/connect-store/migrations" / filename
            require(checksum(migration) == digest, f"Changed migration {filename}")
            db.executescript(migration.read_text())
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
        require(tables == distinct(writers["tables"], "table"), "Missing or extra SQL table")
        for row in writers["tables"]:
            columns = {r[0] for r in db.execute("SELECT name FROM pragma_table_info(?)", (row["table"],))}
            require(columns == set(row["columns"]), "Column drift " + row["table"])
            triggers = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name=?", (row["table"],))}
            require(triggers == {r["name"] for r in row["migration_triggers"]}, "Trigger drift " + row["table"])
            require(row["target_rules"] and row["delta_spec"], "Unclassified SQL footprint " + row["table"])
    finally:
        db.close()


def check_reviews(decisions, directory):
    expected = {"CR-01", "CR-01A", "CR-02", "CR-03", "CR-04", "GATE-IMPACT", "PROOFS"}
    require(distinct(decisions["reviews"], "review_id") == expected, "Missing design review")
    for row in decisions["reviews"]:
        require(row["author"] != row["reviewer"] and row["decision"] == "accepted", row["scope"])
        require(bool(row["inputs"]), "Review has no inputs")
        for name, digest in row["inputs"].items():
            path = (directory / name).resolve()
            reviewed_chart = (directory / "../../../orchestration/history/v1.yaml").resolve()
            moved_chart = name == "model.yaml" and path == reviewed_chart
            require(path.is_relative_to(directory.resolve()) or moved_chart, "Review path escapes package")
            require(checksum(path) == digest, f"Review is stale for {name}")


def validate(source=None):
    ledger = load(DOCS / "connect-orchestration-state-machine-plan.json")
    audit = load(DOCS / "connect-orchestration-contract-audit.json")
    decisions = load(PACK / "design-reviews.json")
    check_reviews(decisions, PACK)

    bindings = load(PACK / "contract-bindings.json")
    writers = load(PACK / "writer-rules.json")
    model = load(PACK / "model.yaml")
    gates = load(PACK / "gate-porting.json")["items"]
    proofs = load(PACK / "planned-proofs.json")
    require({r["family"] for r in model["transitions"]} == {r["id"] for r in audit["proposed_transition_rows"]}, "Transition family drift")
    require(set(bindings["rule_bindings"]) == {r["id"] for r in audit["proposed_transition_rows"] + audit["boundary_rules"]}, "Rule bindings drift")
    require(set(bindings["envelopes"]) == {r["type"] for r in audit["envelopes"]}, "Current wire surface drift")
    require(distinct(bindings["artifacts"], "path") == {r["path"] for r in audit["artifacts"]}, "Contract inventory drift")
    require(distinct(bindings["uctp_clauses"], "id") == {r["id"] for r in audit["uctp_clauses"]}, "UCTP coverage drift")
    require(set(bindings["baseline_resolution"]) == {r["path"] for r in audit["artifacts"] if r["main_comparison"] != "identical"}, "Unresolved baseline delta")
    require(distinct(gates, "id") == {i["id"] for g in ledger["verification"]["gate_impact"] for i in g["acceptance_items"]}, "Gate port coverage drift")
    distinct(proofs, "selector")
    require(distinct(proofs, "id") == {t["id"] for r in ledger["verification"]["requirements"] for t in r["test_cases"]}, "Proof port coverage drift")
    for proof in proofs:
        require(set(proof["rules"]) <= set(bindings["rule_bindings"]), proof["id"])
    schema = load(PACK / "wire-profiles.schema.json")
    for family, definition in bindings["negotiated_successor_envelopes"].items():
        name = definition["schema"].split("/")[-1]
        require(schema["$defs"][name]["properties"]["type"]["const"] == family, f"Mismatched wire schema for {family}")
    require(set(bindings["envelopes"]).isdisjoint(bindings["negotiated_successor_envelopes"]), "Legacy envelope repurposed")
    require(ledger["implementation_entry"]["product_base"] == bindings["source_commit"] == writers["audited_product_commit"], "Product baseline mismatch")
    require(ledger["tasks"][0]["status"] == "contract-reviewed", "COS-01 review incomplete")
    require(all(x["specification_status"] == "complete" for x in ledger["verification"]["readiness_decisions"]), "Profile review missing")
    if source:
        check_source(source, bindings, writers, gates)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path)
    args = parser.parse_args()
    validate(args.source)
    print("Implementation entry checks passed for the approved design and frozen product source.")
