"""Checks for separating library-only admission from durable server proof."""

import csv
from pathlib import Path
import runpy
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
audit = runpy.run_path(str(ROOT / "scripts/check-consultation-admission.py"))
read_json = audit["read_json"]


class AdmissionTest(unittest.TestCase):
    def setUp(self):
        self.rules = read_json("orchestration/connect.yaml")["transitions"]
        self.ephemeral = next(r for r in self.rules if r["id"] == audit["DIRECT"])
        with (ROOT / "docs/developer/connect-top-down-validation.csv").open(newline="") as f:
            self.index = [r for r in csv.DictReader(f) if r["code"] in audit["RULES"]]

    def test_current_authority_and_reviewed_receipts(self):
        audit["audit"]()

    def test_direct_branch_cannot_compete_on_durable_trigger(self):
        self.rules.append(dict(self.ephemeral, id="other", on="session.consult:durable"))
        with self.assertRaisesRegex(ValueError, "competing decision"):
            audit["check_rules"](self.rules, set(), self.index)

    def test_no_preparation_before_reservation(self):
        durable = next(r for r in self.rules if r["id"] == audit["DURABLE"])
        durable["emit"].append(audit["PREPARE"])
        with self.assertRaisesRegex(ValueError, "chart drift"):
            audit["check_rules"](self.rules, set(), self.index)

    def test_reservation_requires_applied_witness(self):
        next(r for r in self.rules if r["id"] == audit["RESERVED"])["guards"].remove("appliedWitness")
        with self.assertRaisesRegex(ValueError, "chart drift"):
            audit["check_rules"](self.rules, set(), self.index)

    def test_no_server_credit_for_library_test(self):
        next(r for r in self.index if r["code"] == "YAML-067")["status"] = "Scope"
        with self.assertRaisesRegex(ValueError, "review index"):
            audit["check_rules"](self.rules, set(), self.index)

    def test_a_renewed_run_may_not_observe_the_direct_rule_either(self):
        proof = audit["read_json"]("docs/developer/connect-consultation-server-proof.json")
        rows = dict.fromkeys((audit["DURABLE"], audit["RESERVED"]), [])
        run = {"decision_lines": {audit["DURABLE"]: [9], audit["RESERVED"]: [10]}}
        proof["renewed"] = {"linux": {"runs": [run]}}
        audit["check_server"](proof, rows)
        run["decision_lines"][audit["DIRECT"]] = [8]
        with self.assertRaisesRegex(ValueError, "Direct consultation observed"):
            audit["check_server"](proof, rows)

    def test_detect_ephemeral_caller_and_new_site(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for crate in ("server", "orchestration"):
                (root / ("crates/connect-" + crate) / "src").mkdir(parents=True)
            for site in audit["SITES"]:
                rel = Path("crates/connect-" + site)
                (root / rel).parent.mkdir(parents=True, exist_ok=True)
                (root / rel).write_bytes((ROOT / rel).read_bytes())
            audit["check_sources"](root)
            new = root / "crates/connect-server/src/new.rs"
            new.write_text("session.begin_consultation(consult)")
            with self.assertRaisesRegex(ValueError, "server/src/new.rs"):
                audit["check_sources"](root)
            new.unlink()
            service = root / "crates/connect-service/src/canonical_consultation/live.rs"
            service.write_text(service.read_text().replace("durable: true", "durable: false", 1))
            with self.assertRaisesRegex(ValueError, "request durable"):
                audit["check_sources"](root)

    def test_new_direct_decision_requires_reassessment(self):
        proof = read_json("docs/developer/connect-consultation-server-proof.json")
        proof["settled"]["linux"]["runs"][0]["decision_lines"][audit["DIRECT"]] = [8]
        with self.assertRaisesRegex(ValueError, "review applicability"):
            audit["check_server"](proof, {audit["DURABLE"]: [], audit["RESERVED"]: []})

    def test_reject_partial_or_fabricated_replay(self):
        with self.assertRaisesRegex(ValueError, "both raw captures"):
            audit["audit"](Path("one.log"))
        with self.assertRaisesRegex(ValueError, "Wrong Linux runtime capture"):
            audit["check_runtime"](b"test result: ok. 383 passed")
