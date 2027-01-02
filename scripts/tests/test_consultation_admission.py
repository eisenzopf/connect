"""Checks for separating library-only admission from durable server proof."""

import csv
from pathlib import Path
import runpy
import shutil
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
audit = runpy.run_path(str(ROOT / "scripts/check-consultation-admission.py"))
read_json = audit["read_json"]


class AdmissionTest(unittest.TestCase):
    def setUp(self):
        self.rules = read_json("orchestration/connect.yaml")["transitions"]
        self.ephemeral = next(r for r in self.rules if r["id"] == audit["DIRECT"])
        with (ROOT / "docs/developer/connect-top-down-validation.csv").open(newline="") as f:
            self.index = [r for r in csv.DictReader(f) if r["code"] in audit["RULES"].keys() | audit["LIBRARY"]]
        self.direct = "Boundary" if audit["library_only"]() else "Open"

    def test_current_authority_and_reviewed_receipts(self):
        audit["audit"]()

    def test_direct_branch_cannot_compete_on_durable_trigger(self):
        self.rules.append(dict(self.ephemeral, id="other", on="session.consult:durable"))
        with self.assertRaisesRegex(ValueError, "competing decision"):
            audit["check_rules"](self.rules, set(), self.index, self.direct)

    def test_no_preparation_before_reservation(self):
        durable = next(r for r in self.rules if r["id"] == audit["DURABLE"])
        durable["emit"].append(audit["PREPARE"])
        with self.assertRaisesRegex(ValueError, "chart drift"):
            audit["check_rules"](self.rules, set(), self.index, self.direct)

    def test_reservation_requires_applied_witness(self):
        next(r for r in self.rules if r["id"] == audit["RESERVED"])["guards"].remove("appliedWitness")
        with self.assertRaisesRegex(ValueError, "chart drift"):
            audit["check_rules"](self.rules, set(), self.index, self.direct)

    def test_no_server_credit_for_library_test(self):
        next(r for r in self.index if r["code"] == "YAML-067")["status"] = "Scope"
        with self.assertRaisesRegex(ValueError, "review index"):
            audit["check_rules"](self.rules, set(), self.index, self.direct)

    def test_the_direct_rule_leaves_open_only_with_a_renewed_receipt(self):
        proof = audit["read_json"]("docs/developer/connect-consultation-server-proof.json")
        proof.pop("renewed", None)
        code = audit["library_only"].__globals__
        with patch.dict(code, {"read_json": lambda path: proof}):
            self.assertIsNone(audit["library_only"]())
            rows = {audit["DURABLE"]: [9], audit["RESERVED"]: [10]}
            proof["renewed"] = {"rows": rows, "linux": {"commit": "a" * 40, "runs": [{"decision_lines": rows}]}}
            self.assertEqual(audit["library_only"](), "a" * 40)
            with tempfile.TemporaryDirectory() as directory, self.assertRaises((ValueError, OSError)):
                audit["library_only"](Path(directory))
            for key in audit["LIBRARY"].values():
                proof["renewed"]["rows"] = {**rows, key: [8]}
                with self.assertRaisesRegex(ValueError, "Review server attribution"):
                    audit["library_only"]()
                proof["renewed"]["rows"] = rows
                proof["renewed"]["linux"]["runs"] = [{"decision_lines": {**rows, key: [8]}}]
                with self.assertRaisesRegex(ValueError, "Library rule observed"):
                    audit["library_only"]()
                proof["renewed"]["linux"]["runs"] = [{"decision_lines": rows}]

    def test_the_index_must_say_what_the_receipt_allows(self):
        # The generated index and the receipt change together.
        found = [r for r in self.index if r["code"] in audit["LIBRARY"]]
        self.assertEqual(len(found), 3)
        for status, other in (("Open", "Boundary"), ("Boundary", "Open")):
            for row in found:
                row["status"] = status
            audit["check_rules"](self.rules, set(), self.index, status)
            with self.assertRaisesRegex(ValueError, "review index"):
                audit["check_rules"](self.rules, set(), self.index, other)
            for row in found:
                row["status"] = other
                with self.assertRaisesRegex(ValueError, "review index"):
                    audit["check_rules"](self.rules, set(), self.index, status)
                row["status"] = status

    def test_a_changed_lock_or_a_new_way_to_lose_a_right_needs_review(self):
        for path, old, new, message in (
            ("store/src/transitions/admission.rs", "scopes(owner, Some(&request.conversation_id))",
             "scopes(owner, None)", "locks of a consultation"),
            ("store/src/runtime_membership/topology/attempts/control.rs", "            session.kept();\n",
             "            std::thread::spawn(|| session.kept());\n", "when the Session hears"),
            ("store/src/session_admission.rs", "self.hold_session_mode(cid, wait, &[], AuthorityMode::Write)",
             "self.hold_session_mode(cid, wait, &[], AuthorityMode::Read)", "locks of a Session command"),
            ("durable/src/worker_commit.rs", "            for job in ready {\n",
             "            for job in ready {\n                drop(job.session_guard);\n", "how long a saved change"),
            ("service/src/canonical_sessions.rs", "use ", "// x.fence_membership(\nuse ", "orders this loss"),
        ):
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "crates").mkdir()
                for crate in (ROOT / "crates").iterdir():
                    (root / "crates" / crate.name).symlink_to(crate)
                crate, _, rest = path.partition("/")
                link = root / "crates" / ("connect-" + crate)
                link.unlink()
                shutil.copytree(ROOT / "crates" / ("connect-" + crate) / "src", link / "src")
                audit["check_dispatch"](root)
                place = link / rest
                text = place.read_text()
                self.assertIn(old, text)
                place.write_text(text.replace(old, new, 1))
                with self.assertRaisesRegex(ValueError, message):
                    audit["check_dispatch"](root)

    def test_a_renewed_run_may_not_observe_the_direct_rule_either(self):
        proof = audit["read_json"]("docs/developer/connect-consultation-server-proof.json")
        rows = dict.fromkeys((audit["DURABLE"], audit["RESERVED"]), [])
        run = {"decision_lines": {audit["DURABLE"]: [9], audit["RESERVED"]: [10]}}
        proof["renewed"] = {"linux": {"runs": [run]}}
        audit["check_server"](proof, rows)
        run["decision_lines"][audit["DIRECT"]] = [8]
        with self.assertRaisesRegex(ValueError, "Library rule observed"):
            audit["check_server"](proof, rows)

    def test_detect_ephemeral_caller_and_new_site(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for crate in ("server", "orchestration"):
                (root / ("crates/connect-" + crate) / "src").mkdir(parents=True)
            (root / "crates/connect-durable").symlink_to(ROOT / "crates/connect-durable")
            shutil.copytree(ROOT / "crates/connect-service/src", root / "crates/connect-service/src")
            for site in [*audit["SITES"], "store/src/transitions/admission.rs", "store/src/session_admission.rs",
                         "store/src/runtime_membership/topology/attempts/control.rs"]:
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
