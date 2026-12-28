"""Counterexamples for migration evidence attribution."""
import csv
import hashlib
import importlib.util
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("streams", SCRIPTS / "check-runtime-workstreams.py")
streams = importlib.util.module_from_spec(spec)
spec.loader.exec_module(streams)


class Workstreams(unittest.TestCase):
    def test_baseline_cannot_exchange_a_failure_for_another_id(self):
        original = streams.read(streams.BASE)
        streams.check_baseline(original)
        outcomes = original["outcomes"]
        failed = next(k for k, v in outcomes.items() if v == "Failed")
        outcomes["RTEST-99999"] = outcomes.pop(failed)
        with self.assertRaises(ValueError):
            streams.validate_scope(self.groups(), self.index(), outcomes, self.manifest(), self.ids())

    @staticmethod
    def groups():
        return streams.read("connect-runtime-workstreams.json")

    @staticmethod
    def index():
        with (streams.DOC / "connect-top-down-validation.csv").open(newline="") as handle:
            return {row["code"]: row for row in csv.DictReader(handle)}

    @staticmethod
    def manifest():
        return streams.read("connect-runtime-change-review.json")

    @staticmethod
    def ids():
        return streams.read("connect-validation-ids.json")

    def test_existing_but_unrelated_case_does_not_cover_a_transaction(self):
        groups = self.groups()
        groups["RT-9"]["checks"] = ["RTEST-001"]
        with self.assertRaisesRegex(ValueError, "lacks a reviewed path"):
            streams.validate_scope(groups, self.index(), streams.read(streams.BASE)["outcomes"],
                                   self.manifest(), self.ids())

    def test_only_a_unique_success_in_the_expected_binary_and_list_counts(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = "crates/example/tests/check.rs"
            (root / source).parent.mkdir(parents=True)
            (root / source).write_text("fn signed_read() {}")
            good = ("Running tests/check.rs (/local/check-000fab)\n"
                    "test signed_read ... ok\n\nsuccesses:\n    signed_read\n")
            for log in (good, good.replace("check-000", "wrong-000"), good + good,
                        good.split("successes:")[0], good.replace("    signed_read", "    other"),
                        good.replace("... ok", "... ignored"), good.replace("... ok", "... FAILED")):
                with self.subTest(log=log):
                    (root / "proof.log").write_text(log)
                    record = {"log": "proof.log", "sha256": hashlib.sha256(log.encode()).hexdigest(),
                              "sources": {source: hashlib.sha256((root / source).read_bytes()).hexdigest()},
                              "checks": [{"stream": "RT-5", "path": source, "symbol": "signed_read",
                                          "result": "Passed", "binary": "check"}]}
                    with patch.object(streams, "ROOT", root), patch.object(streams, "read", return_value={"run": record}):
                        if log == good:
                            self.assertIn("signed_read", streams.supplemental(["RT-5"], root))
                        else:
                            with self.assertRaises(ValueError):
                                streams.supplemental(["RT-5"], root)



    def test_register_requires_ordered_original_logs_and_exact_results(self):
        manifest = self.manifest()
        register = self.ids()
        key = "RTEST-001"
        run = next(v for v in manifest["runs"].values() if key in v["cases"])
        path, fn = streams.references(register)[key]
        self.assertEqual(path, "crates/connect-store/tests/decision_journal.rs")
        run.update(cases={key: "Passed"}, logs=["head.log", "body.log"])
        name = "::".join(filter(None, [run["modules"][key], fn]))
        header = b"Running tests/decision_journal.rs (/local/decision_journal-000fab)"
        body = f"test {name} ... ok\n\nsuccesses:\n    {name}\n".encode()
        run["log_sha256"] = hashlib.sha256(header + b"\n" + body).hexdigest()
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "head.log").write_bytes(header)
            (root / "body.log").write_bytes(body)
            def check(**fields):
                streams.verify_registered_logs({"runs": {"one": dict(run, **fields)}}, register, root)
            check()
            for files in ([], ["../head.log"], ["body.log", "head.log"], ["head.log", "head.log"]):
                with self.assertRaises(ValueError):
                    check(logs=files)
            with self.assertRaisesRegex(ValueError, "Log mismatch"):
                check(cases={key: "Failed"})
            with self.assertRaisesRegex(ValueError, "Unsupported result"):
                check(log_sha256=None, logs=[])
            (root / "body.log").write_bytes(body + b"\n")
            with self.assertRaisesRegex(ValueError, "Wrong test log"):
                check()


class WireEvidence(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location("transactions", SCRIPTS / "check-session-runtime-transactions.py")
        cls.tx = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.tx)

    def wire(self):
        import json
        import re
        return json.loads(re.search(r'id="map">(.*?)</script>', self.tx.PAGE.read_text(), re.S)[1])['wire']

    def test_pairing_cannot_point_at_the_retired_handler(self):
        import json
        import re
        data = json.loads(re.search(r'id="map">(.*?)</script>', self.tx.PAGE.read_text(), re.S)[1])
        contacts = [op for route in data['http'] for op in route['operations']
                    if op['name'].startswith('contact_pairing_')]
        self.assertEqual(len(contacts), 3)
        for op in contacts:
            self.tx.check_contact(op)
            wrong = op['implementation'].replace('operations/mod.rs', 'operations/mutations.rs')
            with self.assertRaisesRegex(ValueError, 'Wrong contact path'):
                self.tx.check_contact(dict(op, implementation=wrong))

    def test_cross_channel_journey_requires_the_movement_and_pairing_links(self):
        import json
        import re
        data = json.loads(re.search(r'id="map">(.*?)</script>', self.tx.PAGE.read_text(), re.S)[1])
        audit = streams.read("connect-runtime-contract-audit.json")
        rows = data['tx']
        self.tx.check_transaction_coverage(rows, audit)
        for key in ('consult', 'handoff', 'replace', 'end', 'history'):
            partial = [row for row in rows if row[0] != key]
            with self.assertRaisesRegex(ValueError, 'Missing CO-R038'):
                self.tx.check_transaction_coverage(partial, audit)
        for key in ('admin', 'read'):
            bad = streams.read("connect-runtime-contract-audit.json")
            bad['transactions'][key]['refs'] = []
            with self.assertRaisesRegex(ValueError, 'Missing C021-001'):
                self.tx.check_transaction_coverage(rows, bad)

    def test_contact_transitions_do_not_inherit_cancellation_or_lose_the_journal_budget(self):
        chart = self.tx.read("orchestration/connect.yaml")
        audit = self.tx.read("docs/developer/connect-runtime-contract-audit.json")
        flows = {row["id"]: "admin" for row in chart["transitions"] if "Contact.pairing" in row["from"]}
        self.tx.check_contact_ownership({"ruleFlows": flows}, chart, audit)
        key = "ORCH-OPERATION/contact-miss-5"
        for wrong in ("cancel", "read"):
            with self.assertRaisesRegex(ValueError, "TX-026"):
                self.tx.check_contact_ownership({"ruleFlows": {**flows, key: wrong}}, chart, audit)
        # The paragraph moves whenever the contract grows. Find it by its
        # heading, as the checker does, and demand exactly one.
        contract = (self.tx.ROOT / "contracts/connect-operations.md").read_text().splitlines()
        [line] = [n for n, text in enumerate(contract, 1) if text.startswith("**One atomic append.**")]
        audit["transactions"]["admin"]["refs"].remove(f"contracts/connect-operations.md:{line}")
        with self.assertRaisesRegex(ValueError, "C009-009"):
            self.tx.check_contact_ownership({"ruleFlows": flows}, chart, audit)

    def test_reserved_signed_observation_cannot_use_the_private_reader(self):
        wire = self.wire()
        row = next(w for w in wire if w['verb'] == 'session.observation')
        row['gaps'] = []
        row['profile']['verification'] = 'Private page'
        with self.assertRaisesRegex(ValueError, 'Missing signed observation proof'):
            self.tx.check_receipts(wire)

    def test_history_cannot_drop_its_revocation_counterexample(self):
        wire = self.wire()
        row = next(w for w in wire if w['verb'] == 'message.history')
        row['profile']['checks'].remove('RTEST-976')
        with self.assertRaisesRegex(ValueError, 'Required checks for message.history'):
            self.tx.check_receipts(wire)

    def test_no_wire_promotion_on_unrun_case(self):
        wire = self.wire()
        row = next(w for w in wire if w['verb'] == 'conversation.close')
        row['gaps'] = []
        row['profile']['verification'] = 'Close'
        with patch('runtime_validation_receipts.validate_receipts',
                   return_value={'RTEST-510': ('Unrun', '')}):
            with self.assertRaisesRegex(ValueError, 'Missing passing case RTEST-510'):
                self.tx.check_receipts(wire)

    def test_consultation_needs_both_media_branches_in_the_expected_binary(self):
        tx = self.tx
        path = Path(__file__).resolve()
        with patch.object(tx, 'ROOT', path.parent):
            record = {'sha256': 'a' * 64,
                      'sources': {path.name: hashlib.sha256(path.read_bytes()).hexdigest()},
                      'checks': [{'binary': 'gate6_canonical_runtime', 'path': path.name, 'result': 'Passed',
                                  'symbol': 'canonical_native_connections::consultation::sdk_controls::' + name}
                                 for name in sorted(tx.RETURN_MEDIA)]}
            tx.check_media('session.consult.return', {'run': record})
            for field, bad in [('result', 'Failed'), ('binary', 'wrong'), ('symbol', 'other')]:
                with self.subTest(field=field):
                    with patch.dict(record['checks'][0], {field: bad}):
                        with self.assertRaisesRegex(ValueError, 'Missing unique installed'):
                            tx.check_media('session.consult.return', {'run': record})
            with self.assertRaisesRegex(ValueError, 'Missing unique installed'):
                tx.check_media('session.consult.return', {'one': record, 'two': record})


if __name__ == "__main__":
    unittest.main()
