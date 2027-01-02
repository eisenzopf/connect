"""Synthetic trace controls and pinned evidence. No binaries are built or run."""
import json
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
collector = runpy.run_path(str(ROOT / "scripts/collect-consultation-proof.py"))
ROW = "ORCH-CONSULT/cancel-preparing"
LOG = f"""running 1 test
test example ... ok

successes:

---- example stdout ----
2026-12-25T21:34:17.343Z \x1b[34mDEBUG\x1b[0m connect_service::canonical_consultation: The Session decided original=consult row="{ROW}" asked=true

successes:
    example

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 7 filtered out; finished in 2.25s
"""


class ConsultationProof(unittest.TestCase):
    def test_attribution(self):
        self.assertEqual(collector["decisions"](LOG, "example", {ROW}), {ROW: [7]})

    def test_trace_after_stdout_cannot_claim_another_row(self):
        planted_row = "ORCH-CONSULT/late-reservation"
        planted = LOG.splitlines()[6].replace(ROW, planted_row)
        body, footer = LOG.rsplit("successes:", 1)
        for bad in (body + "successes:" + footer.replace("    example", "    example\n" + planted),
                    body + "successes:" + footer.replace("    example", "    other"),
                    body + footer):
            with self.assertRaises(ValueError):
                collector["decisions"](bad, "example", {ROW, planted_row})

    def test_capture_requires_linux_aarch64(self):
        for system, machine in [("Darwin", "aarch64"), ("Linux", "x86_64"), ("Linux", "arm64")]:
            with patch("platform.system", return_value=system), patch("platform.machine", return_value=machine):
                with self.assertRaisesRegex(SystemExit, "Linux aarch64 required"):
                    collector["main"]()

    def test_unattributable_or_failed(self):
        for original, replacement in [
            ("test example", "test other"),
            ("---- example", "---- other"),
            ("... ok", "... ignored"),
            ("... ok", "... ok\n[SKIP] unavailable"),
            ("1 passed", "0 passed"),
            ("0 failed", "1 failed"),
            ("0 ignored", "1 ignored"),
            ("running 1 test", "running 2 tests"),
            ("canonical_consultation", "fake"),
            ("The Session decided", "A fixture expected"),
            (ROW, "ORCH-CONSULT/unknown-row"),
            ("asked=true", ""),
        ]:
            with self.subTest(replacement=replacement), self.assertRaises(ValueError):
                collector["decisions"](LOG.replace(original, replacement), "example", {ROW})
        with self.assertRaises(ValueError):
            collector["decisions"](LOG + LOG, "example", {ROW})

    def test_missing_suites(self):
        with self.assertRaisesRegex(ValueError, "Missing test suites"):
            collector["artifacts"]('{"reason":"build-finished","success":true}')

    def test_selectors_have_unique_sources_and_exact_qualified_names(self):
        sources = set()
        for suite, selectors in collector["CASES"].items():
            self.assertTrue(selectors)
            for selector in selectors:
                source = collector["binding"](suite, selector)
                self.assertNotIn(source, sources)
                sources.add(source)
                path, name = source.split("#")
                self.assertEqual((ROOT / path).read_text().count(f"\nasync fn {name}() {{"), 1, selector)
                self.assertEqual(selector.split("::")[-1], name)

    def test_follow_up_selectors_are_separate_and_exact(self):
        follow_up = collector["ADDITIONAL"]
        self.assertEqual(sum(map(len, follow_up.values())), 6)
        self.assertTrue(follow_up.keys().isdisjoint(collector["CASES"]))
        sources = set()
        for suite, selectors in follow_up.items():
            for selector in selectors:
                with self.assertRaisesRegex(ValueError, "Unknown consultation selector"):
                    collector["binding"](suite, selector)
                source = collector["binding"](suite, selector, follow_up)
                self.assertNotIn(source, sources)
                sources.add(source)
                self.assertEqual(source.split("#")[1], selector.split("::")[-1])
        with self.assertRaisesRegex(ValueError, "Missing test suites"):
            collector["artifacts"]('{"reason":"build-finished","success":true}', follow_up)

    def test_linked_requires_one_original_and_both_admissions_before_publication(self):
        cases = collector["LINKED"]
        self.assertEqual(sum(map(len, cases.values())), 1)
        suite, (selector,) = next(iter(cases.items()))
        self.assertTrue(cases.keys().isdisjoint(collector["ADDITIONAL"]))
        with self.assertRaisesRegex(ValueError, "Mixed"):
            collector["cohort"](True, True)
        with self.assertRaisesRegex(ValueError, "Unknown consultation selector"):
            collector["binding"](suite, selector)
        self.assertEqual(collector["binding"](suite, selector, cases),
                         f"crates/connect-server/tests/{suite}.rs#{selector}")
        live = collector["LINKED_ROWS"]
        a, b, end = (collector[key] for key in ("DURABLE", "PHYSICAL", "PUBLISHED"))
        setup = collector["LINKED_SETUP"]
        template = LOG.splitlines()[6]

        def read(*tail, other=False, asked=None, prefix=setup):
            def trace(row):
                line = template.replace(ROW, row)
                if row == b:
                    if other:
                        line = line.replace("original=consult", "original=other")
                if row != asked:
                    line = line.replace("asked=true", "asked=false")
                return line

            block = "\n".join(map(trace, [*prefix, *tail]))
            raw = LOG.replace("example", selector).replace(template, block)
            return collector["decisions"](raw, selector, live | {ROW}, linked=True)

        self.assertEqual(read(a, b, end).keys(), live)
        self.assertEqual(read(b, a, end).keys(), live)
        for bad in [(a, end), (b, end), (a, b), (a, end, b), (a, b, b, end), (a, b, end, ROW)]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                read(*bad)
        with self.assertRaisesRegex(ValueError, "one consultation original"):
            read(a, b, end, other=True)
        for row in live:
            with self.subTest(asked=row), self.assertRaisesRegex(ValueError, "Unexpected request"):
                read(a, b, end, asked=row)
        for i in range(len(setup) - 1):
            shuffled = list(setup)
            shuffled[i], shuffled[i + 1] = shuffled[i + 1], shuffled[i]
            with self.subTest(swapped=i), self.assertRaises(ValueError):
                read(a, b, end, prefix=shuffled)
        with self.assertRaises(ValueError):
            read(a, b, end, setup[-1], prefix=setup[:-1])
        with self.assertRaises(ValueError):
            read(a, setup[-1], b, end, prefix=setup[:-1])

    def test_pending_move_requires_one_return_before_unique_settlement(self):
        cases = collector["SETTLED"]
        self.assertEqual(sum(map(len, cases.values())), 1)
        suite, (selector,) = next(iter(cases.items()))
        for other in ("CASES", "ADDITIONAL", "LINKED"):
            with self.assertRaisesRegex(ValueError, "Unknown consultation selector"):
                collector["binding"](suite, selector, collector[other])
        for flag in ("additional", "linked"):
            with self.assertRaisesRegex(ValueError, "Mixed"):
                collector["cohort"](settled=True, **{flag: True})
        order = collector["SETTLED_ROWS"]
        self.assertEqual(order[-3:], ("ORCH-RETURN/begin", "ORCH-RETURN/restored-with-agent",
                                      "ORCH-CONSULT/move-settled-remote-alone"))
        template = LOG.splitlines()[6]
        direct = "ORCH-RETURN/restored-remote-alone"

        def read(rows, *, other=None, request=None):
            block = []
            for row in rows:
                line = template.replace(ROW, row)
                if row == other:
                    line = line.replace("original=consult", "original=other")
                if row != request:
                    line = line.replace("asked=true", "asked=false")
                block.append(line)
            raw = LOG.replace("example", selector).replace(template, "\n".join(block))
            return collector["decisions"](raw, selector, set(order) | {direct}, settled=True)

        self.assertEqual(read(order), {row: [i] for i, row in enumerate(order, 7)})
        for i, row in enumerate(order):
            with self.subTest(row=row), self.assertRaises(ValueError):
                read(order, other=row)
            with self.assertRaises(ValueError):
                read(order, request=row)
            with self.assertRaises(ValueError):
                read(order[:i] + order[i + 1:])
            with self.assertRaises(ValueError):
                read(order[:i] + (row,) + order[i:])
            if i:
                swapped = list(order)
                swapped[i], swapped[i - 1] = swapped[i - 1], swapped[i]
                with self.assertRaises(ValueError):
                    read(swapped)
        with self.assertRaises(ValueError):
            read((*order[:-2], direct, order[-1]))

    def test_revoked_requires_distinct_consultations_and_exact_caller_outcomes(self):
        gone, present = collector["GONE"], collector["PRESENT"]
        a, b = collector["DURABLE"], collector["PHYSICAL"]
        setup, fence = collector["LINKED_SETUP"], collector["FENCED"]
        lost = "ORCH-CONSULT/handoff-revoked-at-cut"
        kept = "ORCH-CONSULT/handoff-revoked-at-cut-remote-live"
        live = {*collector["LINKED_ROWS"], fence, lost, kept}
        template = LOG.splitlines()[6].replace("asked=true", "asked=false")

        def read(selector, tail, *, original="first", seen=None, wrong=None, asked=None):
            block = []
            for row in (*setup, *tail):
                key = original if row != wrong else "other"
                line = template.replace(ROW, row).replace("original=consult", "original=" + key)
                if row == asked:
                    line = line.replace("asked=false", "asked=true")
                block.append(line)
            raw = LOG.replace("example", selector).replace(LOG.splitlines()[6], "\n".join(block))
            return collector["decisions"](raw, selector, live, revoked=True, seen=seen)

        seen = set()
        self.assertEqual(len(read(gone, (a, b, fence, lost), seen=seen)), 8)
        with self.assertRaisesRegex(ValueError, "Reused consultation"):
            read(present, (b, a, kept), seen=seen)
        self.assertEqual(len(read(present, (b, a, kept), seen=seen, original="second")), 7)
        read(gone, (b, a, fence, lost))
        read(present, (a, b, kept))
        for selector, bad in [
            (gone, (a, b, lost)), (gone, (a, fence, b, lost)), (gone, (a, b, lost, fence)),
            (gone, (a, b, fence, kept)), (present, (a, b, fence, kept)), (present, (a, b, lost)),
            (present, (a, b, collector["PUBLISHED"])), (present, (a, a, b, kept)),
            (present, (a, kept)), (gone, (a, b, fence, lost, lost)),
        ]:
            with self.subTest(selector=selector, bad=bad), self.assertRaises(ValueError):
                read(selector, bad)
        with self.assertRaisesRegex(ValueError, "one consultation original"):
            read(gone, (a, b, fence, lost), wrong=fence)
        with self.assertRaisesRegex(ValueError, "Unexpected request"):
            read(present, (a, b, kept), asked=kept)
        for flag in ("additional", "linked", "settled"):
            with self.assertRaisesRegex(ValueError, "Mixed"):
                collector["cohort"](revoked=True, **{flag: True})

    def test_another_module_cannot_supply_a_nested_test(self):
        suite = "behaviour_private_consultation"
        selector = next(s for s in collector["CASES"][suite] if "::" in s)
        name = selector.split("::")[-1]
        self.assertEqual(collector["binding"](suite, selector),
                         f"crates/connect-server/tests/behaviour/private_switch_faults.rs#{name}")
        with self.assertRaises(ValueError):
            collector["binding"](suite, name)
        with self.assertRaises(ValueError):
            collector["decisions"](LOG.replace("example", name), selector, {ROW})


class ReviewedConsultationProof(unittest.TestCase):
    def setUp(self):
        checker = runpy.run_path(str(ROOT / "scripts/check-consultation-proof.py"))
        self.checker = checker
        self.verify = checker["verify"]
        self.proof = json.loads(checker["PROOF"].read_text())
        self.live, self.pending = collector["rules"](require_open=False)

    def test_distinct_tests_and_multiple_decisions(self):
        rows, linux = self.verify(self.proof, self.live)
        later = list(self.proof.get("additional", []))
        for name in ("linked", "settled", "revoked"):
            if name in self.proof:
                later.append(self.proof[name])
        supplemental = self.proof["supplement"]
        # Which capture speaks for a row: its own, or the renewed one if that saw it.
        expected = {row: self.proof["linux"]["commit"] for row in self.checker["OBSERVED"]}
        for extra in (supplemental, *later):
            expected |= dict.fromkeys(extra["rows"], extra["linux"]["commit"])
        self.assertEqual(len(expected), 17 + sum(len(extra["rows"]) for extra in later))
        if renewed := self.proof.get("renewed"):
            expected |= dict.fromkeys(renewed["rows"], renewed["linux"]["commit"])
        self.assertEqual(linux, expected)
        self.assertEqual(len(supplemental["rows"]), 12)
        self.assertEqual(len(supplemental["linux"]["runs"]), 24)
        # Three rules are library only once a renewed run is reviewed.
        unproven = {"ORCH-CONSULT/" + name for name in ("session.consult", "cancel-reserving", "withdrawn-reserving")
                    if renewed}
        self.assertEqual(self.live - rows.keys(), self.pending | unproven)
        self.assertNotIn("ORCH-CONSULT/withdrawn-reserving", self.proof["rows"] | supplemental["rows"])
        self.assertIn("ORCH-CONSULT/withdrawn-preparing", supplemental["rows"])
        self.assertIn(ROW, self.checker["OBSERVED"])
        key = "ORCH-HANDOFF/begin-linked-heard"
        self.assertEqual(len(self.proof["rows"][key]), 2)
        self.assertEqual(sum(len(r["decision_lines"].get(key, []))
                             for r in self.proof["linux"]["runs"]), 3)

    def test_another_passing_test_is_not_evidence_for_this_rule(self):
        self.proof["rows"][ROW] = self.proof["rows"]["ORCH-CONSULT/consult.refused"]
        with self.assertRaisesRegex(ValueError, "rule-to-test"):
            self.verify(self.proof, self.live)

    def test_an_unobserved_rule_cannot_borrow_a_test(self):
        self.proof["rows"]["ORCH-CONSULT/withdrawn-reserving"] = self.proof["rows"][ROW]
        with self.assertRaisesRegex(ValueError, "unobserved"):
            self.verify(self.proof, self.live)

    def test_retired_and_modified_evidence_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "retired|inactive consultation row"):
            self.verify(self.proof, self.live - {ROW})
        self.proof["linux"]["runs"][0]["decision_lines"][ROW] = [1]
        with self.assertRaisesRegex(ValueError, "receipt"):
            self.verify(self.proof, self.live)

    def test_input_drift_requires_review(self):
        with patch.object(Path, "read_bytes", return_value=b"changed"):
            with self.assertRaisesRegex(ValueError, "Stale consultation binding"):
                self.verify(self.proof, self.live)

    def test_a_retired_supplemental_decision_cannot_keep_a_live_binding(self):
        with self.assertRaisesRegex(ValueError, "Wrong supplemental coverage|inactive consultation row"):
            self.verify(self.proof, self.live - {"ORCH-RETURN/unknown"})

    def test_supplement_logs_and_row_selection_are_pinned_together(self):
        extra = self.proof["supplement"]
        for record in (extra["rows"], extra["linux"]["runs"][0]["decision_lines"]):
            with patch.dict(record, {"ORCH-RETURN/unknown": [123456]}):
                with self.assertRaisesRegex(ValueError, "unreviewed supplement"):
                    self.verify(self.proof, self.live)

    def test_unreviewed_supplement_is_never_accepted(self):
        self.proof["supplement"] = {"rows": {}, "linux": self.proof["linux"]}
        with self.assertRaisesRegex(ValueError, "unreviewed supplement"):
            self.verify(self.proof, self.live)

    def test_review_checks_every_nested_selector_and_source(self):
        suite = "behaviour_private_consultation"
        selector = next(s for s in collector["CASES"][suite] if "::" in s)
        source = collector["binding"](suite, selector)
        linux = self.proof["linux"]
        linux["runs"] = [{"suite": name, "selector": case,
                          "source": collector["binding"](name, case),
                          "decision_lines": {ROW: [14]} if case == selector else {}}
                         for name, cases in collector["CASES"].items() for case in cases]
        path = source.split("#")[0]
        for name in {path} | self.checker["CALLERS"]:
            linux["sources"][name] = self.checker["digest"]((ROOT / name).read_bytes())
        resolve = self.checker["supplemental_rows"]
        self.assertEqual(resolve(linux, {ROW}), {ROW: [source]})
        run = next(r for r in linux["runs"] if r["selector"] == selector)
        with patch.dict(run, source=linux["runs"][0]["source"]):
            with self.assertRaisesRegex(ValueError, "Wrong nested source"):
                resolve(linux, {ROW})
        with patch.dict(run, selector=selector.split("::")[-1]):
            with self.assertRaisesRegex(ValueError, "Incomplete or duplicate"):
                resolve(linux, {ROW})
        with patch.dict(linux["sources"], {path: "bad hash"}):
            with self.assertRaisesRegex(ValueError, "Stale consultation"):
                resolve(linux, {ROW})
        linux["runs"].pop()
        with self.assertRaisesRegex(ValueError, "Incomplete or duplicate"):
            resolve(linux, {ROW})

    def test_follow_up_receipts_must_be_independently_pinned_and_cannot_reuse_the_supplement(self):
        self.proof.setdefault("additional", []).append(self.proof["supplement"])
        with self.assertRaisesRegex(ValueError, "unreviewed additional"):
            self.verify(self.proof, self.live)
        pins = (*self.checker["ADDITIONAL_PINS"], self.checker["SUPPLEMENT"])
        with patch.dict(self.verify.__globals__, ADDITIONAL_PINS=pins):
            with self.assertRaisesRegex(ValueError, "Wrong consultation case set"):
                self.verify(self.proof, self.live)

    def test_review_rejects_mixed_case_sets_before_attribution(self):
        with TemporaryDirectory() as tmp:
            for additional in (True, False):
                summary = {"commit": "1" * 40, "case_set": None if additional else "additional"}
                (Path(tmp) / "results.json").write_text(json.dumps(summary))
                with self.assertRaisesRegex(ValueError, "Wrong consultation case set"):
                    self.checker["candidate"](Path(tmp), self.live, self.pending, additional=additional)

    def test_linked_pin_cannot_be_omitted_or_borrowed(self):
        with patch.dict(self.proof, linked=self.proof["supplement"]):
            with patch.dict(self.verify.__globals__, LINKED_PIN=None):
                with self.assertRaisesRegex(ValueError, "unreviewed linked"):
                    self.verify(self.proof, self.live)
            with patch.dict(self.verify.__globals__, LINKED_PIN=self.checker["SUPPLEMENT"]):
                with self.assertRaisesRegex(ValueError, "Wrong consultation case set"):
                    self.verify(self.proof, self.live)

    def test_linked_binds_current_callers_and_only_its_physical_row(self):
        cases = collector["LINKED"]
        suite, (selector,) = next(iter(cases.items()))
        source = collector["binding"](suite, selector, cases)
        paths = self.checker["LINKED_CALLERS"] | {source.split("#")[0]}
        target = collector["PHYSICAL"]
        order = (*collector["LINKED_SETUP"], collector["DURABLE"], target)
        rows = {key: [i] for i, key in enumerate(order, 1)}
        rows[collector["PUBLISHED"]] = [20]
        run = dict(suite=suite, selector=selector, source=source, decision_lines=rows)
        linux = dict(self.proof["linux"], case_set="linked", runs=[run], binaries={suite: "0" * 64},
                     sources={p: self.checker["digest"]((ROOT / p).read_bytes()) for p in paths})
        resolve = self.checker["supplemental_rows"]
        self.assertEqual(resolve(linux, {target}, linked=True), {target: [source]})
        for wrong in (set(), {target, collector["DURABLE"]}):
            with self.assertRaisesRegex(ValueError, "Wrong linked handoff coverage"):
                resolve(linux, wrong, linked=True)
        with self.assertRaisesRegex(ValueError, "Wrong consultation case set"):
            resolve(linux, {target}, additional=True)
        for file in ("canonical_operations.rs", "session_runtime/membership_journal/host.rs",
                     "session_runtime/shadow_replace.rs", "canonical_handoff.rs"):
            path = "crates/connect-service/src/" + file
            self.assertIn(path, paths)
            with patch.dict(linux["sources"], {path: "f" * 64}):
                with self.assertRaisesRegex(ValueError, "Stale consultation"):
                    resolve(linux, {target}, linked=True)
        with patch.dict(rows, {target: [20]}), self.assertRaisesRegex(ValueError, "two admissions"):
            resolve(linux, {target}, linked=True)
        del linux["sources"][path]
        with self.assertRaisesRegex(ValueError, "source inventory"):
            resolve(linux, {target}, linked=True)

    def test_settled_does_not_accept_linked_receipt_even_if_relabelled(self):
        with patch.dict(self.proof, settled=self.proof["linked"]):
            with patch.dict(self.verify.__globals__, SETTLED_PIN=None):
                with self.assertRaisesRegex(ValueError, "unreviewed settled"):
                    self.verify(self.proof, self.live)
            with patch.dict(self.verify.__globals__, SETTLED_PIN=self.checker["LINKED_PIN"]):
                with self.assertRaisesRegex(ValueError, "Wrong consultation case set"):
                    self.verify(self.proof, self.live)
        linux = dict(self.proof["linked"]["linux"], case_set="settled")
        with self.assertRaisesRegex(ValueError, "Incomplete or duplicate"):
            self.checker["supplemental_rows"](linux, self.pending, settled=True)

    def test_settled_requires_exact_replacement_and_return_sources(self):
        suite, (selector,) = next(iter(collector["SETTLED"].items()))
        source = collector["binding"](suite, selector, collector["SETTLED"])
        self.assertEqual(source, f"crates/connect-server/tests/{suite}.rs#{selector}")
        paths = self.checker["SETTLED_CALLERS"] | {source.split("#")[0]}
        lines = {row: [n] for n, row in enumerate(collector["SETTLED_ROWS"], 1)}
        target = collector["ALONE"]
        run = dict(suite=suite, selector=selector, source=source, decision_lines=lines)
        linux = dict(self.proof["linux"], case_set="settled", runs=[run], binaries={suite: "a" * 64},
                     sources={p: self.checker["digest"]((ROOT / p).read_bytes()) for p in paths})
        resolve = self.checker["supplemental_rows"]
        self.assertEqual(resolve(linux, {target}, settled=True), {target: [source]})
        for wrong in (set(), {target, "ORCH-RETURN/restored-with-agent"}):
            with self.assertRaisesRegex(ValueError, "Wrong move settlement coverage"):
                resolve(linux, wrong, settled=True)
        with self.assertRaisesRegex(ValueError, "Wrong consultation case set"):
            resolve(linux, {target}, linked=True)
        for file in ("canonical_consultation_return.rs", "canonical_media/owner_revocation.rs",
                     "session_runtime/attachments.rs", "session_runtime/replace_adapter.rs"):
            path = "crates/connect-service/src/" + file
            self.assertIn(path, paths)
            with patch.dict(linux["sources"], {path: "f" * 64}):
                with self.assertRaisesRegex(ValueError, "Stale consultation"):
                    resolve(linux, {target}, settled=True)
        with patch.dict(lines, {target: [6]}), self.assertRaisesRegex(ValueError, "before move settlement"):
            resolve(linux, {target}, settled=True)
        del linux["sources"][path]
        with self.assertRaisesRegex(ValueError, "source inventory"):
            resolve(linux, {target}, settled=True)

    def test_revoked_binds_both_exact_selectors_and_their_credential_sources(self):
        suite = "behaviour_handoff_revocation"
        selectors = [collector["GONE"], collector["PRESENT"]]
        self.assertEqual(collector["REVOKED"], {suite: selectors})
        paths = set(self.checker["REVOKED_CALLERS"])
        runs, expected = [], {}
        for selector in selectors:
            target = collector["REVOKED_TARGET"][selector]
            source = collector["binding"](suite, selector, collector["REVOKED"])
            self.assertEqual(source, f"crates/connect-server/tests/{suite}.rs#{selector}")
            paths.add(source.split("#")[0])
            rows = [*collector["LINKED_SETUP"], collector["DURABLE"], collector["PHYSICAL"]]
            if selector == collector["GONE"]:
                rows.append(collector["FENCED"])
            rows.append(target)
            lines = {row: [n] for n, row in enumerate(rows, 1)}
            runs.append(dict(suite=suite, selector=selector, source=source, decision_lines=lines))
            expected[target] = [source]
        linux = dict(self.proof["linux"], case_set="revoked", runs=runs, binaries={suite: "0" * 64},
                     sources={p: self.checker["digest"]((ROOT / p).read_bytes()) for p in paths})
        resolve = self.checker["supplemental_rows"]
        self.assertEqual(resolve(linux, set(expected), revoked=True), expected)
        for wrong in (runs[:1], runs[::-1], [runs[0], runs[0]]):
            with self.assertRaisesRegex(ValueError, "Incomplete or duplicate"):
                resolve(dict(linux, runs=wrong), set(expected), revoked=True)
        with self.assertRaisesRegex(ValueError, "Wrong revoked handoff coverage"):
            resolve(linux, set(expected) | {collector["FENCED"]}, revoked=True)
        with patch.dict(runs[0], decision_lines=runs[1]["decision_lines"]), self.assertRaises(ValueError):
            resolve(linux, set(expected), revoked=True)
        with self.assertRaisesRegex(ValueError, "Wrong consultation case set"):
            resolve(linux, set(expected), linked=True)
        for file in ("connect-service/src/canonical_handoff/parties.rs",
                     "connect-store/src/peer_authority/connection_media/session_offer.rs"):
            path = "crates/" + file
            self.assertIn(path, paths)
            with patch.dict(linux["sources"], {path: "a" * 64}), self.assertRaisesRegex(ValueError, "Stale"):
                resolve(linux, set(expected), revoked=True)
        del linux["sources"][path]
        with self.assertRaisesRegex(ValueError, "source inventory"):
            resolve(linux, set(expected), revoked=True)

    def test_revoked_requires_its_own_review(self):
        with patch.dict(self.proof, revoked=self.proof["linked"]):
            with patch.dict(self.verify.__globals__, REVOKED_PIN=None):
                with self.assertRaisesRegex(ValueError, "unreviewed revoked"):
                    self.verify(self.proof, self.live)
            with patch.dict(self.verify.__globals__, REVOKED_PIN=self.checker["LINKED_PIN"]):
                with self.assertRaisesRegex(ValueError, "Wrong consultation case set"):
                    self.verify(self.proof, self.live)

    def test_linked_drift_never_qualifies_a_new_trace_or_another_revision(self):
        check = self.checker["sources_current"]
        old = self.proof["linked"]["linux"]
        path = self.checker["_BINDING"]
        evidence = dict(old, sources={path: old["sources"][path]})
        check(evidence)
        with self.assertRaisesRegex(ValueError, "Stale"):
            check(evidence, historical=False)
        with self.assertRaisesRegex(ValueError, "Stale"):
            check(dict(evidence, commit=self.checker["_BASE"]))
        with self.assertRaisesRegex(ValueError, "Stale"):
            check(dict(evidence, sources={path: "0" * 64}))

    def test_unlinked_refusal_is_outside_both_historical_linked_traces(self):
        check = self.checker["sources_current"]
        for key in ("linked", "revoked"):
            prior = self.proof[key]["linux"]
            for name in ("_HANDOFF", "_FINAL_CUT", "_STORE_HANDOFF"):
                path = self.checker[name]
                evidence = dict(prior, sources={path: prior["sources"][path]})
                check(evidence)
                with self.assertRaisesRegex(ValueError, "Stale"):
                    check(evidence, historical=False)
                with self.assertRaisesRegex(ValueError, "Stale"):
                    check(dict(evidence, commit=self.checker["_SETTLED"]))
                with self.assertRaisesRegex(ValueError, "Stale"):
                    check(dict(evidence, sources={path: "0" * 64}))

    def test_settlement_roster_review_never_covers_fresh_or_other_captures(self):
        check = self.checker["sources_current"]
        old = self.proof["settled"]["linux"]
        path = self.checker["_ROSTER"]
        evidence = dict(old, sources={path: old["sources"][path]})
        check(evidence)
        with self.assertRaisesRegex(ValueError, "Stale"):
            check(evidence, historical=False)
        for key in ("_LINKED", "_REVOKED", "_BASE", "_SUPPLEMENT"):
            with self.assertRaisesRegex(ValueError, "Stale"):
                check(dict(evidence, commit=self.checker[key]))
        with self.assertRaisesRegex(ValueError, "Stale"):
            check(dict(evidence, sources={path: "0" * 64}))

    def test_reviewed_drift_is_historical_per_revision_file_and_reviewer_only(self):
        check = self.checker["sources_current"]
        prior = self.proof["supplement"]["linux"]
        path = "crates/connect-service/src/canonical_consultation.rs"
        current = self.checker["digest"]((ROOT / path).read_bytes())
        commit = prior["commit"]
        evidence = dict(prior, sources={path: "f" * 64})
        approval = (current, "independent reviewer", "specific source-only change")
        with patch.dict(self.checker["REVIEWED_DRIFT"], {}, clear=True) as reviewed, \
                patch.dict(check.__globals__, tested_digest=lambda rev, file: "f" * 64):
            for key, grant in [
                ((commit, path), (current, "", "missing reviewer")),
                ((commit, path), (current, "reviewer", "")),
                ((commit, path), ("a" * 64, *approval[1:])),
                (("0" * 40, path), approval),
                ((commit, path + ".other"), approval),
            ]:
                with patch.dict(reviewed, {key: grant}), self.assertRaisesRegex(ValueError, "Stale"):
                    check(evidence)
            reviewed[commit, path] = approval
            check(evidence)
            with self.assertRaisesRegex(ValueError, "Stale"):
                check(evidence, historical=False)
            with patch.dict(evidence["sources"], {path: "0" * 64}), self.assertRaisesRegex(ValueError, "Stale"):
                check(evidence)
            model = "orchestration/connect.yaml"
            reviewed[commit, model] = (self.checker["digest"]((ROOT / model).read_bytes()), *approval[1:])
            with patch.dict(evidence["inputs"], {model: "f" * 64}), self.assertRaisesRegex(ValueError, "Stale"):
                check(evidence)

    def test_raw_replay_cannot_succeed_from_a_summary(self):
        with TemporaryDirectory() as tmp:
            with self.assertRaises(FileNotFoundError):
                self.verify(self.proof, self.live, Path(tmp))
            (Path(tmp) / "results.json").write_text('{"complete":true}')
            with self.assertRaisesRegex(ValueError, "Wrong Linux capture"):
                self.verify(self.proof, self.live, Path(tmp))


if __name__ == "__main__":
    unittest.main()
