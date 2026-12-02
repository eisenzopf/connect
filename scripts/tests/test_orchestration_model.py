"""Design compiler and reference-reducer tests. No application or adapter runs here."""

import copy
import importlib.util
from pathlib import Path
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "check-orchestration-model.py"
SPEC = importlib.util.spec_from_file_location("orchestration_model", SCRIPT)
reference = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(reference)


class OrchestrationModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.original, cls.audit, cls.proofs = reference.load()
        cls.traces = reference.read(reference.DIRECTORY / "model-traces.json")

    def setUp(self):
        self.model = copy.deepcopy(self.original)

    def compile(self):
        return reference.compile_model(self.model, self.audit, self.proofs)

    def mutate(self, row_id):
        return next(r for r in self.model["transitions"] if r["id"] == row_id)

    def test_reviewed_traces(self):
        reference.validate_traces(self.model, self.compile(), self.traces)

    def test_rejects_two_enabled_transitions_for_same_event(self):
        duplicate = dict(self.model["transitions"][0], id="OTHER-ID")
        self.model["transitions"].append(duplicate)
        with self.assertRaisesRegex(ValueError, "ambiguous state match"):
            self.compile()

    def test_detects_lost_effect_recovery(self):
        row = self.mutate("ORCH-NOTIFY/repeat-notice")
        row["emit"] = ["core.compareAndPublishOriginal"]
        with self.assertRaisesRegex(ValueError, "effect sequence mismatch"):
            reference.validate_traces(self.model, self.compile(), self.traces)

    def test_detects_skipped_audio(self):
        self.mutate("ORCH-CONNECTION-CONFIRM/private-ready")["guards"].remove("usableTracks")
        # Reproduce a fallback which accepts any generation-matching frame.
        self.model["events"]["decoder-ready"]["fields"].pop("readyTracks")
        traces = copy.deepcopy(self.traces)
        for case in traces["cases"]:
            for step in case["steps"]:
                if step["event"] == "decoder-ready":
                    step.get("inputs", {}).pop("readyTracks", None)
        with self.assertRaisesRegex(ValueError, "M01/decoder-ready"):
            reference.validate_traces(self.model, self.compile(), traces)

    def test_receipt_cannot_trigger_retirement(self):
        self.mutate("ORCH-NOTIFY/ack")["emit"] = ["adapter.retireOldReceiver"]
        with self.assertRaisesRegex(ValueError, "M01/publication-receipt"):
            reference.validate_traces(self.model, self.compile(), self.traces)

    def test_codified_inputs_reject_unknown_event_without_state_change(self):
        state = {key: r["initial"] for key, r in self.model["regions"].items()}
        with self.assertRaisesRegex(ValueError, "Unregistered event"):
            reference.decide(self.model, self.compile(), state, "native.rtp-packet", {}, {})

    def test_guard_operands_are_typed(self):
        self.model["events"]["publication-receipt"]["fields"]["binding"] = "u64"
        with self.assertRaisesRegex(ValueError, "incompatible guard"):
            self.compile()

    def test_foreign_resource_write_rejected(self):
        self.model["transitions"][0]["assign"]["Session.engagement"] = "ended"
        with self.assertRaisesRegex(ValueError, "invalid assignment"):
            self.compile()

    def test_missing_public_command_is_detected(self):
        self.model["events"]["artifact_finish"]["source"] = "absent"
        with self.assertRaisesRegex(ValueError, "missing public inputs"):
            self.compile()

    def test_unbound_native_effect_rejected(self):
        self.mutate("ORCH-REPLACE/request-publish")["emit"] = ["adapter.cutIfReady"]
        with self.assertRaisesRegex(ValueError, "unknown effect"):
            self.compile()

    def test_compile_rejects_dead_states(self):
        self.model["regions"]["Connection.selection"]["states"].append("stuck")
        with self.assertRaisesRegex(ValueError, "unreachable"):
            self.compile()

    def test_empty_track_set_does_not_open_a_candidate(self):
        self.assertFalse(reference.valid([], "trackSet"))
        self.assertFalse(reference.valid(["camera", "camera"], "trackSet"))

    def test_boolean_deadline_rejected(self):
        self.assertFalse(reference.valid(True, "u64"))

    def test_unknown_schema_field_is_rejected(self):
        self.model["transitions"][0]["ignoreDeadline"] = True
        with self.assertRaisesRegex(ValueError, "unexpected field"):
            self.compile()


if __name__ == "__main__":
    unittest.main()
