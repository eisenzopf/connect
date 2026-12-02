"""Counterexamples to bidirectional production entry coverage."""
from pathlib import Path
import runpy
import unittest


CHECK = runpy.run_path(str(Path(__file__).resolve().parents[1] / "check-orchestration-entries.py"))
TYPED = "typed-command-or-native-readiness"


class EntryCoverage(unittest.TestCase):
    def setUp(self):
        self.bindings = {
            "envelopes": {"message.send": {"entry_role": TYPED, "rules": ["ORCH-MESSAGE"]}},
            "rule_bindings": {"ORCH-MESSAGE": {}, "BOUND-READ": {}},
            "negotiated_successor_envelopes": {},
        }
        self.audit = {"envelopes": [{"type": "message.send", "entry_role": TYPED}],
                      "boundary_rules": [{"id": "BOUND-READ"}]}
        self.model = {"transitions": [{"family": "ORCH-MESSAGE", "on": "send"}],
                      "events": {"send": {"source": "message.send"}}}

    def check(self, *discovered):
        CHECK["check_envelopes"](set(discovered), self.bindings, self.audit, self.model)

    def test_new_product_registration_requires_classification(self):
        with self.assertRaisesRegex(ValueError, "unreviewed .*'message.purge'"):
            self.check("message.send", "message.purge")

    def test_orphan_plan_entry_requires_an_installed_registration(self):
        with self.assertRaisesRegex(ValueError, "missing .*'message.send'"):
            self.check()

    def test_command_cannot_be_classified_as_query(self):
        self.bindings["envelopes"]["message.send"]["entry_role"] = "authorized-query-or-subscription"
        with self.assertRaisesRegex(ValueError, "misclassified wire role"):
            self.check("message.send")

    def test_an_existing_but_unrelated_family_cannot_own_send(self):
        self.model["events"]["retire"] = {"source": "artifact.retire"}
        self.model["transitions"].append({"family": "ORCH-FILE-RETIRE", "on": "retire"})
        self.bindings["rule_bindings"]["ORCH-FILE-RETIRE"] = {}
        self.bindings["envelopes"]["message.send"]["rules"] = ["ORCH-FILE-RETIRE"]
        with self.assertRaisesRegex(ValueError, "wrong semantic owner for message.send"):
            self.check("message.send")

    def test_missing_model_route_is_detected_even_if_family_exists(self):
        self.model["events"]["send"]["source"] = "journal.sent"
        with self.assertRaisesRegex(ValueError, "wrong semantic owner for message.send"):
            self.check("message.send")

    def test_runtime_variant_cannot_report_another_wire_kind(self):
        source = '''
pub enum Payload {
    #[serde(rename = "message.send")]
    MessageSend(Send),
}
pub fn kind(&self) -> &'static str {
    match self {
        Self::MessageSend(_) => "message.history",
    }
}
pub const REGISTRY: &[(&str, bool, bool)] = &[("message.send", true, false),];
'''
        with self.assertRaisesRegex(ValueError, "serializer/kind dispatch"):
            CHECK["discover_envelopes"](source)
