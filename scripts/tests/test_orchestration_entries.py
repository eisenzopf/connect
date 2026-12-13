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


class InstalledSuccessors(unittest.TestCase):
    """A negotiated successor that a locked patch installs needs its own classification."""

    def setUp(self):
        self.bindings = {
            "envelopes": {},
            "rule_bindings": {"ORCH-NOTIFY": {}, "ORCH-REPLACE": {}, "BOUND-AUTH": {}},
            "negotiated_successor_envelopes": {
                "handoff.received": {"rule": "ORCH-NOTIFY"},
                "handoff.readiness": {"rule": "ORCH-NOTIFY"},
            },
        }
        self.audit = {"envelopes": [], "boundary_rules": [{"id": "BOUND-AUTH"}]}
        self.model = {"transitions": [{"family": "ORCH-NOTIFY", "on": "ack"},
                                      {"family": "ORCH-REPLACE", "on": "presented"}],
                      "events": {"ack": {"source": "publication-receipt"},
                                 "presented": {"source": "move.presented"}}}
        self.installed = {"handoff.received": {
            "entry_role": TYPED, "rules": ["ORCH-NOTIFY"],
            "normalized_event_source": "publication-receipt",
            "installed_by": "patches/rvoip/wire.patch"}}

    def check(self, *discovered, installed=None):
        CHECK["check_envelopes"](set(discovered), self.bindings, self.audit, self.model,
                                 self.installed if installed is None else installed)

    def test_a_classified_successor_routes_through_its_normalized_event(self):
        self.check("handoff.received")

    def test_an_unclassified_installed_successor_is_refused(self):
        with self.assertRaisesRegex(ValueError, "unreviewed .*'handoff.received'"):
            self.check("handoff.received", installed={})

    def test_a_classification_without_a_registration_is_refused(self):
        with self.assertRaisesRegex(ValueError, "missing .*'handoff.received'"):
            self.check()

    def test_only_a_planned_successor_can_be_classified_as_installed(self):
        self.installed["message.purge"] = dict(self.installed.pop("handoff.received"))
        with self.assertRaisesRegex(ValueError, "not a negotiated successor"):
            self.check("message.purge")

    def test_the_classification_keeps_the_planned_rule(self):
        self.installed["handoff.received"]["rules"] = ["ORCH-REPLACE"]
        self.installed["handoff.received"]["normalized_event_source"] = "move.presented"
        with self.assertRaisesRegex(ValueError, "dropped its planned rule ORCH-NOTIFY"):
            self.check("handoff.received")

    def test_the_normalized_event_must_belong_to_the_classified_rule(self):
        self.installed["handoff.received"]["normalized_event_source"] = "move.presented"
        with self.assertRaisesRegex(ValueError, "wrong semantic owner for handoff.received"):
            self.check("handoff.received")

    def test_a_typed_successor_without_a_normalized_event_is_unrouted(self):
        del self.installed["handoff.received"]["normalized_event_source"]
        with self.assertRaisesRegex(ValueError, "wrong semantic owner for handoff.received"):
            self.check("handoff.received")

    def test_an_unclassified_successor_stays_pending(self):
        with self.assertRaisesRegex(ValueError, "unreviewed .*'handoff.readiness'"):
            self.check("handoff.received", "handoff.readiness")

    def test_an_outbound_notice_cannot_be_routed_as_a_command(self):
        self.model["events"]["ack"]["source"] = "handoff.received"
        self.installed["handoff.received"] = {"entry_role": "attributed-observation-or-projection",
                                              "rules": ["ORCH-NOTIFY", "BOUND-AUTH"],
                                              "installed_by": "patches/rvoip/wire.patch"}
        with self.assertRaisesRegex(ValueError, "routed as a command"):
            self.check("handoff.received")

    def installation(self, patch_text, locked=("patches/rvoip/wire.patch",)):
        lock = {"patches": [{"path": p} for p in locked]}
        CHECK["check_installation"](self.installed, lock, lambda path: patch_text)

    def test_the_installing_patch_registers_the_wire_name(self):
        self.installation('+    #[serde(rename = "handoff.received")]\n+    HandoffReceived(Receipt),\n')

    def test_a_patch_that_does_not_register_the_name_is_refused(self):
        with self.assertRaisesRegex(ValueError, "does not register handoff.received"):
            self.installation('+    #[serde(rename = "handoff.published")]\n')

    def test_a_removed_registration_does_not_count(self):
        with self.assertRaisesRegex(ValueError, "does not register handoff.received"):
            self.installation('-    #[serde(rename = "handoff.received")]\n')

    def test_the_installing_patch_must_be_locked(self):
        with self.assertRaisesRegex(ValueError, "outside the source lock"):
            self.installation('+    #[serde(rename = "handoff.received")]\n', locked=())

    def test_a_pending_successor_cannot_be_installed_under_a_legacy_entry(self):
        self.bindings["envelopes"]["handoff.readiness"] = {"entry_role": TYPED, "rules": ["ORCH-NOTIFY"]}
        self.audit["envelopes"].append({"type": "handoff.readiness", "entry_role": TYPED})
        self.model["events"]["ack"]["source"] = "handoff.readiness"
        self.installed["handoff.received"]["normalized_event_source"] = "handoff.readiness"
        with self.assertRaisesRegex(ValueError, "negotiated successor installed"):
            self.check("handoff.received", "handoff.readiness")
