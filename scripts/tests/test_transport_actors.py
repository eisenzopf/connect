"""Enrollment plans preserve originals and cannot expand authority on resume."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib.transport_actors import CONTROLLERS, DEVICES, OPERATIONS, ROLES, encoded, enroll_actors, exact, new_plan, validate_plan
from lib.transport_fixture import FixtureError, publish, toml_bytes
from lib.transport_matrix import digest


class ActorPlanBoundary(unittest.TestCase):
    def setUp(self):
        self.binding = dict(cell_id="fixture-cell", binary_sha256="b" * 64, instance_sha256="a" * 64,
            admin_config_sha256="c" * 64, operations_sha256="d" * 64, source_revision="e" * 40)
        self.plan = new_plan(self.binding, 2000)

    def test_saved_plan_roundtrip_retains_all_original_ids_and_replacement_identity(self):
        saved = json.loads(encoded(self.plan))
        validate_plan(saved, self.binding, 2000, 1000)
        self.assertEqual(saved, self.plan)
        self.assertEqual([v["role"] for v in saved["identities"]], list(ROLES))
        self.assertEqual([v["name"] for v in saved["devices"]], list(DEVICES))
        self.assertEqual(saved["devices"][-1]["role"], "participant-1")
        originals = [v["operation_id"] for v in saved["identities"] + saved["devices"]]
        self.assertEqual(len(set(originals)), 9)

    def test_changed_issuer_candidate_scope_or_expiry_refuses_resume(self):
        for field in self.binding:
            with self.subTest(field=field):
                binding = dict(self.binding, **{field: "changed"})
                with self.assertRaises(FixtureError):
                    validate_plan(self.plan, binding, 2000, 1000)
        for ceiling, now in [(1999, 1000), (2000, 2000)]:
            with self.assertRaises(FixtureError):
                validate_plan(self.plan, self.binding, ceiling, now)

    def test_duplicate_operation_or_replacement_role_change_refuses(self):
        for mutate in [lambda p:p["devices"][-1].update(role="participant-2"),
                lambda p:p["devices"][1].update(operation_id=p["devices"][0]["operation_id"]),
                lambda p:p["identities"].pop(), lambda p:p.update(extra="private")]:
            plan = copy.deepcopy(self.plan)
            mutate(plan)
            with self.assertRaises(FixtureError):
                validate_plan(plan, self.binding, 2000, 1000)


    def test_media_controller_mode_preserves_four_identities_and_seven_original_device_commands(self):
        plan = new_plan(self.binding, 2000, movement_controllers=True)
        saved = json.loads(encoded(plan))
        validate_plan(saved, self.binding, 2000, 1000, movement_controllers=True)
        self.assertEqual(saved, plan)
        self.assertEqual([v["name"] for v in saved["devices"]], list(DEVICES + CONTROLLERS))
        self.assertEqual(len(saved["identities"]), 4)
        self.assertEqual([v["role"] for v in saved["devices"][-2:]], ["participant-1"] * 2)
        originals = [v["operation_id"] for v in saved["identities"] + saved["devices"]]
        self.assertEqual(len(set(originals)), 11)

    def test_saved_mode_cannot_expand_or_drop_controller_devices_on_resume(self):
        media = new_plan(self.binding, 2000, movement_controllers=True)
        with self.assertRaises(FixtureError):
            validate_plan(self.plan, self.binding, 2000, 1000, movement_controllers=True)
        with self.assertRaises(FixtureError):
            validate_plan(media, self.binding, 2000, 1000)
        for mutate in [lambda p:p["devices"][-1].update(role="participant-2"),
                lambda p:p["devices"][-1].update(operation_id=p["devices"][-2]["operation_id"]),
                lambda p:p["devices"].reverse(), lambda p:p["devices"].pop()]:
            plan = copy.deepcopy(media)
            mutate(plan)
            with self.assertRaises(FixtureError):
                validate_plan(plan, self.binding, 2000, 1000, movement_controllers=True)

    def test_controller_mode_is_an_explicit_boolean(self):
        for mode in [None, 0, 1, "true"]:
            with self.assertRaises(FixtureError):
                new_plan(self.binding, 2000, movement_controllers=mode)

    def test_exact_publication_never_replaces_existing_intent_or_symlink(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "plan.json"
            exact(path, encoded(self.plan))
            exact(path, encoded(self.plan))
            with self.assertRaises(FixtureError):
                exact(path, b"changed")
            self.assertEqual(path.read_bytes(), encoded(self.plan))
            link = Path(temp) / "linked.json"
            link.symlink_to(path)
            with self.assertRaises(FixtureError):
                exact(link, encoded(self.plan))

    def test_qualification_scope_excludes_admin_and_external_communications(self):
        self.assertFalse(set(OPERATIONS) & {"admin", "*", "installation.observe", "call_start", "sip_dial", "task"})
        self.assertTrue({"connection.replace", "session.update", "conversation.participant.remove", "stream.subscribe", "connection.end"} <= set(OPERATIONS))

    def test_enrollment_uses_the_admitted_private_root_for_all_actor_paths(self):
        class ReachedProvisioning(Exception):
            pass

        revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        with tempfile.TemporaryDirectory() as directory:
            parent = Path(directory).resolve()
            private = parent / ".local"
            private.mkdir(mode=0o700)
            instance, admin, output = private / "instance", private / "admin.toml", private / "actors"
            instance.mkdir(mode=0o700)
            binary = private / "connect"
            publish(binary, b"fixture binary")
            binary.chmod(0o700)
            signing = "ES256"
            endpoint = "127.0.0.1:12312"
            expires_at = "2099-01-01T00:00:00Z"
            publish(admin, toml_bytes(dict(endpoint=endpoint, credential="fixture", expires_at=expires_at)))
            publish(instance / "server.toml", toml_bytes(dict(http_bind=endpoint, signing_algorithm=signing)))
            publish(instance / "operator.toml", toml_bytes(dict(
                credential="fixture", signing_algorithm=signing, server_key_expires_at=expires_at)))
            publish(instance / "materialized.json", encoded(dict(
                format="connect/transport-fixture-materialization/1",
                cell_id="fixture-cell",
                candidate_source_revision=revision,
                candidate_binary_sha256=digest(binary),
                server_configuration_materialized=True,
                cell_qualified=False,
                server_config_sha256=digest(instance / "server.toml"),
                operator_config_sha256=digest(instance / "operator.toml"))))

            def public_cli(name, arguments, command):
                self.assertEqual(name, "participant-1-identity")
                self.assertEqual(arguments, ["provision", "--config", admin])
                self.assertEqual(command["type"], "identity")
                self.assertTrue((output / "plan.json").is_file())
                raise ReachedProvisioning()

            with self.assertRaisesRegex(FixtureError, "^fixture-owned-path$"):
                enroll_actors(ROOT, instance, admin, binary, output, public_cli)
            for paths in ((parent / "outside", admin, output),
                          (instance, parent / "outside", output),
                          (instance, admin, parent / "outside")):
                with self.subTest(paths=paths), self.assertRaisesRegex(FixtureError, "^fixture-owned-path$"):
                    enroll_actors(ROOT, paths[0], paths[1], binary, paths[2], public_cli, private_root=private)
            self.assertFalse(output.exists())
            with self.assertRaises(ReachedProvisioning):
                enroll_actors(ROOT, instance, admin, binary, output, public_cli, private_root=private)
            original = (output / "plan.json").read_bytes()
            with self.assertRaises(ReachedProvisioning):
                enroll_actors(ROOT, instance, admin, binary, output, public_cli, private_root=private, resume=True)
            self.assertEqual((output / "plan.json").read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
