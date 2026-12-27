"""Fixture configuration cannot broaden scope, renew trust or replace existing state."""
import ast
import copy
import importlib.util
import os
import signal
import subprocess
import datetime
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib.transport_fixture import FixtureError, INSTALLATION, inspect_seed, publish, toml_bytes


class FixtureBoundary(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        matrix = json.loads((ROOT / "contracts/gate6-transport-matrix.json").read_text())
        for name in ["contracts/gate6-transport-matrix.json", matrix["profile"], *matrix["service_contract"], *matrix["fixture_templates"]]:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(matrix) if name == "contracts/gate6-transport-matrix.json" else "fixture input")
        path = self.root / "crates/connect-store/src/lib.rs"
        path.parent.mkdir(parents=True)
        path.write_text("pub const SCHEMA_VERSION: u32 = 116;")
        path = self.root / "crates/connect-protocol/src/lib.rs"
        path.parent.mkdir(parents=True)
        path.write_bytes((ROOT / "crates/connect-protocol/src/lib.rs").read_bytes())
        self.seed = self.root / ".local/seed"
        self.seed.mkdir(parents=True, mode=0o700)
        now = datetime.datetime.now(datetime.timezone.utc)
        self.start = (now - datetime.timedelta(seconds=1)).isoformat()
        self.end = (now + datetime.timedelta(hours=1)).isoformat()
        self.server = dict(network_profile="local", bind="127.0.0.1:4433", database="state.sqlite3",
            certificate="asset-0000.bin", private_key="asset-0001.bin", signing_private_key="asset-0002.bin",
            signing_key_id="fixture-server", signing_algorithm="EdDSA", signing_key_not_before=self.start,
            signing_key_expires_at=self.end, http_bind="127.0.0.1:8080", https=[],
            limits=dict(participants=4, connections=6, sessions=2, message_bytes=65536))
        self.operator = dict(network_profile="local", endpoint="127.0.0.1:4433", server_name="localhost",
            credential="synthetic-not-a-real-bearer", identity_id="fixture-operator", device_id="fixture-device", signing_algorithm="EdDSA",
            server_key_id="fixture-server", server_algorithm="EdDSA", server_key_not_before=self.start,
            server_key_expires_at=self.end, trust_certificate="asset-0000.bin", signing_private_key="asset-0003.bin",
            server_public_key="asset-0004.bin")
        for name in ["state.sqlite3", *(f"asset-{n:04}.bin" for n in range(5))]:
            publish(self.seed / name, ("synthetic-unit-data-not-a-valid-backup:" + name).encode())
        publish(self.seed / INSTALLATION, bytes(range(48)))
        self.parameters = dict(cell_id="G6-058/ubuntu24-arm64/local/native-quic/EdDSA",
            candidate_source_revision="a" * 40, candidate_binary_sha256="b" * 64, seed_manifest_sha256="c" * 64,
            topology=dict(kind="local-loopback", server_platform="ubuntu24-arm64", client_platform="ubuntu24-arm64",
                client_emulated=False, native_endpoint="127.0.0.1:4433", server_name="localhost"), browser_origin=None)
        self.save()

    def save(self):
        for name, content in [("server.toml", toml_bytes(self.server)), ("operator.toml", toml_bytes(self.operator))]:
            path = self.seed / name
            path.write_bytes(content)
            path.chmod(0o600)
        files = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in self.seed.iterdir() if p.name != "manifest.json"}
        path = self.seed / "manifest.json"
        path.write_text(json.dumps(dict(format="connect/canonical-backup/1", snapshot=dict(schema=116), files=files, blobs={})))
        path.chmod(0o600)
        self.parameters["seed_manifest_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()

    def test_remote_requires_actual_native_arm_client_without_emulation_and_no_mac_server(self):
        self.parameters["cell_id"] = "G6-058/ubuntu24-arm64/remote-profile-fixture/native-quic/EdDSA"
        self.parameters["topology"].update(kind="ubuntu-netns", server_platform="ubuntu24-arm64",
            client_platform="ubuntu24-arm64", client_emulated=False, native_endpoint="192.168.1.104:4433")
        self.server.update(network_profile="remote", bind="192.168.1.104:4433")
        self.operator.update(network_profile="remote", endpoint="192.168.1.104:4433")
        self.save()
        self.assertEqual(inspect_seed(self.root, self.seed, self.parameters)["cell"]["status"], "not-run")
        self.parameters["topology"]["client_emulated"] = True
        with self.assertRaisesRegex(FixtureError, "fixture-topology"):
            inspect_seed(self.root, self.seed, self.parameters)
        self.parameters["cell_id"] = self.parameters["cell_id"].replace("ubuntu24-arm64", "macos-arm64")
        self.parameters["topology"].update(kind="macos-linux-guest", server_platform="macos-arm64", client_emulated=False)
        with self.assertRaisesRegex(FixtureError, "fixture-cell"):
            inspect_seed(self.root, self.seed, self.parameters)

    def test_private_seed_inspection_preserves_trust_and_does_not_admit_runtime(self):
        plan = inspect_seed(self.root, self.seed, self.parameters)
        self.assertEqual(plan["server"]["signing_key_expires_at"], self.end)
        self.assertEqual(plan["operator"]["credential"], "synthetic-not-a-real-bearer")
        self.assertEqual(plan["cell"]["status"], "not-run")
        self.assertIsNone(plan["cell"]["decoded_media"])

    def test_seed_in_alternate_private_workspace_retains_explicit_path_custody(self):
        with tempfile.TemporaryDirectory() as temporary:
            private_root = Path(temporary).resolve() / ".local"
            private_root.mkdir(mode=0o700)
            seed = private_root / "seed"
            self.seed.rename(seed)
            with self.assertRaisesRegex(FixtureError, "fixture-owned-path"):
                inspect_seed(self.root, seed, self.parameters)
            plan = inspect_seed(self.root, seed, self.parameters, private_root=private_root)
            self.assertEqual(plan["seed"], seed)
            private_root.chmod(0o755)
            with self.assertRaisesRegex(FixtureError, "fixture-owned-path"):
                inspect_seed(self.root, seed, self.parameters, private_root=private_root)

    def test_browser_cell_refuses_missing_media_or_enrollment_https_instead_of_degrading(self):
        self.parameters["cell_id"] = "G6-058/ubuntu24-arm64/local/chrome-wss-webrtc/EdDSA"
        self.parameters["browser_origin"] = "https://browser.fixture.invalid"
        for name in ("webtransport", "websocket"):
            self.server[name] = dict(mount_path="/connect", allowed_origins=[self.parameters["browser_origin"]])
        self.save()
        with self.assertRaisesRegex(FixtureError, "browser-media-required"):
            inspect_seed(self.root, self.seed, self.parameters)
        self.server["webrtc"] = dict(opaque_prevalidated_seed_field=True)
        self.save()
        with self.assertRaisesRegex(FixtureError, "enrollment-https-required"):
            inspect_seed(self.root, self.seed, self.parameters)

    def test_arm_component_requires_explicit_mode_and_preserves_matrix_inventory(self):
        from lib.transport_matrix import inventory
        before = inventory(self.root, "a" * 40)
        self.parameters["cell_id"] = "G6-058-component/ubuntu24-arm64/local/native-quic/EdDSA"
        self.parameters["topology"].update(server_platform="ubuntu24-arm64", client_platform="ubuntu24-arm64")
        with self.assertRaisesRegex(FixtureError, "fixture-cell"):
            inspect_seed(self.root, self.seed, self.parameters)
        plan = inspect_seed(self.root, self.seed, self.parameters, arm64_component=True)
        self.assertTrue(plan["cell"]["component_only"])
        self.assertEqual(plan["cell"]["status"], "not-run")
        self.assertEqual(inventory(self.root, "a" * 40), before)
        self.assertEqual(before["required_cells"], 16)
        self.parameters["topology"]["server_platform"] = "ubuntu24-x86_64"
        with self.assertRaisesRegex(FixtureError, "fixture-topology"):
            inspect_seed(self.root, self.seed, self.parameters, arm64_component=True)

    def test_arm_component_cannot_impersonate_a_required_cell_or_browser_or_remote(self):
        for identity in [self.parameters["cell_id"],
                "G6-058-component/ubuntu24-arm64/remote-profile-fixture/native-quic/EdDSA",
                "G6-058-component/ubuntu24-arm64/local/chrome-wss-webrtc/EdDSA"]:
            with self.subTest(identity=identity):
                self.parameters["cell_id"] = identity
                with self.assertRaisesRegex(FixtureError, "fixture-arm64-component"):
                    inspect_seed(self.root, self.seed, self.parameters, arm64_component=True)

    def test_wrong_signing_network_or_expiry_cannot_be_rewritten_as_a_valid_cohort(self):
        base = copy.deepcopy(self.server)
        for key, value in [("signing_algorithm", "ES256"), ("network_profile", "remote"),
                ("signing_key_expires_at", (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=2)).isoformat())]:
            with self.subTest(field=key):
                self.server = copy.deepcopy(base)
                self.server[key] = value
                self.save()
                with self.assertRaises(FixtureError):
                    inspect_seed(self.root, self.seed, self.parameters)

    def test_external_components_or_changed_contact_refuse_before_restoration(self):
        self.server["provider_voice"] = dict(endpoint="https://never-contact.invalid")
        self.save()
        with self.assertRaisesRegex(FixtureError, "external-component"):
            inspect_seed(self.root, self.seed, self.parameters)
        del self.server["provider_voice"]
        self.save()
        self.parameters["topology"]["native_endpoint"] = "127.0.0.1:9999"
        with self.assertRaisesRegex(FixtureError, "provisioned-contact"):
            inspect_seed(self.root, self.seed, self.parameters)

    def test_server_signer_cannot_reuse_operator_or_tls_private_material(self):
        for name in ("asset-0001.bin", "asset-0003.bin"):
            with self.subTest(shared_with=name):
                (self.seed / "asset-0002.bin").write_bytes((self.seed / name).read_bytes())
                self.save()
                with self.assertRaisesRegex(FixtureError, "distinct-signing-domains"):
                    inspect_seed(self.root, self.seed, self.parameters)

    def test_operator_algorithm_must_match_the_actual_client_cohort(self):
        self.operator["signing_algorithm"] = "ES256"
        self.save()
        with self.assertRaisesRegex(FixtureError, "signing-profile"):
            inspect_seed(self.root, self.seed, self.parameters)

    def test_current_serde_omitted_session_default_is_resolved_without_rewriting_seed(self):
        del self.server["limits"]["sessions"]
        self.save()
        original = (self.seed / "server.toml").read_bytes()
        plan = inspect_seed(self.root, self.seed, self.parameters)
        self.assertNotIn("sessions", plan["server"]["limits"])
        self.assertEqual((self.seed / "server.toml").read_bytes(), original)
        self.server["limits"]["sessions"] = 1
        self.save()
        with self.assertRaisesRegex(FixtureError, "workload-capacity"):
            inspect_seed(self.root, self.seed, self.parameters)

    def test_omitted_session_default_must_be_bound_to_the_current_source_contract(self):
        del self.server["limits"]["sessions"]
        self.save()
        path = self.root / "crates/connect-protocol/src/lib.rs"
        path.write_text(path.read_text().replace('default = "default_sessions"', 'default = "other_sessions"'))
        with self.assertRaisesRegex(FixtureError, "session-default-contract"):
            inspect_seed(self.root, self.seed, self.parameters)

    def test_full_size_native_payload_requires_explicit_seed_capacity_without_rewriting_it(self):
        for limit in (None, True, 16384, 65535):
            with self.subTest(limit=limit):
                if limit is None:
                    self.server["limits"].pop("message_bytes", None)
                else:
                    self.server["limits"]["message_bytes"] = limit
                self.save()
                before = {p.name: p.read_bytes() for p in self.seed.iterdir()}
                with self.assertRaisesRegex(FixtureError, "workload-message-limit"):
                    inspect_seed(self.root, self.seed, self.parameters)
                self.assertEqual({p.name: p.read_bytes() for p in self.seed.iterdir()}, before)
        for limit in (65536, 131072):
            with self.subTest(limit=limit):
                self.server["limits"]["message_bytes"] = limit
                self.save()
                self.assertEqual(inspect_seed(self.root, self.seed, self.parameters)["server"]["limits"]["message_bytes"], limit)

    def test_symlink_or_public_secret_asset_refuses(self):
        path = self.seed / "asset-0000.bin"
        original = path.read_bytes()
        path.chmod(0o644)
        with self.assertRaises(FixtureError):
            inspect_seed(self.root, self.seed, self.parameters)
        path.unlink()
        elsewhere = self.root / "elsewhere"
        elsewhere.write_bytes(original)
        path.symlink_to(elsewhere)
        with self.assertRaises(FixtureError):
            inspect_seed(self.root, self.seed, self.parameters)

    def test_journal_installation_is_required_bound_private_and_exact(self):
        path = self.seed / INSTALLATION
        original = path.read_bytes()
        plan = inspect_seed(self.root, self.seed, self.parameters)
        self.assertEqual(plan["seed_files"][INSTALLATION], hashlib.sha256(original).hexdigest())
        path.write_bytes(bytes(48))
        with self.assertRaisesRegex(FixtureError, "seed-integrity"):
            inspect_seed(self.root, self.seed, self.parameters)
        for content in (b"", original[:-1], original + b"x"):
            path.write_bytes(content)
            self.save()
            with self.assertRaisesRegex(FixtureError, "seed-installation"):
                inspect_seed(self.root, self.seed, self.parameters)
        path.write_bytes(original)
        path.chmod(0o640)
        self.save()
        with self.assertRaisesRegex(FixtureError, "private-file"):
            inspect_seed(self.root, self.seed, self.parameters)
        path.unlink()
        self.save()
        with self.assertRaisesRegex(FixtureError, "seed-inventory"):
            inspect_seed(self.root, self.seed, self.parameters)

    def test_only_the_exact_journal_installation_name_joins_the_closed_inventory(self):
        for name in (INSTALLATION + ".old", "other.durable-installation", "state.sqlite3-wal"):
            with self.subTest(name=name):
                path = self.seed / name
                publish(path, bytes(48))
                self.save()
                with self.assertRaisesRegex(FixtureError, "seed-asset"):
                    inspect_seed(self.root, self.seed, self.parameters)
                path.unlink()

    def test_toml_string_injection_stays_data_and_exclusive_publish_preserves_original(self):
        content = 'private\n[provider_voice]\nendpoint="https://never-contact.invalid"'
        data = dict(name=content, https=[dict(surface="application", allowed_origins=["https://browser.fixture.invalid"])], nested=dict(enabled=True))
        self.assertEqual(tomllib.loads(toml_bytes(data).decode()), data)
        path = self.root / ".local/existing.toml"
        publish(path, b"original")
        with self.assertRaises(FileExistsError):
            publish(path, b"replacement")
        self.assertEqual(path.read_bytes(), b"original")
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)


class FixtureExecutableEvidence(unittest.TestCase):
    def test_nonresponding_peer_is_joined_before_next_application_probe(self):
        # Exercise the production launcher against an actual stuck process.
        # Its short injected budget changes only duration, not cleanup or the
        # exact application-entry response required by the producer.
        def load(name, filename):
            spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / filename)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module

        producer = load("stalled_fixture_startup", "check-transport-fixtures.py")
        launcher = load("stalled_fixture_launcher", "check-linux-package-build.py")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            peer = root / "sealed-peer"
            peer.write_text(f"#!{sys.executable}\nimport time\ntime.sleep(60)\n")
            peer.chmod(0o700)
            children = []
            actual_popen = subprocess.Popen

            def observe(*args, **kwargs):
                child = actual_popen(*args, **kwargs)
                children.append(child)
                return child

            def bounded(command, log, env, budget):
                self.assertEqual(budget, 8)
                return launcher.run_bounded(command, log, env, 0.25, cwd=root)

            with patch.object(launcher.subprocess, "Popen", side_effect=observe):
                result = producer.peer_startup_probe(bounded, peer, root / "stalled.log", dict(os.environ))
            self.assertFalse(result["passed"])
            self.assertEqual(result["exit_code"], "timeout")
            self.assertEqual(len(children), 1)
            self.assertEqual(children[0].returncode, -signal.SIGKILL)
            with self.assertRaises(ProcessLookupError):
                os.killpg(children[0].pid, 0)

            next_peer = root / "next-sealed-peer"
            reply = json.dumps({"format": "connect/physical-peer-startup/1"})
            next_peer.write_text(f"#!{sys.executable}\nprint({reply!r})\n")
            next_peer.chmod(0o700)
            def normal(command, log, env, budget):
                return launcher.run_bounded(command, log, env, budget, cwd=root)
            next_result = producer.peer_startup_probe(normal, next_peer, root / "next.log", dict(os.environ))
            self.assertTrue(next_result["passed"])
            self.assertEqual((root / "stalled.log").read_bytes(), b"")

    def test_peer_startup_requires_exact_ack_from_the_sealed_executable(self):
        path = ROOT / "scripts/check-transport-fixtures.py"
        spec = importlib.util.spec_from_file_location("physical_fixture_startup", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as temporary:
            peer = Path(temporary) / "sealed-peer"
            log = Path(temporary) / "startup.log"
            env = {"CONNECT_G6_TARGET_SETUP_TRACE": "1"}
            for code, output, expected in (
                (0, '{"format":"connect/physical-peer-startup/1"}', True),
                ("timeout", '', False),
                (0, '{"format":"another-executable"}', False),
                (1, '{"format":"connect/physical-peer-startup/1"}', False),
            ):
                with self.subTest(code=code, output=output):
                    def launch(cmd, path, observed_env, timeout):
                        self.assertEqual(cmd, [str(peer), "--fixture-startup-probe"])
                        self.assertEqual(timeout, 8)
                        self.assertNotIn("CONNECT_G6_TARGET_SETUP_TRACE", observed_env)
                        path.write_text(output)
                        return code

                    result = module.peer_startup_probe(launch, peer, log, env)
                    self.assertEqual(result["passed"], expected)
                    self.assertEqual(result["exit_code"], code)
                    self.assertIn("CONNECT_G6_TARGET_SETUP_TRACE", env)

    def test_missing_sealed_executable_does_not_replace_earlier_failure(self):
        path = ROOT / "scripts/check-transport-fixtures.py"
        tree = ast.parse(path.read_text())
        assignment = next(node for node in ast.walk(tree)
            if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Subscript)
            and isinstance(node.targets[0].slice, ast.Constant)
            and node.targets[0].slice.value == "executables_unchanged")
        guard = next((node for node in ast.walk(tree) if isinstance(node, ast.Try)
                      and assignment in node.body), assignment)
        verify = compile(ast.Module(body=[guard], type_ignores=[]), str(path), "exec")
        with tempfile.TemporaryDirectory() as temporary:
            binary = Path(temporary) / "connect"
            peer = Path(temporary) / "physical-media-peer"
            expected = hashlib.sha256(b"sealed").hexdigest()
            for binary_exists, peer_exists in ((False, False), (True, False), (True, True)):
                with self.subTest(binary_exists=binary_exists, peer_exists=peer_exists):
                    for executable, present in ((binary, binary_exists), (peer, peer_exists)):
                        if present:
                            executable.write_bytes(b"sealed")
                    report = dict(failure={"phase": "compile"}, binary_sha256=expected, peer_binary_sha256=expected)
                    exec(verify, dict(binary=binary, peer=peer, remote=None, media_workload=True,
                                      digest=lambda p: hashlib.sha256(p.read_bytes()).hexdigest(), report=report))
                    self.assertEqual(report["executables_unchanged"], binary_exists and peer_exists)
                    self.assertEqual(report["failure"], {"phase": "compile"})


class OriginalServerPhysicalCustody(unittest.TestCase):
    def producer_cleanup(self, process, report):
        # Execute the actual producer finally branch, including its poll/wait
        # ordering. A helper-only test would miss the old already-exited skip.
        path = ROOT / "scripts/check-transport-fixtures.py"
        spec = importlib.util.spec_from_file_location("physical_fixture_producer", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        tree = ast.parse(path.read_text())
        branch = next(node for node in ast.walk(tree) if isinstance(node, ast.If)
            and ast.unparse(node.test).startswith("namespace is None and server is not None"))
        environment = dict(namespace=None, server=process, report=report, signal=signal,
                           subprocess=subprocess, os=os, record_server_exit=getattr(module, "record_server_exit", None))
        exec(compile(ast.fix_missing_locations(ast.Module(body=[branch], type_ignores=[])), str(path), "exec"), environment)

    def report(self, process):
        return dict(passed=False, servers=[dict(original_joined=False, original_pid=process.pid)], native_programme_started=False,
                    packet_capture=dict(owner_created=False))

    def test_natural_nonzero_server_exit_records_custody_without_passing_shutdown(self):
        from lib.vm_workload_lease import cleanup_evidence
        for code in (0, 1):
            with self.subTest(code=code):
                process = subprocess.Popen([sys.executable, "-c", "raise SystemExit(" + str(code) + ")"],
                                           start_new_session=True)
                self.assertEqual(process.wait(timeout=5), code)
                report = self.report(process)
                self.producer_cleanup(process, report)
                row = report["servers"][0]
                self.assertEqual(row["original_pid"], process.pid)
                self.assertEqual(row["original_exit_code"], code)
                self.assertTrue(row["original_process_group_joined"])
                self.assertEqual(row["original_joined"], code == 0)
                self.assertFalse(row["original_forced"])
                self.assertFalse(report["passed"])
                self.assertTrue(cleanup_evidence(report)["confirmed"])

    def test_missing_or_foreign_server_pid_never_borrows_another_process_join(self):
        from lib.vm_workload_lease import cleanup_evidence
        class Process:
            pid = 2147483647
            returncode = 1
            def poll(self): return 1
            def wait(self, timeout=None): return 1
        for pid in (None, 2147483646):
            with self.subTest(pid=pid):
                process = Process()
                report = self.report(process)
                row = report["servers"][0]
                if pid is None:
                    del row["original_pid"]
                else:
                    row["original_pid"] = pid
                with patch.object(os, "killpg") as group:
                    with self.assertRaisesRegex(AssertionError, "PID receipt mismatch"):
                        self.producer_cleanup(process, report)
                group.assert_not_called()
                self.assertFalse(row["original_joined"])
                self.assertFalse(cleanup_evidence(report)["confirmed"])
        process = Process()
        process.returncode = 2
        report = self.report(process)
        with patch.object(os, "killpg") as group:
            with self.assertRaisesRegex(AssertionError, "wait receipt mismatch"):
                self.producer_cleanup(process, report)
        group.assert_not_called()
        self.assertFalse(cleanup_evidence(report)["confirmed"])

    def test_forced_live_and_unobservable_server_groups_never_prove_custody(self):
        from lib.vm_workload_lease import cleanup_evidence
        class Process:
            pid = 2147483647
            def poll(self): return None
            def send_signal(self, value): self.signal = value
            def wait(self, timeout=None):
                if timeout is not None and self.force:
                    raise subprocess.TimeoutExpired("original-server", timeout)
                self.returncode = -signal.SIGKILL if self.force else 1
                return self.returncode
        for kind in ("forced", "live", "unknown"):
            with self.subTest(kind=kind):
                process = Process()
                process.force = kind == "forced"
                report = self.report(process)
                def group(pid, value):
                    self.assertEqual(pid, process.pid)
                    if value == signal.SIGKILL: return
                    if kind == "forced": raise ProcessLookupError()
                    if kind == "unknown": raise PermissionError()
                with patch.object(os, "killpg", side_effect=group):
                    self.producer_cleanup(process, report)
                self.assertFalse(report["servers"][0]["original_process_group_joined"])
                self.assertFalse(report["servers"][0]["original_joined"])
                self.assertFalse(cleanup_evidence(report)["confirmed"])
                self.assertFalse(report["passed"])


if __name__ == "__main__":
    unittest.main()
