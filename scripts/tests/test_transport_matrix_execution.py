"""Matrix scheduling must preserve failed, missing and mismatched cell evidence."""
import contextlib
import copy
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib.transport_matrix import inventory
from lib.transport_matrix_execution import configure_execution, merge_hosts, record_native_result, select_cells

loader = importlib.util.spec_from_file_location("matrix_driver", ROOT / "scripts/run-gate6-transport-matrix.py")
driver = importlib.util.module_from_spec(loader)
loader.loader.exec_module(driver)


class MatrixExecution(unittest.TestCase):
    def setUp(self):
        # Scheduling is under test. The real lease waits for the ARM guest.
        lease = patch.object(driver, "GuardedVmWorkloadLease", side_effect=contextlib.nullcontext)
        lease.start()
        self.addCleanup(lease.stop)

    def test_preflight_rejects_wrong_chrome_product_at_pinned_version(self):
        expected = driver.load_contract(ROOT)["expected_browsers_by_client_platform"]["ubuntu24-arm64"]["chrome"]
        for product, matches in (("Google Chrome", False), ("Google Chrome for Testing", True)):
            with self.subTest(product=product), \
                 patch.object(driver.platform, "system", return_value="Linux"), \
                 patch.object(driver.platform, "machine", return_value="aarch64"), \
                 patch.object(driver.platform, "freedesktop_os_release",
                              return_value={"ID": "ubuntu", "VERSION_ID": "24.04"}), \
                 patch.object(driver, "command_version", side_effect=lambda argv:
                              f"{product} {expected}" if argv[0] == "/pinned/chrome" else None):
                chrome = driver.probe(chrome="/pinned/chrome")["browsers"]["chrome"]
                self.assertIs(chrome["matches_frozen_version"], matches)

    def test_only_the_arm_linux_guest_can_execute_a_configuration(self):
        for system, machine in (("Darwin", "arm64"), ("Linux", "x86_64")):
            with self.subTest(system=system), patch.object(driver.platform, "system", return_value=system), \
                 patch.object(driver.platform, "machine", return_value=machine), \
                 self.assertRaisesRegex(ValueError, "Ubuntu ARM guest"):
                driver.probe()
        with self.assertRaisesRegex(ValueError, "Unapproved execution platform"):
            self.matrix("macos-arm64")

    def test_full_run_checks_every_example_before_the_guest_starts(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(driver.subprocess, "run") as prepare, \
             patch.object(driver, "check_example_lockfiles") as check:
            driver.prepare_host(Path(temp))
        self.assertEqual(prepare.call_args.args[0], ["bash", "scripts/prepare-dependencies.sh"])
        check.assert_called_once()
        self.assertEqual(check.call_args.args[0], ROOT)
        self.assertEqual(len(check.call_args.args), 2, "no limit to the examples built in the guest")

    def matrix(self, host="ubuntu24-arm64"):
        return configure_execution(inventory(ROOT, "a" * 40), dict(server=host,
            browsers={name: dict(matches_frozen_version=True) for name in ("chrome", "firefox")},
            owned_systemd_vm=False, execution_blockers=[]))

    def result(self, cell, passed=True):
        return dict(format="connect/transport-fixture-rehearsal/1", source_revision="a" * 40,
                    host=dict(platform=cell["server"]), signing_algorithm=cell["signing"],
                    network_profile="local", passed=passed, source_inputs_unchanged=True,
                    executables_unchanged=True, sdk_dist_inputs_unchanged=True)

    def local_cells(self, matrix):
        return [c for c in matrix["cells"] if c["execution"]["runnable"]]

    def test_all_16_cells_remain_visible_when_only_two_workloads_are_runnable(self):
        matrix = self.matrix()
        self.assertEqual(len(matrix["cells"]), 16)
        ready = self.local_cells(matrix)
        self.assertEqual(len(ready), 2)
        self.assertEqual({c["signing"] for c in ready}, {"EdDSA", "ES256"})
        self.assertTrue(all(c["transport"] == "native-quic" and c["network"] == "local" for c in ready))
        self.assertTrue(all(c["execution"]["completion_blockers"] for c in matrix["cells"]))
        self.assertFalse(matrix["matrix_qualified"])

    def test_first_failure_does_not_prevent_second_cell_execution_or_qualify_it(self):
        for first_raises in (False, True):
            matrix = self.matrix()
            cells = self.local_cells(matrix)
            visited = []

            def execute(cell):
                visited.append(cell["id"])
                if len(visited) == 1 and first_raises:
                    raise RuntimeError("fixture refused before report")
                passed = len(visited) == 2
                return self.result(cell, passed), "b" * 64, 0 if passed else 1

            with tempfile.TemporaryDirectory() as temp:
                driver.execute_selected(matrix, [c["id"] for c in cells], Path(temp), execute)
                saved = json.loads((Path(temp) / "matrix.json").read_text())
                self.assertEqual(len(saved["cells"]), 16)
                self.assertFalse(saved["matrix_qualified"])
            self.assertEqual(visited, [c["id"] for c in cells])
            self.assertEqual([c["status"] for c in cells], ["failed", "incomplete"])
            self.assertTrue(all(r["status"] == "not-run" for c in cells for r in c["check_results"].values()))

    def test_exited_build_is_archived_and_the_next_cell_runs(self):
        for network, exit_code, continues in (("local", 101, True), ("local", "timeout", False),
                                              ("remote-profile-fixture", 101, True)):
            with self.subTest(network=network, exit_code=exit_code), tempfile.TemporaryDirectory() as temp:
                output, visited = Path(temp), []
                cells = [dict(id=signing, server="macos-arm64", network=network, transport="native-quic",
                              signing=signing, status="not-run", required_checks=["media"],
                              execution=dict(runnable=True, attempted=False)) for signing in ("EdDSA", "ES256")]
                matrix = dict(source_revision="a" * 40, requested_stage="full", execution_phase="mac-local-test",
                              execution_environment=dict(server="macos-arm64"), cells=cells)

                def execute(cell):
                    visited.append(cell["id"])
                    directory = output / "cells/macos-arm64" / network / "native-quic" / cell["signing"]
                    directory.mkdir(parents=True)
                    (directory / "peer-compile.log").write_text("cannot update the lock file")
                    return dict(format="connect/transport-fixture-rehearsal/1", passed=False, servers=[],
                                native_programme_started=False, source_inputs_unchanged=True,
                                compile_exit_code=0, peer_compile_exit_code=exit_code,
                                failure=dict(phase="compile-independent-physical-media-peer",
                                             name="AssertionError")), "b" * 64, 1

                def evaluated(cell, *_args, **_kwargs):
                    cell.update(status="failed", check_results={"media": {"status": "failed"}})

                with patch.object(driver.platform, "system", return_value="Darwin"), \
                     patch.object(driver, "summarize"), patch.object(driver, "evaluate_cell", side_effect=evaluated), \
                     patch("lib.matrix_archive.preflight"):
                    driver.execute_selected(matrix, ["EdDSA", "ES256"], output, execute,
                                            drain_guest=lambda *_: self.fail("no guest was started"))
                archives = list(output.rglob("*.tar.gz"))
                if continues:
                    self.assertEqual(visited, ["EdDSA", "ES256"])
                    self.assertEqual([c["status"] for c in cells], ["failed", "failed"])
                    self.assertEqual(len(archives), 2)
                else:
                    self.assertEqual(visited, ["EdDSA"])
                    self.assertEqual([c["status"] for c in cells], ["failed", "blocked"])
                    self.assertEqual(archives, [])

    def test_stale_example_lock_file_is_named_before_any_configuration(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            with (root / "prepare.log").open("x") as log:
                with self.assertRaisesRegex(ValueError, "No example lock files"):
                    driver.check_example_lockfiles(root, log)
                for name in ("current", "stale"):
                    (root / "examples" / name).mkdir(parents=True)
                    (root / "examples" / name / "Cargo.lock").touch()
                (root / "examples/without-lock").mkdir()
                checked = []

                def cargo(command, **_):
                    self.assertIn("--locked", command)
                    checked.append(Path(command[-1]).parent.name)
                    return driver.subprocess.CompletedProcess(command, 101 if checked[-1] == "stale" else 0)

                with patch.object(driver.subprocess, "run", side_effect=cargo):
                    with self.assertRaisesRegex(ValueError, "examples/stale$"):
                        driver.check_example_lockfiles(root, log)
                    self.assertEqual(checked, ["current", "stale"])
                    (root / "examples/stale/Cargo.lock").unlink()
                    driver.check_example_lockfiles(root, log)

    def test_offline_worker_checks_only_the_example_its_configurations_build(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for name in ("connector-template", "rust-sdk-journey"):
                (root / "examples" / name).mkdir(parents=True)
                (root / "examples" / name / "Cargo.lock").touch()
            for code in (0, 101):
                checked = []

                def cargo(command, **_):
                    checked.append(Path(command[-1]).parent.name)
                    return driver.subprocess.CompletedProcess(command, code)

                with (root / f"prepare-{code}.log").open("x") as log, \
                     patch.object(driver.subprocess, "run", side_effect=cargo):
                    if code:
                        with self.assertRaisesRegex(ValueError, "examples/rust-sdk-journey$"):
                            driver.check_example_lockfiles(root, log, driver.CELL_EXAMPLES)
                    else:
                        driver.check_example_lockfiles(root, log, driver.CELL_EXAMPLES)
                self.assertEqual(checked, ["rust-sdk-journey"])
                self.assertIn("limited to the examples built here", (root / f"prepare-{code}.log").read_text())
            (root / "examples/rust-sdk-journey/Cargo.lock").unlink()
            with (root / "missing.log").open("x") as log, \
                 self.assertRaisesRegex(ValueError, "missing: rust-sdk-journey"):
                driver.check_example_lockfiles(root, log, driver.CELL_EXAMPLES)

    def test_limited_lock_file_check_covers_every_example_the_producers_build(self):
        import re
        built = set()
        for path in ("scripts/check-transport-fixtures.py", "scripts/rehearse-gate6-browser-matrix.py",
                     "scripts/lib/mac_linux_fixture.py"):
            built.update(re.findall(r"examples/([a-z0-9-]+)/Cargo\.toml", (ROOT / path).read_text()))
        self.assertEqual(built, set(driver.CELL_EXAMPLES))

    def test_native_evidence_cannot_cross_candidate_signing_platform_or_network(self):
        for field, value in (("source_revision", "c" * 40), ("signing_algorithm", "ES256"),
                             ("host", {"platform": "macos-arm64"}), ("network_profile", "remote")):
            matrix = self.matrix()
            cell = next(c for c in self.local_cells(matrix) if c["signing"] == "EdDSA")
            result = self.result(cell)
            result[field] = value
            with self.assertRaises(ValueError):
                record_native_result(matrix, cell, result, "b" * 64, 0)
            self.assertIsNone(cell["execution"]["component"])
        cell = next(c for c in matrix["cells"] if c["transport"] == "chrome-webtransport")
        with self.assertRaises(ValueError):
            record_native_result(matrix, cell, self.result(cell), "b" * 64, 0)

    def test_broken_integrity_and_terminal_exit_cannot_be_hidden_by_passed_flag(self):
        for field in ("source_inputs_unchanged", "executables_unchanged", "sdk_dist_inputs_unchanged", "exit_code"):
            matrix = self.matrix()
            cell = self.local_cells(matrix)[0]
            result = self.result(cell)
            result[field] = False
            record_native_result(matrix, cell, result, "b" * 64, 1 if field == "exit_code" else 0)
            self.assertEqual(cell["status"], "failed")
            with self.assertRaises(ValueError):
                record_native_result(matrix, cell, self.result(cell), "b" * 64, 0)

    def test_merge_keeps_the_original_and_rejects_stale_duplicate_or_omitted_rows(self):
        base = inventory(ROOT, "a" * 40)
        linux = self.matrix()
        cell = self.local_cells(linux)[0]
        record_native_result(linux, cell, self.result(cell, False), "b" * 64, 1)
        merged = merge_hosts(base, [linux])
        self.assertEqual(len(merged["cells"]), 16)
        self.assertEqual([c["id"] for c in merged["cells"] if c["status"] == "failed"], [cell["id"]])
        self.assertFalse(merged["matrix_qualified"])
        self.assertEqual(merged["missing_host_reports"], [])
        self.assertEqual(merge_hosts(base, [])["missing_host_reports"], ["ubuntu24-arm64"])
        with self.assertRaises(ValueError):
            merge_hosts(base, [linux, linux])
        mac = copy.deepcopy(linux)
        mac["execution_environment"]["server"] = "macos-arm64"
        with self.assertRaises(ValueError):
            merge_hosts(base, [linux, mac])
        for mutation in (lambda r: r.update(source_revision="d" * 40),
                         lambda r: r["cells"].pop(),
                         lambda r: r["cells"][0].update(status="passed"),
                         lambda r: r["cells"][0]["required_checks"].pop()):
            invalid = copy.deepcopy(linux)
            mutation(invalid)
            with self.assertRaises(ValueError):
                merge_hosts(base, [invalid])

    def test_no_implicit_all_or_duplicate_attempt_selection(self):
        matrix = self.matrix()
        name = self.local_cells(matrix)[0]["id"]
        for ids in ([], [name, name], ["not-a-cell"]):
            with self.assertRaises(ValueError):
                select_cells(matrix, ids)

    def test_interruption_persists_failure_and_does_not_start_another_original(self):
        matrix = self.matrix()
        cells = self.local_cells(matrix)
        visited = []

        def interrupted(cell):
            visited.append(cell["id"])
            raise KeyboardInterrupt()

        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaises(KeyboardInterrupt):
                driver.execute_selected(matrix, [c["id"] for c in cells], Path(temp), interrupted)
            saved = json.loads((Path(temp) / "matrix.json").read_text())
            self.assertFalse(any(c["status"] == "running" for c in saved["cells"]))
        self.assertEqual(visited, [cells[0]["id"]])
        self.assertEqual(cells[0]["reason"], "original-workload-interrupted")
        self.assertEqual(cells[1]["status"], "not-run")

    def test_absent_vpx_development_package_blocks_workload_before_source_generation(self):
        def version(command):
            if command[0] == "pkg-config":
                return None if command[-1] == "vpx" else "1.0"
            if command[0] == "rustc":
                return "rustc 1.97.1 (fixture)"
            if command[0] == "node":
                return "v22.16.0"
            return "fixture"

        with patch.object(driver.platform, "system", return_value="Linux"), \
                patch.object(driver.platform, "machine", return_value="aarch64"), \
                patch.object(driver.platform, "freedesktop_os_release", return_value={"ID": "ubuntu", "VERSION_ID": "24.04"}), \
                patch.object(driver.shutil, "which", return_value="/fixture/tool"), \
                patch.object(driver.shutil, "disk_usage", return_value=type("Disk", (), {"free": 10 * 1024**3})()), \
                patch.object(driver, "command_version", side_effect=version):
            environment = driver.probe()
        self.assertEqual(environment["execution_blockers"], ["missing-development-library-vpx"])
        matrix = configure_execution(inventory(ROOT, "a" * 40), environment)
        self.assertFalse(any(c["execution"]["runnable"] for c in matrix["cells"]))


if __name__ == "__main__":
    unittest.main()
