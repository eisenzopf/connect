#!/usr/bin/env python3
"""Local ARM Linux G6-058 execution ledger: probe, run every workload, merge reports.

Native workload failures are recorded per cell and do not stop later cells.
Browser/full-cell observer gaps stay explicit until their producers exist.
No CI dispatch, cloud provisioning, provider calls or inherited cell passes.
"""
import argparse
import contextlib
import datetime
import importlib.util
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import traceback

from lib.judging_run import refuse_recording
from lib.transport_matrix import REQUIRED_CELLS, digest, inventory, load_contract
from lib.vm_workload_lease import GuardedVmWorkloadLease
from lib.matrix_storage import (MetadataReserve, StorageAdmissionError, atomic_json,
                                atomic_bytes, metadata_failure,
                                preflight, ComponentStorageFailure)

_METADATA_RESERVE = None
from lib.transport_matrix_execution import configure_execution, full_run_preflight, merge_hosts, record_browser_result, record_native_result, select_cells
from lib.transport_matrix_verdict import evaluate_cell, blocked, summarize

ROOT = Path(__file__).resolve().parents[1]


def is_mac_local_native(cell):
    return cell['server'] == 'macos-arm64' and cell['network'] == 'local' and cell['transport'] == 'native-quic'


def save(path, value):
    try:
        atomic_json(path, value, reserve=_METADATA_RESERVE)
    except OSError:
        if "CONNECT_MATRIX_STORAGE_CONTROL" not in os.environ:
            raise
        metadata_failure(dict(path_name=path.name, value=value))


def command_version(command):
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=10)
        return result.stdout.strip()[:2048] if result.returncode == 0 else None
    except (OSError, subprocess.TimeoutExpired):
        return None


# The only standalone example that a configuration compiles.
CELL_EXAMPLES = ("rust-sdk-journey",)


def check_example_lockfiles(root, log, only=None):
    """Refuse a candidate whose standalone examples cannot build with --locked.

    The examples are outside the workspace, so changing a workspace crate's
    dependencies leaves their lock files stale without any other build failing.
    A worker without network access can only resolve what its configurations
    build, so it names those examples. The coordinator checks every example on
    its own host before a full run starts.
    """
    if only is None:
        lockfiles = sorted((root / "examples").glob("*/Cargo.lock"))
    else:
        lockfiles = [root / "examples" / name / "Cargo.lock" for name in only]
        log.write("\nLock file check limited to the examples built here: " + ", ".join(only) + "\n")
    if not lockfiles:
        raise ValueError("No example lock files found")
    absent = [path.parent.name for path in lockfiles if not path.is_file()]
    if absent:
        raise ValueError("Example lock files are missing: " + ", ".join(absent))
    refused = []
    for lockfile in lockfiles:
        name = lockfile.parent.relative_to(root).as_posix()
        log.write(f"\nLock file check: {name}\n")
        log.flush()
        result = subprocess.run(["cargo", "metadata", "--locked", "--format-version", "1",
                                 "--manifest-path", str(lockfile.with_name("Cargo.toml"))],
                                cwd=root, stdout=subprocess.DEVNULL, stderr=log, timeout=600)
        if result.returncode != 0:
            refused.append(name)
    if refused:
        raise ValueError("Example dependencies did not resolve with --locked (see prepare.log): " + ", ".join(refused))


def prepare_host(output):
    """Check every example's lock file where dependencies can be resolved."""
    with (output / "prepare.log").open("x") as log:
        subprocess.run(["bash", "scripts/prepare-dependencies.sh"], cwd=ROOT, stdout=log,
                       stderr=subprocess.STDOUT, check=True, timeout=600)
        check_example_lockfiles(ROOT, log)


def browser_runtime_arguments(cell, args):
    return [value for name in ("chrome", "firefox") if getattr(args, name)
            for value in ("--" + name, str(getattr(args, name)))]


def browser_fixture_arguments(cell, args, directory, focused_cell):
    stage = cell["execution"]["stage"]
    transport = cell["transport"]
    arguments = ["--stage", stage, "--transport", transport, "--signing", cell["signing"],
                 "--network", cell["network"], "--output", str(directory)]
    # The worker uses the original source frames and independent RTP witness
    # for every Firefox quality cell.
    if transport == "firefox-wss-webrtc" and stage == "quality":
        arguments += ["--rtc-source-frame-witness", "--firefox-native-source"]
    if args.rtc_audio_facts and transport.endswith("wss-webrtc"):
        arguments += ["--rtc-audio-facts"]
    if getattr(args, "rtc_browser_audio_facts", False) and transport.endswith("wss-webrtc") and stage == "quality":
        arguments += ["--rtc-browser-audio-facts"]
    if args.stage == "full":
        arguments += ["--resource-cycles", "3"]
    if focused_cell == cell["id"]:
        from lib.transport_matrix_coordinator import FOCUSED_BROWSER_DIAGNOSTICS
        arguments.extend(FOCUSED_BROWSER_DIAGNOSTICS.get(focused_cell, ()))
    if args.browser_image:
        arguments += ["--image", args.browser_image]
    return arguments + browser_runtime_arguments(cell, args)


def probe(chrome=None, firefox=None, browser_image=None):
    system, machine = platform.system(), platform.machine()
    if (system, machine) != ("Linux", "aarch64"):
        raise ValueError("Only the owner's local Ubuntu ARM guest can execute a configuration")
    release = platform.freedesktop_os_release()
    if release.get("ID") != "ubuntu" or release.get("VERSION_ID") != "24.04":
        raise ValueError("Ubuntu24.04 required")
    server = "ubuntu24-arm64"
    versions = {name: command_version([name, flag]) for name, flag in (
        ("rustc", "--version"), ("node", "--version"), ("ffmpeg", "-version"), ("tcpdump", "--version"))}
    blockers = ["missing-tool-" + name for name in ("cargo", "rustc", "node", "npm", "ffmpeg", "cc", "pkg-config")
                if shutil.which(name) is None]
    media_libraries = {name: command_version(["pkg-config", "--modversion", name])
                       for name in ("opus", "vpx", "openssl")}
    blockers.extend("missing-development-library-" + name
                    for name, version in media_libraries.items() if not version)
    if not (versions["rustc"] or "").startswith("rustc 1.97.1 "):
        blockers.append("pinned-rust-1.97.1-unavailable")
    if int((versions["node"] or "v0").lstrip("v").split(".")[0]) < 22:
        blockers.append("node-22-or-newer-unavailable")
    free = shutil.disk_usage(ROOT).free
    from lib.matrix_storage import source_budget
    if free < sum(source_budget().values()):
        blockers.append("finite-source-storage-unavailable-at-initial-probe")
    # Capture is independently required, but its absence must not prevent
    # authenticated control, movement and decoded-media observations.
    capture_blockers = [] if shutil.which("tcpdump") else ["missing-tool-tcpdump"]
    expected = load_contract(ROOT)["expected_browsers_by_client_platform"][server]
    linux_chrome = Path("/ms-playwright/chromium-1248/chrome-linux-arm64/chrome")
    if not linux_chrome.is_file():
        linux_chrome = Path.home() / ".cache/ms-playwright/chromium-1248/chrome-linux-arm64/chrome"
    defaults = {"chrome": str(linux_chrome), "firefox": "firefox"}
    browsers = {}
    for name, supplied in (("chrome", chrome), ("firefox", firefox)):
        version = command_version([str(supplied or defaults[name]), "--version"])
        # Browser output is public version data. Paths and profile data are not published.
        product = "Mozilla Firefox" if name == "firefox" else "Google Chrome for Testing"
        browsers[name] = dict(version=version, expected_version=expected[name],
                              matches_frozen_version=version == f"{product} {expected[name]}")
    verified_image = None
    if browser_image is not None:
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", browser_image):
            raise ValueError("Supply an exact installed ARM Linux browser image ID")
        image = json.loads(subprocess.check_output(["docker", "image", "inspect", browser_image], text=True))[0]
        if image["Id"] != browser_image or image["Architecture"] != "arm64" or image["Os"] != "linux":
            raise ValueError("Browser image architecture or identity differs")
        version = command_version(["docker", "run", "--rm", "--network", "none", "--read-only",
            "--user", f"{os.getuid()}:{os.getgid()}", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            browser_image, "/ms-playwright/chromium-1248/chrome-linux-arm64/chrome", "--version"])
        if version != "Google Chrome for Testing " + expected["chrome"]:
            raise ValueError("Browser image lacks the frozen Chrome version")
        verified_image = browser_image
        browsers["chrome"] = dict(version=version, expected_version=expected["chrome"], matches_frozen_version=True)
    return dict(server=server, system=system, architecture=machine, kernel=platform.release(),
                observed_at=datetime.datetime.now(datetime.timezone.utc).isoformat(), versions=versions,
                media_libraries=media_libraries,
                browsers=browsers, scratch_free_bytes=free, execution_blockers=blockers,
                browser_runtime_image_id=verified_image,
                capture_blockers=capture_blockers,
                owned_systemd_vm=(os.getuid() != 0
                    and Path("/run/systemd/system").is_dir()
                    and os.environ.get("CONNECT_GATE6_OWNED_LINUX_VM") == "connect-gate6"),
                capture_access="not-proven-by-tool-version; actual capture required by workload")


def execute_selected(matrix, ids, output, execute, *, storage_admit=None, drain_archive=None, drain_guest=None):
    """Persist before/after each original attempt; keep going after failures."""
    storage_backpressure = None
    for cell in select_cells(matrix, ids):
        full = matrix.get("requested_stage") == "full"
        if not cell["execution"]["runnable"]:
            if full and cell["server"] == matrix["execution_environment"]["server"]:
                cell.update(status="blocked", reason="environment-preflight")
                cell["check_results"] = {name: blocked(
                    ",".join(cell["execution"]["blockers"]), category="environment") for name in cell["required_checks"]}
                save(output / "matrix.json", matrix)
            continue
        if storage_backpressure is not None:
            cell.update(status="blocked",reason="original-closed-evidence-storage-backpressure")
            cell["execution"].update(attempted=False,component_owner_started=False,
                                      storage_backpressure=storage_backpressure)
            cell["check_results"] = {name: blocked("original-closed-evidence-storage-backpressure",category="environment")
                                     for name in cell["required_checks"]}
            save(output / "matrix.json",matrix)
            continue
        cell["status"] = "running"
        cell["reason"] = "original-required-workload-running"
        save(output / "matrix.json", matrix)
        lease = GuardedVmWorkloadLease() if platform.system() == "Linux" else contextlib.nullcontext()
        entered = False
        component_started = False
        try:
            lease.__enter__()
            entered = True
            if storage_admit is not None:
                try:
                    cell["execution"]["storage_admission"] = storage_admit(cell)
                except Exception as error:
                    if hasattr(lease, "complete_unentered"):
                        lease.complete_unentered()
                    # This cell has no closed evidence to drain. The next
                    # cell must take its own fresh storage observation.
                    cell.update(status="blocked", reason="storage-preflight-before-component-entry")
                    cell["execution"].update(attempted=False, component_owner_started=False,
                                              storage_admission=getattr(error, "observation", dict(
                                                  admitted=False, reasons=["storage-observation-" + type(error).__name__])))
                    cell["check_results"] = {name: blocked("storage-preflight", category="environment")
                                             for name in cell["required_checks"]}
                    continue
            component_started = True
            report, report_sha256, code = execute(cell)
            if hasattr(lease, "complete"):
                lease.complete(report)
            if full:
                failure = report.get("failure") or {}
                cell["execution"].update(attempted=True, component=dict(report_sha256=report_sha256,
                    exit_code=code, failure_phase=failure.get("phase"), failure_kind=failure.get("name")))
                guest = report.get("remote_client_owner") or {}
                if (cell["server"] == "macos-arm64" and cell["network"] == "remote-profile-fixture"
                        and failure.get("name") == "StorageAdmissionError"
                        and guest.get("format") == "connect/mac-linux-owner/1"
                        and guest.get("preflight_only") is True
                        and guest.get("guest_job_started") is False
                        and guest.get("unentered_custody_confirmed") is True
                        and guest.get("all_guest_owners_joined") is True
                        and guest.get("original_vm_lease_joined") is True):
                    # The expanded preflight receipt is the evidence. There is
                    # no guest payload or joined media programme to archive.
                    cell.update(status="blocked", reason="storage-preflight-before-guest-entry")
                    cell["execution"]["guest_preflight_custody"] = guest
                    cell["check_results"] = {
                        name: blocked("storage-preflight", category="environment")
                        for name in cell["required_checks"]
                    }
                    continue
                directory = output / "cells" / cell["server"] / cell["network"] / cell["transport"] / cell["signing"]
                # The cell's own server logs, read before the archive takes them: mixer timing and waiting reads.
                server_logs = [path.read_text(errors="replace") for path in sorted(directory.rglob("*-server.log"))] if directory.is_dir() else []
                evaluate_cell(cell, report, report_sha256, environment=matrix["execution_environment"], revision=matrix["source_revision"],
                              server_logs=server_logs)
                from lib.matrix_archive import archive_joined, archive_native_scratch
                from lib.matrix_archive_drain import build_abort_joined
                scratch = report.get("mac_local_scratch") if is_mac_local_native(cell) else None
                if directory.is_dir() or scratch is not None:
                    try:
                        # A host build failure precedes the guest, so there is no guest payload to retire.
                        if (drain_guest is not None and cell["server"] == "macos-arm64"
                                and cell["network"] == "remote-profile-fixture" and not build_abort_joined(report)):
                            save(output / "matrix.json",matrix)
                            cell["execution"]["guest_payload_custody"] = drain_guest(cell,directory)
                        if scratch is None:
                            archive = archive_joined(directory, report)
                        else:
                            archive = archive_native_scratch(scratch["directory"], directory,
                                matrix["source_revision"], report_sha256=report_sha256)
                        cell["execution"]["evidence_archive"] = archive
                        if not cell["execution"]["evidence_archive"]:
                            storage_backpressure = dict(cell_id=cell["id"],reason="original-archive-custody-unconfirmed")
                        # Publish the actual terminal cell before its coordinator
                        # binds the stable dictionary and original archive.
                        save(output / "matrix.json", matrix)
                        if drain_archive is not None and cell["execution"]["evidence_archive"]:
                            cell["execution"]["archive_custody"] = drain_archive(cell, report)
                    except Exception as error:
                        # Preserve the expanded original on any archival doubt;
                        # storage housekeeping cannot rewrite a behavior verdict.
                        cell["execution"].update(archive_failure=type(error).__name__,
                                                  archive_failure_detail=str(error)[:500])
                        storage_backpressure = dict(cell_id=cell["id"],reason="original-archive-drain-" + type(error).__name__)
            else:
                record = record_browser_result if cell["execution"].get("producer") in {"browser-admission", "browser-programme", "browser-quality"} else record_native_result
                record(matrix, cell, report, report_sha256, code)
        except ComponentStorageFailure as error:
            fallback = error.fallback
            if (fallback["source_revision"] != matrix["source_revision"] or fallback["cell_id"] != cell["id"]
                    or fallback["full_report_saved"] is not False or fallback["full_media_verification_available"] is not False):
                raise ValueError("Original unavailable component identity differs") from error
            if hasattr(lease, "complete_storage_failure"):
                lease.complete_storage_failure(fallback)
            cell.update(status="failed",reason="original-component-report-storage-unavailable")
            cell["execution"].update(attempted=True,component_owner_started=True,storage_failure=fallback)
            storage_backpressure = dict(cell_id=cell["id"],reason="original-full-report-storage-unavailable")
            cell["check_results"] = {name: blocked("original-component-report-storage-unavailable",category="harness")
                                     for name in cell["required_checks"]}
        except Exception as error:
            cell.update(status="failed", reason="workload-execution-or-evidence-binding-failed")
            cell["execution"].update(attempted=component_started, component_owner_started=component_started,
                                      failure_class=type(error).__name__)
            if full:
                cell["check_results"] = {name: blocked("fixture-" + type(error).__name__, category="harness")
                                         for name in cell["required_checks"]}
            # Exception text may include credentials/paths; only private traceback retains it.
            failure_path = output / (cell["transport"] + "-" + cell["signing"] + "-" + cell["network"] + "-failure.log")
            try:
                atomic_bytes(failure_path, traceback.format_exc()[-65536:].encode(), reserve=_METADATA_RESERVE)
            except OSError:
                metadata_failure(dict(cell_id=cell["id"], failure_class=type(error).__name__,
                                      full_component_evidence_available=False))
        except BaseException:
            cell.update(status="failed", reason="original-workload-interrupted")
            cell["execution"]["attempted"] = component_started
            cell["execution"]["component_owner_started"] = component_started
            raise
        finally:
            if entered:
                lease.__exit__(None, None, None)
            if full:
                summarize(matrix)
            save(output / "matrix.json", matrix)
            if getattr(lease, "blocked", False):
                raise RuntimeError("Original ARM VM cleanup unconfirmed; workload lease retained")
    return matrix


def main():
    global _METADATA_RESERVE
    refuse_recording(stream=sys.stderr)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=("probe", "run", "worker", "merge"), required=True)
    parser.add_argument("--output", type=Path, required=True, help="New private directory under .local")
    parser.add_argument("--host-report", type=Path, action="append", default=[])
    parser.add_argument("--chrome", type=Path)
    parser.add_argument("--firefox", type=Path)
    parser.add_argument("--stage", choices=("full", "media", "admission", "programme", "quality", "non-av"), default="full",
                        help="Runs require full; partial stages are read-only probe views")
    parser.add_argument("--browser-image", help="Exact already installed ARM image for browser admission")
    parser.add_argument("--rtc-source-frame-witness", action="store_true",
                        help="Recorded full-run Firefox source-frame profile; every Firefox quality cell uses it")
    parser.add_argument("--rtc-audio-facts", action="store_true",
                        help="Opt in to bounded private WSS audio diagnostics; quality criteria are unchanged")
    parser.add_argument("--rtc-browser-audio-facts", action="store_true",
                        help="Keep the samples of refused sound in the browser; server and criteria are unchanged")
    parser.add_argument("--component-av-fixture-dir",
                        help="Folder in the guest with red.vp8, blue.vp8, green.vp8; vp8-sha256.json lies beside it "
                             "(made once by make-gate6-vp8-fixture-receipt.py). A full run without it fails")
    parser.add_argument("--component-ffmpeg", help="ffmpeg in the guest for the system component tests. "
                                                   "A full run without it fails")
    parser.add_argument("--expected-revision", help="Coordinator binding for an internal full-host worker")
    parser.add_argument("--focused-cell", action="append", help="Coordinator-only focused recovery worker selection")
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") or os.environ.get("CI"):
        parser.error("This runner is for the owner's local ARM resources")
    if args.host_report and args.phase != "merge":
        parser.error("Host reports belong to merge")
    if args.phase in {"run", "worker"} and args.stage != "full":
        parser.error("G6-058 runs require complete workloads; partial stages are probe-only")
    if args.phase == "run":
        if args.chrome or args.firefox:
            parser.error("The guest uses its own pinned browsers")
        from lib.transport_matrix_coordinator import run
        return run(ROOT, args, prepare=prepare_host)
    if args.phase == "worker" and not args.expected_revision:
        parser.error("Workers require the full-run coordinator's exact candidate")
    focused_cell = None
    if args.focused_cell is not None:
        from lib.transport_matrix_coordinator import FOCUSED_RECOVERY_CELLS
        if (args.phase != "worker" or len(args.focused_cell) != 1
                or args.focused_cell[0] not in FOCUSED_RECOVERY_CELLS
                or not all(os.environ.get(key) for key in
                           ("CONNECT_MATRIX_STORAGE_CONTROL", "CONNECT_MATRIX_STORAGE_TOKEN"))):
            parser.error("One coordinator-owned focused recovery workload required")
        focused_cell = args.focused_cell[0]
        if (platform.system(), platform.machine()) != ("Linux", "aarch64"):
            parser.error("Focused workloads run in the ARM Linux guest")
    output = args.output.resolve()
    if not output.is_relative_to((ROOT / ".local").resolve()):
        parser.error("Results must stay under ignored .local")
    os.umask(0o077)
    output.mkdir(parents=True, exist_ok=False)
    _METADATA_RESERVE = MetadataReserve(output / "metadata.reserve")
    os.chdir(ROOT)
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    if args.expected_revision and revision != args.expected_revision:
        raise ValueError("Worker candidate differs from coordinator")
    matrix = inventory(ROOT, revision)
    selected_ids = [focused_cell] if focused_cell else [cell["id"] for cell in matrix["cells"]]
    matrix["execution_phase"] = args.phase
    if focused_cell is not None:
        matrix["focused_cell"] = focused_cell
    if args.phase == "merge":
        if not args.host_report:
            parser.error("Supply current reports from local hosts")
        matrix = merge_hosts(matrix, [json.loads(p.read_text()) for p in args.host_report])
        save(output / "matrix.json", matrix)
        print(json.dumps(dict(summary=summarize(matrix), host_reports=matrix["host_reports_received"])))
        return 0
    configure_execution(matrix, probe(args.chrome, args.firefox, args.browser_image), args.stage)
    save(output / "matrix.json", matrix)
    if args.phase == "probe":
        print(json.dumps(dict(required_cells=REQUIRED_CELLS, runnable_workloads=sum(c["execution"]["runnable"] for c in matrix["cells"]),
                              qualified_cells=0, tests_executed=False)))
        return 0
    wiring_preflight = full_run_preflight(matrix)
    if focused_cell is not None:
        wiring_preflight.update(format="connect/g6-058-focused-run-preflight/1", selected_cells=selected_ids,
                                scope="Wiring only. A focused producer cannot qualify the full matrix.")
    preflight_name = "focused-preflight.json" if focused_cell else "full-run-preflight.json"
    save(output / preflight_name, wiring_preflight)
    selected = select_cells(matrix, selected_ids)
    if subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=normal"], text=True).strip():
        raise ValueError("Commit the candidate before execution")
    state = dict(stage="preparing", controller_pid=os.getpid(), source_revision=revision,
                 source_guard_active=False, selected_cells=selected_ids)
    save(output / "state.json", state)
    try:
        if any(c["execution"]["runnable"] for c in selected):
            with (output / "prepare.log").open("x") as log:
                subprocess.run(["bash", "scripts/prepare-dependencies.sh"], stdout=log, stderr=subprocess.STDOUT,
                               check=True, timeout=600)
                subprocess.run(["npm", "run", "build", "--prefix", "sdk/typescript"], stdout=log,
                               stderr=subprocess.STDOUT, check=True, timeout=180)
                check_example_lockfiles(ROOT, log, CELL_EXAMPLES)
        state.update(stage="running", source_guard_active=True)
        save(output / "state.json", state)

        def execute(cell):
            directory = output / "cells" / cell["server"] / cell["network"] / cell["transport"] / cell["signing"]
            if cell["execution"]["producer"] in {"browser-admission", "browser-programme", "browser-quality"}:
                directory.parent.mkdir(parents=True, exist_ok=True)
                loader = importlib.util.spec_from_file_location("matrix_browser_fixture", ROOT / "scripts/rehearse-gate6-browser-matrix.py")
                module = importlib.util.module_from_spec(loader)
                loader.loader.exec_module(module)
                original_argv = sys.argv
                sys.argv = [str(module.__file__), *browser_fixture_arguments(cell, args, directory, focused_cell)]
                try:
                    code = module.main()
                finally:
                    sys.argv = original_argv
                path = directory / "component.json"
                return json.loads(path.read_text()), digest(path), code
            directory.mkdir(parents=True, exist_ok=False)
            loader = importlib.util.spec_from_file_location("matrix_native_fixture", ROOT / "scripts/check-transport-fixtures.py")
            module = importlib.util.module_from_spec(loader)
            loader.loader.exec_module(module)
            module.BASE = directory
            with (directory / "controller.log").open("x") as log, contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
                code = module.main(media_workload=args.stage != "non-av", data_workload=args.stage == "non-av", signing_algorithm=cell["signing"],
                                   network_profile="local" if cell["network"] == "local" else "remote",
                                   host_capture=True, native_replacement_commit_trace=args.stage == "full",
                                   native_authority_summary=args.stage == "full", resource_cycles=3 if args.stage == "full" else 1)
            path = module.OUTPUT / "rehearsal.json"
            return json.loads(path.read_text()), digest(path), code

        def storage_admit(_cell):
            # Runs only after the original ARM lease.
            return preflight(output)

        def drain_archive(cell, report):
            from lib.matrix_archive_drain import drain_original
            return drain_original(output, matrix["source_revision"], cell, report)
        execute_selected(matrix, selected_ids, output, execute,
                         storage_admit=storage_admit, drain_archive=drain_archive)
    finally:
        state.update(stage="complete", source_guard_active=False)
        save(output / "state.json", state)
        save(output / "matrix.json", matrix)
    print(json.dumps(dict(summary=summarize(matrix), matrix_qualified=matrix["matrix_qualified"])))
    save(output / "matrix.json", matrix)
    return 0 if all(c["status"] == "passed" for c in selected if c["server"] == matrix["execution_environment"]["server"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
