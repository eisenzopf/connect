#!/usr/bin/env python3
"""Real stopped-backup materialization and native configuration probe; no media."""
import argparse
import json
import os
from pathlib import Path
import platform
import re
import runpy
import signal
import socket
import subprocess
import tempfile
import time
import tomllib
import traceback

from lib.package_environment import fixture_environment
from lib.matrix_storage import MetadataReserve, GUARD_RESERVE_BYTES, native_scratch_admission, write_component
from lib.sealed_executable import seal_executable
from lib.transport_actors import CONTROLLERS, DEVICES, enroll_actors, exact
from lib.transport_capture import NativeCapture
from lib.transport_av import prepare as prepare_av, decode_completed as decode_completed_av
from lib.transport_namespace import NativeNamespace
from lib.transport_fixture import FixtureError, RELIABLE_PAYLOAD_BYTES, materialize, publish, toml_bytes
from lib.transport_matrix import digest, native_three_cycle_quality
from lib.native_matrix_idle import run_native_matrix
from lib.native_matrix_authority import run_native_authority
from lib.native_conversation_visibility import owned_conversation_ids
from lib.native_programme_controls import (LATE_MARKER, ordinary_native_check, record_native_failure,
    original_native_owners_joined, run_late_native_controls, late_controls_not_run, merge_native_failures, CONTROL_ERRORS, wait_original_control_child, terminate_original_control_child)
from lib.mac_linux_fixture import MacLinuxFixture, rewrite_paths

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / ".local/gate6-transports"
PRIVATE = BASE / "private/materializer"
OUTPUT = BASE / "evidence/materializer"


def files(directory):
    return {str(p.relative_to(directory)): dict(sha256=digest(p), mode=p.stat().st_mode & 0o777)
        for p in sorted(directory.rglob("*")) if p.is_file() and not p.is_symlink()}


def port(kind):
    with socket.socket(socket.AF_INET, kind) as reservation:
        reservation.bind(("127.0.0.1", 0))
        return reservation.getsockname()[1]


def record_server_exit(row, process, code, *, forced):
    """Record physical custody separately from the original shutdown verdict."""
    assert type(code) is int and type(process.pid) is int and process.pid > 1
    assert row.get("original_pid") == process.pid, "Original server PID receipt mismatch"
    assert type(process.returncode) is int and process.returncode == code, "Original server wait receipt mismatch"
    assert type(forced) is bool
    retired = False
    try:
        os.killpg(process.pid, 0)
    except ProcessLookupError:
        retired = True
    except OSError:
        pass  # An unobservable original group cannot establish custody.
    row.update(original_pid=process.pid, original_exit_code=code,
               original_process_group_joined=retired and not forced, original_forced=forced,
               original_joined=code == 0 and retired and not forced)
    return retired


def peer_startup_probe(launcher, peer, log, env):
    """Check the sealed application reaches its entry before starting any media."""
    began = time.monotonic()
    # A readiness check counts only the exact application response. A child
    # terminated before main has no receipt and never starts the timed run.
    probe_env = dict(env)
    probe_env.pop("CONNECT_G6_TARGET_SETUP_TRACE", None)
    exit_code = launcher([str(peer), "--fixture-startup-probe"], log, probe_env, 8)
    try:
        reply = json.loads(log.read_bytes())
    except (OSError, ValueError):
        reply = None
    return dict(passed=exit_code == 0 and reply == {"format": "connect/physical-peer-startup/1"},
                exit_code=exit_code, original_joined=True, elapsed_ms=int((time.monotonic() - began) * 1000))


def mac_local_scratch(parent):
    admitted = native_scratch_admission(parent)
    root = Path(tempfile.mkdtemp(prefix="g6058-native-", dir=admitted["observation"]["path"])) / ".local"
    root.mkdir(mode=0o700)
    return root, dict(directory=str(root), **admitted)


def main(actors=False, conversation=False, data_workload=False, signing_algorithm="EdDSA", network_profile="local", media_workload=False, host_capture=True, native_port=None, arm64_component=False, native_replacement_metadata_trace=False, native_replacement_commit_trace=False, native_packet_policy_trace=False, native_authority_summary=False, resource_cycles=1, mac_local_scratch_parent=None):
    assert type(resource_cycles) is int and resource_cycles in (1, 3)
    assert resource_cycles == 1 or media_workload
    global PRIVATE, OUTPUT
    assert type(host_capture) is bool and (host_capture or media_workload and network_profile == "local")
    assert native_port is None or (type(native_port) is int and 1024 <= native_port <= 65535 and media_workload and network_profile == "local")
    assert type(native_replacement_metadata_trace) is bool
    assert not native_replacement_metadata_trace or media_workload
    assert type(native_replacement_commit_trace) is bool
    assert not native_replacement_commit_trace or media_workload
    assert type(native_authority_summary) is bool
    assert not native_authority_summary or media_workload
    assert type(native_packet_policy_trace) is bool
    assert not native_packet_policy_trace or media_workload
    base, scratch = BASE, None
    if mac_local_scratch_parent is not None:
        if platform.system() != "Darwin" or network_profile != "local" or not media_workload:
            raise ValueError("Alternate scratch is limited to the Mac-local native media component")
        base, scratch = mac_local_scratch(mac_local_scratch_parent)
        print(json.dumps(dict(mac_local_native_scratch=str(base))), flush=True)
    if media_workload:
        data_workload = actors = conversation = True
        PRIVATE, OUTPUT = base / "private/media", base / "evidence/media"
    elif data_workload:
        actors = conversation = True
        PRIVATE, OUTPUT = BASE / "private/data", BASE / "evidence/data"
    elif conversation:
        actors = True
        PRIVATE, OUTPUT = BASE / "private/conversation", BASE / "evidence/conversation"
    elif actors:
        PRIVATE, OUTPUT = BASE / "private/actors", BASE / "evidence/actors"
    assert signing_algorithm in {"EdDSA", "ES256"}
    os.umask(0o077)
    if arm64_component:
        assert platform.system() == "Linux" and platform.machine() == "aarch64"
        assert network_profile == "local"
    if platform.system() == "Linux":
        assert platform.machine() == "aarch64"
        release = platform.freedesktop_os_release()
        assert release["ID"] == "ubuntu" and release["VERSION_ID"] == "24.04"
        cpuinfo = Path("/proc/cpuinfo").read_text()
        assert re.search(r"^CPU architecture\s*:\s*8\s*$", cpuinfo, re.M)
        server_platform, target = "ubuntu24-arm64", "aarch64-unknown-linux-gnu"
        host = dict(os="linux", architecture=platform.machine(), kernel_release=platform.release(), distribution=release["PRETTY_NAME"])
    else:
        assert platform.system() == "Darwin" and platform.machine() == "arm64"
        assert subprocess.check_output(["/usr/sbin/sysctl", "-n", "hw.optional.arm64"], text=True).strip() == "1"
        server_platform, target = "macos-arm64", "aarch64-apple-darwin"
        host = dict(os="darwin", architecture="arm64", kernel_release=platform.release(), version=platform.mac_ver()[0])
    rust = subprocess.check_output(["rustc", "-Vv"], text=True)
    assert "rustc 1.97.1 " in rust and "host: " + target in rust
    host["rust"] = rust
    host["platform"] = server_platform
    assert network_profile in {"local", "remote"}
    mac_remote = network_profile == "remote" and server_platform == "macos-arm64"
    network_cell = "local" if network_profile == "local" else "remote-profile-fixture"
    assert os.environ.get("TRANSPORT_NETWORK", network_cell) == network_cell
    assert os.environ.get("TRANSPORT_TARGET", server_platform) == server_platform
    PRIVATE.mkdir(parents=True)
    OUTPUT.mkdir(parents=True)
    component_reserve = MetadataReserve(OUTPUT / "component-metadata.reserve", GUARD_RESERVE_BYTES)
    source = runpy.run_path(str(ROOT / "scripts/check-gate6-linux-hosting.py"))["sources"]
    bounded = runpy.run_path(str(ROOT / "scripts/check-linux-package-build.py"))["run_bounded"]
    env = fixture_environment()
    private_root = base if scratch is not None else None
    if private_root is not None:
        env["CONNECT_G6_MAC_NATIVE_SCRATCH"] = str(private_root)
    env["CARGO_PROFILE_RELEASE_DEBUG"] = "0"
    env.pop("CONNECT_SDK_HELPER_TIMING", None)
    # Bounded control-plane timings are retained for media rehearsals so a
    # missed observation can distinguish SDK queueing from an active request.
    # This enables no packet/payload trace and changes no request deadline.
    sdk_helper_timing_trace = media_workload or native_replacement_metadata_trace
    if sdk_helper_timing_trace:
        env["CONNECT_SDK_HELPER_TIMING"] = "1"
    if native_replacement_commit_trace and network_profile == "local":
        env["CONNECT_G6_TARGET_SETUP_TRACE"] = "1"
    if target == "aarch64-apple-darwin":
        env.update(MACOSX_DEPLOYMENT_TARGET="15.0", OPUS_STATIC="1",
            LIBOPUS_NO_PKG="1", CMAKE_POLICY_VERSION_MINIMUM="3.5")
    report = dict(format="connect/transport-fixture-rehearsal/1", source_revision=subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(), passed=False, checks=[], commands=[],
        servers=[], native_programme_started=False, current_authority_started=False, signing_algorithm=signing_algorithm, network_profile=network_profile, host=host, task_complete=False, matrix_qualified=False, cell_qualified=False, whole_gate_qualified=False,
        scope="Native macOS-arm64 or Ubuntu24.04 ARM64 production CLI configuration and public Node SDK native stages. Optional data workload holds six actual data Connections across four participants/two Sessions, transfers six64KiB payloads, observes the owned UDP listener and actual client/server topology and requires private packet capture. Optional media workload adds six Opus/VP8 sources with an independently decoded 60-second native component. Paired AV-sync, live upgrade/replacement media ownership, browser, complete remote transport cells, SIP, TURN and model/provider execution remain unqualified. All complete matrix cells remain unqualified.")
    if scratch is not None:
        report["mac_local_scratch"] = scratch
    report["arm64_component_only"] = arm64_component
    report["native_replacement_metadata_trace_requested"] = native_replacement_metadata_trace
    report["native_replacement_commit_trace_requested"] = native_replacement_commit_trace or native_replacement_metadata_trace
    report["physical_target_setup_trace_requested"] = "CONNECT_G6_TARGET_SETUP_TRACE" in env
    report["native_authority_summary_requested"] = native_authority_summary
    report["native_packet_policy_trace_requested"] = native_packet_policy_trace
    report["sdk_helper_timing_trace_requested"] = sdk_helper_timing_trace
    report["resource_cycles_requested"] = resource_cycles
    report["host_capture_requested"] = host_capture
    report["requested_native_port"] = native_port
    report["host_capture_required_for_complete_cell"] = True
    if not host_capture:
        report["packet_capture"] = dict(format="connect/native-private-packet-capture/1", observed=False,
            executed=False, skipped=True, reason="explicit-local-media-component-without-host-capture",
            scope="Full local media workload with public SDK packet/clock recordings; privileged host capture unavailable. No complete transport-cell qualification.")
    before = None
    server = None
    streams = []
    phase = "dependencies"
    binary = None
    peer = None
    sdk_before = None
    capture = None
    namespace = None
    remote = None
    server_pid = None
    media_sources = None
    try:
        code = bounded(["bash", "scripts/prepare-dependencies.sh"], PRIVATE / "dependencies.log", env, 600)
        assert code == 0
        if conversation:
            # Seal the exact public SDK before any runtime command. An early
            # seed/control failure must retain this independent identity guard,
            # rather than omit it merely because the programme was not reached.
            sdk_inputs = runpy.run_path(str(ROOT / "scripts/check-gate-6-transports.py"))["sdk_inputs"]
            sdk_before = sdk_inputs()
            report["sdk_dist_inputs"] = sdk_before
        before = source()
        source_path = OUTPUT / "source-inputs.json"
        source_path.write_text(json.dumps(before, sort_keys=True) + "\n")
        report.update(source_inputs_sha256=digest(source_path), source_count=len(before))
        if media_workload and not mac_remote:
            phase = "synthetic-opus-vp8-source-preparation"
            media_sources = prepare_av(PRIVATE / "av-sources")
            report["native_av_source_manifest_sha256"] = digest(PRIVATE / "av-sources/manifest.json")
        phase = "compile"
        log = PRIVATE / "compile.log"
        code = bounded(["cargo", "build", "--release", "--locked", "--message-format=json",
            "-p", "connect-server", "--bin", "connect"], log, env, 3600)
        report["compile_exit_code"] = code
        assert code == 0
        targets = []
        for line in log.read_text().splitlines():
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if value.get("reason") == "compiler-artifact" and value["target"]["name"] == "connect" and value.get("executable"):
                assert not value["profile"]["test"] and value["profile"]["opt_level"] == "3"
                assert "test-support" not in value["features"]
                targets.append(Path(value["executable"]))
        assert len(targets) == 1
        report["binary_sha256"] = digest(targets[0])
        report["runtime_versions"] = dict(passed=True, rust=rust,
            node=subprocess.check_output(["node", "--version"], text=True).strip(),
            server_platform=server_platform, client_platform=server_platform,
            server_binary_sha256=report["binary_sha256"])
        binary = PRIVATE / "connect"
        seal_executable(targets[0], binary, report["binary_sha256"], pool=PRIVATE / "sealed",
                        private_root=private_root)
        if media_workload and not mac_remote:
            phase = "compile-independent-physical-media-peer"
            peer_log = PRIVATE / "peer-compile.log"
            code = bounded(["cargo", "build", "--release", "--locked", "--message-format=json",
                "--manifest-path", "examples/rust-sdk-journey/Cargo.toml"], peer_log, env, 3600)
            report["peer_compile_exit_code"] = code
            assert code == 0
            peers = []
            for line in peer_log.read_text().splitlines():
                try:
                    value = json.loads(line)
                except ValueError:
                    continue
                if (value.get("reason") == "compiler-artifact" and value.get("executable")
                        and value["target"]["name"] == "connect-external-rust-journey"):
                    assert not value["profile"]["test"] and value["profile"]["opt_level"] == "3"
                    assert "test-support" not in value["features"]
                    peers.append(Path(value["executable"]))
            assert len(peers) == 1
            report["peer_binary_sha256"] = digest(peers[0])
            peer = PRIVATE / "physical-media-peer"
            seal_executable(peers[0], peer, report["peer_binary_sha256"], pool=PRIVATE / "sealed",
                            private_root=private_root)
            if target == "aarch64-apple-darwin":
                phase = "mac-native-physical-peer-startup"
                probe = peer_startup_probe(bounded, peer, PRIVATE / "peer-startup.log", env)
                report["physical_peer_startup"] = probe
                assert probe["passed"], "Sealed native peer did not reach its application entry"

        if mac_remote:
            phase = "owned-mac-linux-client-setup"
            remote = MacLinuxFixture(ROOT, PRIVATE / "remote-owner", env, resource_cycles=resource_cycles)
            report["actual_topology"] = remote.start(report["source_revision"], image=False)
            runtime = remote.compile_native(media=media_workload)
            report["client_binary_sha256"] = remote.client_binary_sha256
            report["runtime_versions"].update(client_platform="ubuntu24-arm64", client_binary_sha256=remote.client_binary_sha256,
                client_node=runtime["node"], client_rust=runtime["rust"])
            if media_workload:
                report["peer_binary_sha256"] = remote.peer_binary_sha256
                phase = "synthetic-native-arm-client-opus-vp8-source-preparation"
                media_sources = remote.prepare_sources(PRIVATE / "av-sources")
                report["client_source_storage"] = json.loads((PRIVATE / "remote-owner/source-storage.json").read_text())
                report["native_av_source_manifest_sha256"] = digest(PRIVATE / "av-sources/manifest.json")
        elif network_profile == "remote":
            phase = "owned-remote-network-setup"
            namespace = NativeNamespace(PRIVATE / "network", ROOT, env, resource_cycles=resource_cycles)
            namespace.start()

        def run(name, arguments, data=None, *, success=True):
            nonlocal phase
            phase = name
            path = PRIVATE / (name + ".output")
            source_path = PRIVATE / (name + ".input")
            source_path.write_bytes(b"" if data is None else json.dumps(data).encode())
            with source_path.open("rb") as incoming, path.open("wb") as out, (PRIVATE / (name + ".stderr")).open("wb") as errors:
                command = [str(binary), *map(str, arguments)]
                if arguments[0] == "request":
                    if remote is not None:
                        command = remote.native_command(command)
                    elif namespace is not None:
                        command = namespace.client_command(command)
                child = subprocess.Popen(command, cwd=ROOT, env=env,
                    stdin=incoming, stdout=out, stderr=errors, start_new_session=True)
                result = wait_original_control_child(child,
                    lambda: terminate_original_control_child(child.pid, namespace=namespace, env=env), report, name)
            report["commands"].append(dict(name=name, verb=arguments[0], exit_code=result))
            assert (result == 0) == success, "Public fixture command result differs"
            return path.read_bytes()

        def request(name, config, kind, payload, operation=None):
            scope = {} if operation is None else dict(operation_id=operation)
            result = json.loads(run(name, ["request", "--config", config, "--envelope"],
                dict(command=dict(type=kind, payload=payload), scope=scope)))
            assert result["profile"] == "connect-control/1" and set(result["result"]) == {"Ok"}
            return result["result"]["Ok"]["data"]["frames"]

        def rooms(name, config):
            frames = request(name, config, "conversation.list", dict(filter={}, limit=20))
            return next(v for v in frames if v["type"] == "ack")["payload"]["details"]["page"]["conversations"]

        def start(name, config):
            nonlocal server, server_pid, phase
            phase = name
            path = PRIVATE / (name + ".log")
            stream = path.open("wb")
            streams.append(stream)
            server_env = dict(env, RUST_LOG="info,connect_service::canonical_native=debug,connect_service::canonical_native_data=debug,rvoip_uctp::native_subscription_preflight=debug,rvoip_core::native_catalog=debug") if data_workload else dict(env)
            if data_workload:
                server_env["RUST_LOG"] += ",connect_service::runtime_retention=debug"
            if native_replacement_commit_trace:
                # Original phase/error events and terminal audio counters. No per-frame observer,
                # authority backtrace, SQL custody or helper timing trace.
                # The stage and code of a refused target start are one line per move.
                server_env["RUST_LOG"] += ",connect_service::canonical_replacement=debug,rvoip_core::replacement_commit=debug,rvoip_core::audio_summary=debug,connect_store::native_data_receipt=debug"
                server_env["RUST_LOG"] += ",connect_service::session_runtime::replacement=debug"
            if native_authority_summary:
                # Bounded slow-interval and failed projection metadata only; no stacks or per-packet trace.
                server_env["RUST_LOG"] += ",connect_store::authority_summary=debug,connect_service::peer_authority_lifetime=debug"
            if native_packet_policy_trace:
                # Existing current-read outcomes only. Keep this explicit:
                # packet logging can perturb timing and cannot qualify quality.
                server_env["RUST_LOG"] += ",connect_service::canonical_packet=trace"
            if native_replacement_metadata_trace:
                # Private existing phase/error logs; preserve the original
                # mutation, current authorization and media/deadline budgets.
                server_env["RUST_LOG"] += ",connect_service::canonical_replacement=debug,connect_service::replacement_phase_trace=debug,connect_store::authority_lifetime=debug,rvoip_core::replacement_commit=debug,connect_service::peer_authority_lifetime=debug,connect_store::sql_custody=trace"
            # Creation/terminal queue counters only; normal Quinn packet TRACE stays disabled.
            if media_workload:
                server_env["RUST_LOG"] += ",quinn_proto::datagram_queue=debug"
            command = ([str(binary), "serve", "--config", str(config)] if namespace is None else
                namespace.server_command(binary, config, server_env))
            server = subprocess.Popen(command, cwd=ROOT, env=server_env,
                stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
            report["servers"].append(dict(name=name, running_binary_sha256=report["binary_sha256"],
                original_joined=False, managed_by_systemd=namespace is not None,
                **(dict(original_pid=server.pid) if namespace is None else {})))
            if namespace is not None:
                namespace.owner = server
            until = time.monotonic() + 15
            while b"ready transport=quic" not in path.read_bytes():
                assert server.poll() is None and time.monotonic() < until
                time.sleep(.05)
            server_pid = server.pid if namespace is None else namespace.identify_server(server)
            actual_executable = (Path(f"/proc/{server_pid}/exe") if platform.system() == "Linux" else
                Path(subprocess.check_output(["/bin/ps", "-ww", "-p", str(server_pid), "-o", "comm="], text=True).strip()))
            assert actual_executable.is_absolute() and digest(actual_executable) == report["binary_sha256"]

        def stop():
            nonlocal server
            if namespace is not None:
                namespace.stop_server(server)
            else:
                server.send_signal(signal.SIGTERM)
                code = server.wait(timeout=10)
                retired = record_server_exit(report["servers"][-1], server, code, forced=False)
                assert code == 0, "Original server shutdown failed"
                assert retired, "Original server group survived"
            report["servers"][-1]["original_joined"] = True
            server = None

        state, seed, output = PRIVATE / "initial", PRIVATE / "seed", PRIVATE / "materialized"
        native, http = native_port or port(socket.SOCK_DGRAM), port(socket.SOCK_STREAM)
        run("initialize", ["init", "--directory", state, "--bind", f"127.0.0.1:{native}", "--http-bind", f"127.0.0.1:{http}", "--signing-algorithm", signing_algorithm])
        initialized = files(state)
        run("unsupported-init-signing", ["init", "--directory", PRIVATE / "unsupported-signing",
            "--signing-algorithm", "RS256"], success=False)
        assert not (PRIVATE / "unsupported-signing").exists()
        other_algorithm = "ES256" if signing_algorithm == "EdDSA" else "EdDSA"
        run("existing-init-signing-refusal", ["init", "--directory", state,
            "--signing-algorithm", other_algorithm], success=False)
        assert files(state) == initialized
        initial_server = tomllib.loads((state / "server.toml").read_text())
        initial_operator = tomllib.loads((state / "operator.toml").read_text())
        assert initial_server["signing_algorithm"] == initial_operator["signing_algorithm"] == initial_operator["server_algorithm"] == signing_algorithm
        public_key = (state / "server-signing.pub").read_bytes()
        assert len(public_key) == (32 if signing_algorithm == "EdDSA" else 65)
        if signing_algorithm == "ES256":
            assert public_key[0] == 4
        assert len({digest(state / name) for name in ("server-signing.der", "operator-signing.der", "private-key.der")}) == 3
        report["checks"].append("selected-signing-cohort-generated-with-independent-keys-and-no-existing-installation-replacement")
        # The production default is a smaller ordinary-message installation.
        # Configure this fresh synthetic installation for its required 64KiB
        # decoded native workload before starting or sealing the stopped seed.
        # Existing seeds remain immutable and must refuse insufficient limits.
        server_config = initial_server
        initialized_message_bytes = server_config["limits"]["message_bytes"]
        server_config["limits"]["message_bytes"] = max(initialized_message_bytes, RELIABLE_PAYLOAD_BYTES)
        report["workload_message_limits"] = dict(initialized_message_bytes=initialized_message_bytes,
            configured_message_bytes=server_config["limits"]["message_bytes"],
            required_decoded_payload_bytes=RELIABLE_PAYLOAD_BYTES)
        if remote is not None:
            tls = PRIVATE / "native-remote-tls"
            tls.mkdir(mode=0o700)
            commands = [
                ["openssl", "req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-x509", "-days", "1",
                 "-subj", "/CN=" + remote.server_ip, "-addext", "subjectAltName=IP:" + remote.server_ip,
                 "-addext", "basicConstraints=critical,CA:FALSE",
                 "-addext", "extendedKeyUsage=serverAuth", "-keyout", tls / "private.pem", "-out", tls / "certificate.pem"],
                ["openssl", "x509", "-in", tls / "certificate.pem", "-outform", "DER", "-out", state / "certificate.der"],
                ["openssl", "pkcs8", "-topk8", "-nocrypt", "-in", tls / "private.pem", "-outform", "DER", "-out", state / "private-key.der"],
            ]
            with (tls / "generation.log").open("xb") as log:
                for command in commands:
                    subprocess.run(list(map(str, command)), stdout=log, stderr=log, check=True, timeout=30, env=env)
            server_config.update(network_profile="remote", bind=f"{remote.server_ip}:{native}")
            operator_config = tomllib.loads((state / "operator.toml").read_text())
            operator_config.update(network_profile="remote", endpoint=f"{remote.server_ip}:{native}", server_name=remote.server_ip)
            (state / "operator.toml").write_bytes(toml_bytes(operator_config))
        if namespace is not None:
            server_config.update(network_profile="remote", bind=f"{namespace.server_ip}:{native}")
            operator_config = tomllib.loads((state / "operator.toml").read_text())
            operator_config.update(network_profile="remote", endpoint=f"{namespace.server_ip}:{native}")
            (state / "operator.toml").write_bytes(toml_bytes(operator_config))
        (state / "server.toml").write_bytes(toml_bytes(server_config))
        report["checks"].append("fresh-fixture-message-limit-covers-required-full-size-native-reliable-payload")
        start("seed-server", state / "server.toml")
        request("seed-create", state / "operator.toml", "conversation.create",
            dict(tenant_id="tnt_default", policy="persistent", initial_participants=[], metadata=dict(fixture="transport-materialization")),
            "transport-fixture-original")
        expected = rooms("seed-list", state / "operator.toml")
        assert len(expected) == 1
        stop()
        run("stopped-backup", ["backup", "--server-config", state / "server.toml", "--config", state / "operator.toml", "--output", seed])
        original_seed = files(seed)
        original_server = tomllib.loads((seed / "server.toml").read_text())
        original_operator = tomllib.loads((seed / "operator.toml").read_text())
        identity_prefix = "G6-058-component/" if arm64_component else "G6-058/"
        parameters = dict(cell_id=identity_prefix + server_platform + "/" + network_cell + "/native-quic/" + signing_algorithm,
            candidate_source_revision=report["source_revision"], candidate_binary_sha256=report["binary_sha256"],
            seed_manifest_sha256=digest(seed / "manifest.json"), browser_origin=None,
            topology=dict(kind="macos-linux-guest" if remote is not None else "local-loopback" if namespace is None else "ubuntu-netns", server_platform=server_platform, client_platform="ubuntu24-arm64" if remote is not None else server_platform,
                client_emulated=False, native_endpoint=original_operator["endpoint"], server_name=original_operator["server_name"]))
        phase = "materialize"
        summary = materialize(ROOT, seed, output, parameters, binary, env, arm64_component=arm64_component, private_root=private_root)
        assert summary["server_configuration_materialized"] and summary["production_restore_joined"]
        assert not summary["cell_qualified"] and not summary["participant_setup_complete"]
        for name in ("server.toml", "operator.toml", "materialized.json"):
            assert (output / name).stat().st_mode & 0o777 == 0o600
        configured = tomllib.loads((output / "server.toml").read_text())
        operator = tomllib.loads((output / "operator.toml").read_text())
        assert configured["signing_key_expires_at"] == original_server["signing_key_expires_at"]
        assert operator["server_key_expires_at"] == original_operator["server_key_expires_at"]
        assert operator["credential"] == original_operator["credential"]
        report["checks"].append("production-restore-and-private-config-preserve-original-trust-validity-and-credential")
        before_retry = files(output)
        try:
            materialize(ROOT, seed, output, parameters, binary, env, arm64_component=arm64_component, private_root=private_root)
        except FileExistsError:
            pass
        else:
            raise AssertionError("Existing fixture was replaced")
        assert files(output) == before_retry
        report["checks"].append("occupied-instance-refuses-without-overwrite")
        wrong = dict(parameters, cell_id=identity_prefix + server_platform + "/" + network_cell + "/native-quic/" + other_algorithm)
        try:
            materialize(ROOT, seed, PRIVATE / "wrong-signing", wrong, binary, env, arm64_component=arm64_component, private_root=private_root)
        except FixtureError as error:
            assert str(error) == "fixture-signing-profile"
        else:
            raise AssertionError("Wrong signing cohort accepted")
        assert not (PRIVATE / "wrong-signing").exists()
        report["checks"].append("wrong-signing-seed-refuses-before-state-publication")
        browser = dict(parameters, cell_id=identity_prefix + server_platform + "/" + network_cell + "/chrome-wss-webrtc/" + signing_algorithm, browser_origin="https://browser.fixture.invalid")
        try:
            materialize(ROOT, seed, PRIVATE / "missing-browser", browser, binary, env, arm64_component=arm64_component, private_root=private_root)
        except FixtureError as error:
            assert str(error) == ("fixture-arm64-component" if arm64_component else "fixture-browser-transports")
        else:
            raise AssertionError("Native-only seed accepted as browser fixture")
        assert not (PRIVATE / "missing-browser").exists()
        report["checks"].append("incomplete-browser-seed-refuses-without-native-only-downgrade")
        start("materialized-server", output / "server.toml")
        assert rooms("materialized-list", output / "operator.toml") == expected
        frames = request("materialized-original", output / "operator.toml", "operation.get", dict(operation_id="transport-fixture-original"))
        record = next(v for v in frames if v["type"] == "operation.updated")["payload"]
        assert record["state"] == "completed" and record["operation_id"] == "transport-fixture-original"
        report["materialization"] = summary
        if actors:
            phase = "actor-enrollment"
            directory = output / "actors"
            enrolled = enroll_actors(ROOT, output, state / "operator.application.toml", binary, directory, run,
                movement_controllers=media_workload, private_root=private_root)
            report["actor_enrollment"] = enrolled
            report["checks"].append("four-identities-" + ("seven" if media_workload else "five") + "-independent-scoped-devices-enrolled-through-production-cli")
            installed = files(directory)
            phase = "actor-original-resume"
            resumed = enroll_actors(ROOT, output, state / "operator.application.toml", binary, directory,
                lambda name, args, data=None: run("resume-" + name, args, data), resume=True,
                movement_controllers=media_workload, private_root=private_root)
            assert resumed == enrolled and files(directory) == installed
            report["checks"].append("explicit-original-enrollment-resume-preserves-all-ids-keys-credentials-and-expiry")
            records = json.loads((directory / "actors.json").read_text())
            assert set(records) == set(DEVICES + CONTROLLERS if media_workload else DEVICES)
            for name, actor in records.items():
                assert rooms(name + "-scoped-native-read", Path(actor["config"])) == []
            report["checks"].append("all-enrolled-devices-perform-signed-native-read-under-their-own-authority")
            report["current_trust_verified"] = True
            report["selected_transport_verified"] = True
            forbidden = json.loads(run("actor-cannot-provision", ["provision", "--config", directory / "participant-1/application.toml"],
                dict(type="identity", operation_id="transport-actor-forbidden-identity", alias="transport-forbidden", kind="human"), success=False))
            assert forbidden["result"]["Err"]["code"] == "forbidden"
            report["checks"].append("participant-credential-cannot-provision-an-identity")
            changed = PRIVATE / "changed-admin.toml"
            changed.write_bytes((state / "operator.application.toml").read_bytes() + b"\n")
            phase = "changed-actor-issuer-refusal"
            def must_not_execute(*args):
                raise AssertionError("Changed bound issuer made a public call")
            try:
                enroll_actors(ROOT, output, changed, binary, directory, must_not_execute, resume=True,
                    movement_controllers=media_workload, private_root=private_root)
            except FixtureError as error:
                assert str(error) == "fixture-actor-plan"
            else:
                raise AssertionError("Changed issuer configuration adopted an old plan")
            assert files(directory) == installed
            report["checks"].append("changed-bound-issuer-refuses-before-public-calls-and-preserves-original-plan")
            before_revocation = {name: [] for name in records.keys() - {"participant-1"}}
            if data_workload:
                phase = "trusted-native-endpoint-verification"
                verification = []
                for name, actor in records.items():
                    # Public issuance stdout exposes its existing Endpoint receipt;
                    # never derive IDs or inspect the installer's private intent.
                    issued_output = json.loads((PRIVATE / (name + "-enrollment.output")).read_bytes())
                    endpoint = issued_output["endpoint"]
                    assert endpoint["kind"] == "endpoint" and endpoint["identity_id"] == actor["identity_id"]
                    assert endpoint["device_id"] == actor["device_id"] and endpoint["transport"] == "quic"
                    assert endpoint["capabilities"] == ["data"] and endpoint["verification_state"] == "unverified"
                    assert type(endpoint["revision"]) is int
                    proof = PRIVATE / (name + "-scoped-native-read.output")
                    evidence = "native-signed-control-sha256-" + digest(proof)
                    verification.append(dict(type="verify_endpoint", operation_id="transport-verify-" + name + "-1",
                        endpoint_id=endpoint["endpoint_id"], expected_revision=endpoint["revision"], evidence_ref=evidence))
                if media_workload:
                    # Verify the separate full-capability receipts. The original
                    # data-only issuance receipts stay unverified, as in app setup.
                    verification = []
                    media_endpoints = {}
                    for name, actor in records.items():
                        if name in CONTROLLERS:
                            continue
                        issued = tomllib.loads(Path(actor["config"]).read_text())
                        command = dict(type="endpoint", operation_id="transport-media-endpoint-" + name + "-1",
                            identity_id=actor["identity_id"], device=dict(id=actor["device_id"],
                                kind=issued["device_kind"], platform=issued["device_platform"]), transport="quic",
                            address="quic://" + original_operator["endpoint"] + "/transport-media/" + actor["device_id"],
                            capabilities=["audio", "data", "video"], secret_ref=None)
                        result = json.loads(run("media-endpoint-" + name, ["provision", "--config", state / "operator.application.toml"], command))["result"]["Ok"]
                        assert result["device_id"] == actor["device_id"] and result["capabilities"] == command["capabilities"]
                        assert result["verification_state"] == "unverified" and result["transport"] == "quic"
                        media_endpoints[name] = result["endpoint_id"]
                        replay = json.loads(run("media-endpoint-original-" + name, ["provision", "--config", state / "operator.application.toml"], command))["result"]["Ok"]
                        assert replay == result
                        verification.append(dict(type="verify_endpoint", operation_id="transport-media-verify-" + name + "-1",
                            endpoint_id=result["endpoint_id"], expected_revision=result["revision"],
                            evidence_ref="native-signed-control-sha256-" + digest(PRIVATE / (name + "-scoped-native-read.output"))))
                assert len({v["endpoint_id"] for v in verification}) == 5
                plan_path = PRIVATE / "endpoint-verifications.json"
                exact(plan_path, (json.dumps(verification, sort_keys=True, indent=2) + "\n").encode())
                self_verify = dict(verification[0], operation_id="transport-self-verify-refusal-1")
                refused = json.loads(run("participant-cannot-verify-endpoint", ["provision", "--config", directory / "participant-1/application.toml"], self_verify, success=False))
                assert refused["result"]["Err"]["code"] == "forbidden"
                for index, command in enumerate(verification):
                    response = json.loads(run("trusted-endpoint-verify-" + str(index), ["provision", "--config", state / "operator.application.toml"], command))
                    current = response["result"]["Ok"]
                    assert current["kind"] == "endpoint" and current["endpoint_id"] == command["endpoint_id"]
                    assert current["verification_state"] == "verified" and current["revision"] == command["expected_revision"] + 1
                    replay = json.loads(run("trusted-endpoint-verify-original-" + str(index), ["provision", "--config", state / "operator.application.toml"], command))
                    assert replay == response
                for name, actor in records.items():
                    resumed_output = json.loads(run("post-verification-resume-" + name,
                        ["issue-resume", "--config", state / "operator.application.toml", "--installation", Path(actor["config"]).parent]))
                    assert resumed_output["endpoint"]["verification_state"] == ("unverified" if media_workload else "verified")
                    assert resumed_output["endpoint"]["device_id"] == actor["device_id"]
                assert files(directory) == installed
                report["endpoint_verification"] = dict(initial_unverified=len(verification), signed_control_proofs=len(records),
                    endpoints_verified=len(verification), original_verification_replays=len(verification), verified_endpoint_issuance_resumes=0 if media_workload else 5,
                    unchanged_unverified_issuance_resumes=len(records) if media_workload else 0,
                    full_media_endpoints_verified=5 if media_workload else 0,
                    control_only_unverified_devices=len(CONTROLLERS) if media_workload else 0,
                    participant_self_verification_refused=True,
                    private_plan_sha256=digest(plan_path), public_administration_only=True)
                report["checks"].append("native-endpoints-remain-unverified-until-trusted-backend-signed-control-proof-and-original-verification")
                if host_capture and remote is None:
                    phase = "owned-native-packet-capture-start"
                    capture = NativeCapture(PRIVATE / "packet-capture", native, env,
                        interface=None if namespace is None else namespace.interface,
                        server_ip="127.0.0.1" if namespace is None else namespace.server_ip,
                        peer_ip="127.0.0.1" if namespace is None else namespace.client_ip,
                        media_workload=media_workload, resource_cycles=resource_cycles)
                    capture_failure = capture.start_observed()
                    if capture_failure is not None:
                        report["packet_capture"] = capture_failure
            if conversation:
                phase = "public-sdk-conversation-control"
                config_directory = PRIVATE / "sdk-configs"
                config_directory.mkdir(mode=0o700)
                configured_actors = {}
                for name, actor in records.items():
                    native_path = Path(actor["config"])
                    native_config = tomllib.loads(native_path.read_text())
                    for key in ("trust_certificate", "signing_private_key", "server_public_key"):
                        native_config[key] = str(native_path.parent / native_config[key])
                    application_config = tomllib.loads((native_path.parent / "application.toml").read_text())
                    sdk_config = config_directory / (name + ".toml")
                    sdk_settings = dict(tenant_id="tnt_default", control=native_config, application=application_config)
                    if media_workload:
                        # Every original publisher/receiver must negotiate the
                        # same recovery profile exercised by replacement peers.
                        sdk_settings["native_video_feedback"] = True
                    publish(sdk_config, toml_bytes(sdk_settings))
                    configured_actors[name] = dict(identity_id=actor["identity_id"], config=str(sdk_config))
                    if media_workload:
                        configured_actors[name].update(device_id=actor["device_id"], native_config=str(native_path),
                            media_endpoint_id=media_endpoints.get(name))
                input_path = PRIVATE / "conversation-input.json"
                publish(input_path, (json.dumps(dict(format="connect/transport-conversation-input/1", actors=configured_actors,
                    executable=str(binary) if remote is None else remote.client_binary, binary_sha256=report.get("client_binary_sha256", report["binary_sha256"]), source_revision=report["source_revision"],
                    server_binary_sha256=report["binary_sha256"], client_platform="ubuntu24-arm64" if remote is not None else server_platform,
                    server_ownership=None if remote is None else remote.server_proof(server_pid, binary, report["binary_sha256"], native),
                    physical_peer_executable=(str(peer) if remote is None else remote.peer_binary) if media_workload else None,
                    physical_peer_sha256=report.get("peer_binary_sha256"),
                    server_pid=server_pid, native_endpoint=original_operator["endpoint"], signing_algorithm=signing_algorithm,
                    server_platform=server_platform, network_profile=network_profile,
                    client_ip=remote.client_ip if remote is not None else None if namespace is None else namespace.client_ip,
                    media_source_directory=str(PRIVATE / "av-sources") if media_workload else None,
                    media_output_directory=str(PRIVATE / "av-received") if media_workload else None,
                    matrix_resource_directory=str(PRIVATE / "process-profile") if media_workload else None,
                    matrix_programme_profile="connect/native-programme-worker/1" if media_workload else None,
                    matrix_resource_cycles=resource_cycles,
                    matrix_programme_budget_seconds=300 if media_workload else None), indent=2) + "\n").encode())
                if media_workload:
                    # Independent current-authority cases run before AV. A media
                    # failure must not prevent expiry/revocation from executing.
                    authority_options = {}
                    if remote is not None:
                        from lib.native_matrix_remote_authority import RemoteNativeAuthorityFactory
                        authority_options = dict(owner_factory=RemoteNativeAuthorityFactory(remote),
                            client_executable=remote.client_binary, client_binary_sha256=remote.client_binary_sha256,
                            client_platform="ubuntu24-arm64")
                    report["current_authority_started"] = True
                    report["current_authority"] = run_native_authority(root=ROOT,
                        directory=PRIVATE / "current-authority", instance=output,
                        admin=state / "operator.application.toml", binary=binary, env=env, execute=run,
                        source_revision=report["source_revision"], signing_algorithm=signing_algorithm,
                        network_profile=network_profile,
                        wrap=None if namespace is None else namespace.client_command, **authority_options)
                command = ["node", "scripts/run-native-programme-worker.mjs" if media_workload else "scripts/check-transport-conversation.mjs", str(input_path), str(OUTPUT / "conversation.json")]
                if media_workload:
                    command.append("--media-workload")
                elif data_workload:
                    command.append("--data-workload")
                if media_workload:
                    # Observe existing public numeric counters outside the
                    # programme. No periodic observer adds control/SQL load
                    # while the original packet schedule is being measured.
                    health = json.loads(run("native-profile-health-before",
                        ["health", "--config", state / "operator.application.toml"]))["result"]
                    assert health["kind"] == "health"
                    report["native_media_diagnostics_before"] = health["data"]["readiness"]["media"]
                    assert isinstance(report["native_media_diagnostics_before"], dict)
                    phase = "public-sdk-conversation-control"
                report["native_programme_started"] = True
                if media_workload:
                    administrative = tomllib.loads((state / "operator.application.toml").read_text())
                    if remote is not None:
                        remote.stage_paths([ROOT / "sdk/typescript/dist"])
                        for actor in configured_actors.values():
                            remote.stage_native_config(Path(actor["config"]))
                            remote.stage_native_config(Path(actor["native_config"]))
                        remote.stage_json(input_path, json.loads(input_path.read_text()))
                        remote.call(["mkdir", "-p", remote.mapped(OUTPUT)])
                        guest_command = rewrite_paths(command, ROOT, remote.remote_root)
                        capture_config = dict(server_port=native, resource_cycles=resource_cycles, interface=remote.topology["guest"]["route"]["dev"],
                            server_ip=remote.server_ip, peer_ip=remote.client_ip) if host_capture else None
                        code, resources, idle = remote.run_native_programme(guest_command,
                            PRIVATE / "conversation-control.log", directory=PRIVATE / "process-profile", server_pid=server_pid,
                            endpoint=f"http://127.0.0.1:{http}/v1/operations", credential=administrative["credential"], capture=capture_config,
                            resource_cycles=resource_cycles, budget=300 * resource_cycles)
                        for collected_directory in (OUTPUT, *( [PRIVATE / ("native-cycle-" + str(i)) for i in (1, 2, 3)] if resource_cycles == 3 else [PRIVATE / "conversation-control"]), PRIVATE / "av-received"):
                            remote.collect_directory(collected_directory)
                        report["remote_client_owner"] = remote.close(release_lease=False)
                        report["server_after_guest"] = remote.server_proof(server_pid, binary, report["binary_sha256"], native)
                        capture_path = PRIVATE / "process-profile/native-capture-observation.json"
                        if capture_path.exists():
                            report["packet_capture"] = json.loads(capture_path.read_text())
                    else:
                        code, resources, idle = run_native_matrix(command,
                            PRIVATE / "conversation-control.log", env, 300 * resource_cycles, resource_cycles=resource_cycles, server_pid=server_pid,
                            directory=PRIVATE / "process-profile", cwd=ROOT,
                            endpoint=f"http://127.0.0.1:{http}/v1/operations", credential=administrative["credential"],
                            wrap=None if namespace is None else namespace.client_command)
                    report["native_process_profile"] = resources
                    report["native_process_profile_sha256"] = digest(PRIVATE / "process-profile/process-resources.json")
                    report["idle_resources"] = idle
                else:
                    code = (bounded(command, PRIVATE / "conversation-control.log", env, 180) if namespace is None else
                        namespace.run_client(command, PRIVATE / "conversation-control.log", 180))
                report["conversation_exit_code"] = code
                if media_workload:
                    try:
                        health = json.loads(run("native-profile-health-after",
                            ["health", "--config", state / "operator.application.toml"]))["result"]
                        assert health["kind"] == "health"
                        report["native_media_diagnostics_after"] = health["data"]["readiness"]["media"]
                        assert isinstance(report["native_media_diagnostics_after"], dict)
                    except Exception as diagnostic_error:
                        (PRIVATE / "native-profile-health-after-failure.log").write_text(traceback.format_exc())
                        report["native_media_diagnostics_after_failure"] = dict(name=type(diagnostic_error).__name__)
                    phase = "public-sdk-conversation-control"
                if (OUTPUT / "conversation.json").is_file():
                    report["conversation_report_sha256"] = digest(OUTPUT / "conversation.json")
                observed = json.loads((OUTPUT / "conversation.json").read_text())
                cycle_observations = [observed]
                if resource_cycles == 3:
                    cycle_observations = []
                    cycle_failures = []
                    original_mutations = set()
                    for index, cycle in enumerate(observed.get("resource_cycles", []), 1):
                        try:
                            assert cycle["index"] == index and 1 <= index <= 3
                            cycle_path = Path(cycle["output_path"])
                            if remote is not None:
                                cycle_path = Path(rewrite_paths(str(cycle_path), str(remote.remote_root), str(ROOT)))
                            assert cycle_path.resolve().is_relative_to(OUTPUT.resolve())
                            assert not cycle_path.is_symlink() and digest(cycle_path) == cycle["report_sha256"]
                            original = json.loads(cycle_path.read_text())
                            original["resource_cycle_index"] = index
                            cycle_observations.append(original)
                            plan_path = PRIVATE / ("native-cycle-" + str(index)) / "conversation-control/plan.json"
                            assert not plan_path.is_symlink() and digest(plan_path) == original["plan_sha256"]
                            plan = json.loads(plan_path.read_text())
                            planned_ids = set(plan.values())
                            assert len(planned_ids) == len(plan) and not original_mutations.intersection(planned_ids)
                            original_mutations.update(planned_ids)
                        except (OSError, KeyError, ValueError, TypeError, AssertionError) as error:
                            cycle_failures.append(dict(index=index, failure=type(error).__name__))
                    cycle_inputs_complete = (len(cycle_observations) == 3 and not cycle_failures
                        and len({c.get("plan_sha256") for c in cycle_observations}) == 3)
                    report["native_cycle_input_failures"] = cycle_failures
                    report["native_cycle_mutation_inventory"] = dict(cycles=len(cycle_observations),
                        distinct_original_ids=len(original_mutations), original_plans_sha256=[c.get("plan_sha256") for c in cycle_observations],
                        passed=cycle_inputs_complete)
                    report["native_cycle_controls"] = [dict(index=c["resource_cycle_index"], passed=c.get("passed") is True,
                        programme_worker=c.get("programme_worker"), plan_sha256=c.get("plan_sha256"),
                        failure=c.get("failure"), retirement=c.get("retirement")) for c in cycle_observations]
                    observed["passed"] = bool(observed.get("passed") and cycle_inputs_complete)
                    observed["checks"] = sorted(set.intersection(*(set(c.get("checks", [])) for c in cycle_observations))) if cycle_inputs_complete else []
                    for field in ("all_observed_helpers_joined", "actual_connection_workload_observed", "actual_topology_verified"):
                        observed[field] = cycle_inputs_complete and all(c.get(field) is True for c in cycle_observations)
                    for field, required in (("maximum_active_members_observed", 4), ("concurrent_session_intents_observed", 2)):
                        if not cycle_inputs_complete or not all(c.get(field) == required for c in cycle_observations):
                            observed[field] = None
                    observed["retirement"] = dict(observed.get("retirement", {}),
                        passed=cycle_inputs_complete and all(c.get("retirement", {}).get("passed") is True for c in cycle_observations))
                report["conversation_control"] = {key: observed.get(key) for key in (
                    "passed", "checks", "all_observed_helpers_joined", "workload_mode", "programme_profile", "programme_worker",
                    "maximum_active_members_observed", "concurrent_session_intents_observed",
                    "actual_connection_workload_observed", "actual_topology_verified", "retirement", "resource_cycles", "matrix_resource_cycles")}
                report["calls_started"] = [c.get("calls_started") for c in (cycle_observations if resource_cycles == 3 else [observed])]
                report["movement"] = observed.get("device_movement", {})
                if resource_cycles == 3:
                    report["movement_cycles"] = [c.get("device_movement", {}) for c in cycle_observations]
                    if not cycle_inputs_complete or not all(m.get("original_moves_completed") == 4 and len(m.get("moves", [])) == 4
                            and all(x.get("original_reference_preserved") is True and x.get("original_retired") is True
                                and x.get("camera_transfer_admitted") is True for x in m["moves"])
                            for m in report["movement_cycles"]):
                        report["movement"] = dict(report["movement"], original_moves_completed=0)
                if not report["movement"] and observed.get("native_av_observation"):
                    report["movement"] = dict(passed=False, moves=[], failure=observed.get("failure", {}))
                report.setdefault("current_authority", {})["conflict"] = dict(passed=
                    "membership-update-original-replay-changed-intent-and-stale-revision-guards" in observed.get("checks", []))
                identity_ok = (observed.get("signing_algorithm") == signing_algorithm
                    and observed.get("host", {}).get("platform") == ("ubuntu24-arm64" if remote is not None else server_platform)
                    and observed.get("source_revision") == report["source_revision"]
                    and observed.get("binary_sha256") == report.get("client_binary_sha256", report["binary_sha256"])
                    and observed.get("server_binary_sha256") == report["binary_sha256"])
                late_failures = {}
                expected_owned = None
                try:
                    create_proofs = []
                    for index, original in enumerate(cycle_observations, 1):
                        cycle_directory = PRIVATE / ("native-cycle-" + str(index)) if resource_cycles == 3 else PRIVATE
                        owned_directory = cycle_directory / "conversation-control"
                        owned_plan = owned_directory / "plan.json"
                        original_reference = owned_directory / "original-operation.json"
                        assert not owned_plan.is_symlink() and digest(owned_plan) == original["plan_sha256"]
                        assert not original_reference.is_symlink()
                        create_proofs.append(dict(planned_create_operation_id=json.loads(owned_plan.read_text())["create"],
                            reference=json.loads(original_reference.read_text()), reference_sha256=digest(original_reference)))
                    expected_owned = owned_conversation_ids(cycle_observations, create_proofs, resource_cycles)
                    report["native_programme_conversation_ownership"] = dict(
                        cycles=resource_cycles, exact_owned_conversation_ids=sorted(expected_owned),
                        original_create_operation_ids=[proof["planned_create_operation_id"] for proof in create_proofs],
                        before_revocation_exact=False, after_revocation_exact=False)
                except CONTROL_ERRORS as error:
                    record_native_failure(late_failures, "original-native-create-lineage", error,
                        line=traceback.extract_tb(error.__traceback__)[-1].lineno)
                    report["native_programme_conversation_ownership"] = dict(cycles=resource_cycles,
                        lineage_confirmed=False, before_revocation_exact=False, after_revocation_exact=False)
                def revoke_original_primary():
                    command = ["revoke", "--config", state / "operator.application.toml", "--operation-id", "transport-actor-revoke-primary-1", records["participant-1"]["credential_id"]]
                    return json.loads(run("revoke-primary-device", command))["result"]["Ok"]["revoked"] is True
                def original_primary_refused():
                    refusal = json.loads(run("revoked-primary-native-refusal", ["request", "--config", records["participant-1"]["config"], "--envelope"],
                        dict(command=dict(type="conversation.list", payload=dict(filter={}, limit=20)), scope={}), success=False))
                    return refusal["result"]["Err"]["code"] == "unauthorized"
                try:
                    report["late_native_controls"] = (late_controls_not_run("original-programme-source-identity-or-create-lineage-unconfirmed")
                        if not identity_ok or expected_owned is None else run_late_native_controls(late_failures,
                        owners_joined=original_native_owners_joined(report, media_workload, resource_cycles),
                        owners=records.keys() - {"participant-1"}, expected=expected_owned,
                        before_read=lambda name: rooms(name + "-before-revocation", Path(records[name]["config"])),
                        revoke_primary=revoke_original_primary, primary_refused=original_primary_refused,
                        after_read=lambda name: rooms(name + "-after-revocation", Path(records[name]["config"])),
                        configs_unchanged=lambda: files(directory) == installed))
                except BaseException:
                    if "late_native_controls" in late_failures:
                        report["late_native_controls"] = late_failures["late_native_controls"]
                    raise
                report["native_programme_conversation_ownership"].update(
                    before_revocation_exact=report["late_native_controls"].get("all_before_exact") is True,
                    after_revocation_exact=report["late_native_controls"].get("all_after_same") is True)
                if remote is not None and media_workload:
                    phase = "owned-native-final-guest-work"
                    try:
                        remote.finish_native_guest_work([OUTPUT,
                            *([PRIVATE / ("native-cycle-" + str(i)) for i in (1, 2, 3)] if resource_cycles == 3 else [PRIVATE / "conversation-control"]),
                            PRIVATE / "av-received"])
                    except Exception as error:
                        record_native_failure(late_failures, phase, error,
                            line=traceback.extract_tb(error.__traceback__)[-1].lineno)
                # No further fixture guest command is needed. The same original
                # guardian is joined before HOST-only independent decode.
                # A later control/recovery failure must not discard the already
                # completed native media observation. Preserve both results.
                decoded = None
                if media_workload:
                    try:
                        if resource_cycles == 3:
                            decoded_cycles = []
                            for cycle in cycle_observations:
                                index = cycle["resource_cycle_index"]
                                try:
                                    value = decode_completed_av(cycle, PRIVATE / "av-received" / ("cycle-" + str(index)), media_sources)
                                    decoded_cycles.append(dict(index=index, observation=value, passed=value is not None and value.get("passed") is True))
                                except Exception as error:
                                    decoded_cycles.append(dict(index=index, passed=False, failure=type(error).__name__))
                            decoded = native_three_cycle_quality(decoded_cycles)
                        else:
                            decoded = decode_completed_av(observed, PRIVATE / "av-received", media_sources)
                        if decoded is not None:
                            report["native_av_decoded"] = decoded
                    except Exception as decode_error:
                        (PRIVATE / "native-av-decoder-failure.log").write_text(traceback.format_exc())
                        report["native_av_decoder_failure"] = dict(name=type(decode_error).__name__,
                            line=traceback.extract_tb(decode_error.__traceback__)[-1].lineno)
                # Independent ordinary verdicts must not suppress late current-authority
                # controls after all original programme owners have actually drained.
                ordinary = lambda name, value: ordinary_native_check(report, name, value)
                if media_workload:
                    ordinary("native-process-profile-complete", report["native_process_profile"].get("collection_complete") is True)
                    ordinary("native-profile-health-after", "native_media_diagnostics_after_failure" not in report)
                ordinary("public-sdk-conversation-exit", code == 0)
                control_ok = ordinary("public-sdk-conversation-control", observed.get("passed") is True
                    and observed.get("all_observed_helpers_joined") is True)
                control_ok &= ordinary("declared-native-participant-session-counts", observed.get("maximum_active_members_observed") == 4
                    and observed.get("concurrent_session_intents_observed") == 2)
                identity_ok = ordinary("original-native-host-signing", observed.get("signing_algorithm") == signing_algorithm
                    and observed.get("host", {}).get("platform") == ("ubuntu24-arm64" if remote is not None else server_platform))
                identity_ok &= ordinary("original-native-source-binaries", observed.get("source_revision") == report["source_revision"]
                    and observed.get("binary_sha256") == report.get("client_binary_sha256", report["binary_sha256"])
                    and observed.get("server_binary_sha256") == report["binary_sha256"])
                control_ok &= identity_ok
                if data_workload:
                    control_ok &= ordinary("actual-native-connection-topology", observed.get("actual_connection_workload_observed") is True
                        and observed.get("actual_topology_verified") is True)
                    workload = observed.get("data_workload", {})
                    control_ok &= ordinary("actual-native-data-workload-counts", workload.get("connections") == 6
                        and workload.get("participants") == 4 and workload.get("sessions") == 2)
                    control_ok &= ordinary("actual-native-data-retirement", workload.get("verified_payloads") == workload.get("original_connections_retired") == 6)
                    control_ok &= ordinary("actual-native-data-bytes", workload.get("total_received_bytes") == 6 * 65536)
                if media_workload:
                    media_ok = ordinary("independent-native-opus-vp8-decode", decoded is not None and decoded.get("passed") is True)
                    ordinary("independent-native-current-authority", all(report.get("current_authority", {}).get(kind, {}).get("passed") is True for kind in ("expiry", "revocation", "conflict")))
                    ordinary("native-idle-resources", report.get("idle_resources", {}).get("passed") is True)
                    if media_ok:
                        report["checks"].append("six-native-opus-vp8-routes-have-independently-decoded-source-identity-and-moving-360p-content")
                if control_ok:
                    report["checks"].append("public-sdk-membership-audiences-two-session-intents-and-independent-device-original-recovery")
                merge_native_failures(report, late_failures)
                if report["late_native_controls"]["status"] == "passed":
                    report["checks"].append(LATE_MARKER)
                elif report["late_native_controls"]["status"] == "not-run":
                    record_native_failure(report, report["late_native_controls"]["reason"])
            else:
                revoke = ["revoke", "--config", state / "operator.application.toml", "--operation-id", "transport-actor-revoke-primary-1", records["participant-1"]["credential_id"]]
                assert json.loads(run("revoke-primary-device", revoke))["result"]["Ok"]["revoked"] is True
                refusal = json.loads(run("revoked-primary-native-refusal", ["request", "--config", records["participant-1"]["config"], "--envelope"],
                    dict(command=dict(type="conversation.list", payload=dict(filter={}, limit=20)), scope={}), success=False))
                assert refusal["result"]["Err"]["code"] == "unauthorized"
                for name in sorted(records.keys() - {"participant-1"}):
                    assert rooms(name + "-after-revocation", Path(records[name]["config"])) == before_revocation[name]
                assert files(directory) == installed
                report["checks"].append(LATE_MARKER)
        if capture is not None:
            phase = "owned-native-packet-capture-finish"
            report["packet_capture"] = capture.finish()
            assert report["packet_capture"]["observed"]
            assert report["packet_capture"]["counts"]["to_server_udp_bytes"] >= 6 * 65536
            assert report["packet_capture"]["counts"]["from_server_udp_bytes"] >= 6 * 65536
            report["checks"].append("private-owned-" + ("loopback" if namespace is None else "veth") + "-packet-capture-validates-both-native-directions-with-zero-kernel-drops-and-original-owner-join")
        if remote is not None and host_capture:
            assert report.get("packet_capture", {}).get("observed") is True
        stop()
        if namespace is not None:
            report["network_namespace"] = namespace.close()
            assert report["network_namespace"]["passed"] and namespace.servers_verified == 2
            report["checks"].append("owned-remote-profile-systemd-server-and-separate-client-namespace-originals-retired")
        report["checks"].append("normal-server-and-native-client-read-original-state-through-materialized-config")
        assert files(seed) == original_seed
        assert len(report["servers"]) == 2 and all(v["original_joined"] for v in report["servers"])
        report["checks"].append("seed-unchanged-and-original-server-groups-joined")
        report["passed"] = not report.get("failure")
    except BaseException as error:
        (PRIVATE / "failure.log").write_text(traceback.format_exc())
        record_native_failure(report, phase, error, line=traceback.extract_tb(error.__traceback__)[-1].lineno)
        if isinstance(error, FixtureError) and report["failure"]["phase"] == phase:
            report["failure"]["code"] = str(error)
    finally:
        if conversation and "late_native_controls" not in report:
            report["late_native_controls"] = late_controls_not_run("original-programme-control-prerequisites-unavailable")
        if remote is not None:
            try:
                # The successful native barrier returns a frozen local binary
                # proof. On earlier failure, verify while its lease is still held;
                # always wait the original guardian even if verification raises.
                try:
                    owner = remote.close(release_lease=False)
                    report["remote_binaries_unchanged"] = (None if owner.get("preflight_only")
                        else remote.verify_binaries())
                finally:
                    report["remote_client_owner"] = remote.close()
                report["passed"] = bool(report["passed"] and report["remote_client_owner"]["passed"] and report["remote_binaries_unchanged"])
            except Exception:
                report["remote_client_owner"] = dict(passed=False, failure="original-guest-owner-or-binary-unconfirmed")
                report["passed"] = False
        if capture is not None:
            report["packet_capture"] = capture.finish()
            report["passed"] = bool(report["passed"] and report["packet_capture"]["observed"])
        if namespace is not None and server is not None:
            try:
                namespace.stop_server(server)
                if report["servers"]:
                    report["servers"][-1]["original_joined"] = True
                server = None
            except (AssertionError, OSError, ValueError, subprocess.SubprocessError) as error:
                report["failure_cleanup"] = dict(systemd_stop_confirmed=False, name=type(error).__name__)
        if namespace is None and server is not None:
            if server.poll() is None:
                server.send_signal(signal.SIGTERM)
            forced = False
            try:
                code = server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                forced = True
                os.killpg(server.pid, signal.SIGKILL)
                code = server.wait()
            retired = record_server_exit(report["servers"][-1], server, code, forced=forced)
            report["failure_cleanup"] = dict(server_exit_code=code, forced=forced, original_group_retired=retired)
        if namespace is not None:
            report["network_namespace"] = namespace.close()
            report["passed"] = bool(report["passed"] and report["network_namespace"]["passed"])
        for stream in streams:
            stream.close()
        if data_workload:
            stages, data_stages, data_checkpoints, cleanup_stages, custodians = [], [], [], [], []
            for path in (PRIVATE / "seed-server.log", PRIVATE / "materialized-server.log"):
                if not path.exists():
                    continue
                for line in path.read_text().splitlines():
                    line = re.sub(r"\x1b\[[0-9;]*m", "", line)
                    if "Native custodian observed terminal lifetime" in line:
                        facts = {key: re.search(r'\b' + key + r'=(true|false)(?:\s|$)', line)
                            for key in ("stopped", "physical_closed", "route_live")}
                        if all(facts.values()):
                            custodians.append({key: match[1] == "true" for key, match in facts.items()})
                    if "Native offer cleanup stage" in line:
                        stage = re.search(r'\bstage="?([a-z-]{1,64})"?(?:\s|$)', line)
                        code = re.search(r'\bcode="?([a-z-]{1,64})"?(?:\s|$)', line)
                        if stage:
                            cleanup_stages.append(dict(stage=stage[1], code=code[1] if code else None))
                        continue
                    is_data_failure = "Native data did not complete" in line
                    is_data_checkpoint = "Native data stage reached" in line
                    if "Native offer did not complete" not in line and not is_data_failure and not is_data_checkpoint:
                        continue
                    stage = re.search(r'\bstage="?([a-z-]{1,64})"?(?:\s|$)', line)
                    if stage and is_data_checkpoint:
                        data_checkpoints.append(stage[1])
                        continue
                    code = re.search(r'\bcode="?([a-z-]{1,64})"?(?:\s|$)', line)
                    if stage and code:
                        if is_data_failure:
                            origin = re.search(r'\borigin="?([a-z-]{1,64})"?(?:\s|$)', line)
                            if origin:
                                data_stages.append(dict(stage=stage[1], code=code[1], origin=origin[1]))
                        else:
                            stages.append(dict(stage=stage[1], code=code[1]))
            report["native_offer_failure_stages"] = stages[:16]
            report["native_data_failure_stages"] = data_stages[:32]
            report["native_data_checkpoints"] = data_checkpoints[:64]
            report["native_offer_cleanup_stages"] = cleanup_stages[:64]
            report["native_offer_cleanup_stage_counts"] = {stage: sum(item["stage"] == stage for item in cleanup_stages)
                for stage in ("durable-retirement-recorded", "durable-retirement-retry", "durable-retirement-join")}
            report["native_custodian_terminal_observations"] = custodians[:32]
        report["source_inputs_unchanged"] = before is not None and source() == before
        try:
            report["executables_unchanged"] = (binary is not None and digest(binary) == report["binary_sha256"]
                and (not media_workload or (remote is not None and report.get("remote_binaries_unchanged") is True)
                     or (peer is not None and digest(peer) == report["peer_binary_sha256"])))
        except OSError:
            # A failed seal or disappearing file must leave the original phase report intact.
            report["executables_unchanged"] = False
        if sdk_before is not None:
            report["sdk_dist_inputs_unchanged"] = sdk_inputs() == sdk_before
            report["passed"] = bool(report["passed"] and report["sdk_dist_inputs_unchanged"])
        report["passed"] = bool(report["passed"] and report["source_inputs_unchanged"] and report["executables_unchanged"])
        report["cacheable_build"] = bool(report.get("compile_exit_code") == 0 and report["source_inputs_unchanged"] and report["executables_unchanged"])
        write_component(OUTPUT / "rehearsal.json", report, reserve=component_reserve)
        if os.environ.get("GITHUB_OUTPUT"):
            with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
                stream.write("cacheable_build=" + str(report["cacheable_build"]).lower() + "\n")
    print(json.dumps(dict(fixture_rehearsal_passed=report["passed"], matrix_qualified=False, task_complete=False)))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arm64-component", action="store_true", help="Native Ubuntu24.04 ARM64 local component workload; separate diagnostic identity, never a complete matrix cell")
    parser.add_argument("--trace-replacement-metadata", action="store_true", help="Media diagnostic only: enable existing private replacement phase and metadata diagnostics")
    parser.add_argument("--trace-replacement-commit", action="store_true", help="Media diagnostic only: original replacement phase/error events without authority backtraces, SQL custody or helper timing")
    parser.add_argument("--trace-packet-policy", action="store_true", help="Media diagnostic only: existing current-packet policy outcomes; logging can perturb timing and does not qualify quality")
    parser.add_argument("--resource-cycles", type=int, choices=(1, 3), default=1, help="Explicit full Gate6 resource profile: three real programmes on the same original server/controller")
    parser.add_argument("--actors", action="store_true", help="Include scoped enrollment, original resume and current-authority checks")
    parser.add_argument("--conversation", action="store_true", help="Include actual public Node SDK membership and Session control")
    parser.add_argument("--data-workload", action="store_true", help="Include six actual native data Connections, four participants/two Sessions and observed loopback topology")
    parser.add_argument("--media-workload", action="store_true", help="Include six native Opus/VP8/data Connections with independent decoded 60-second observations; not complete matrix qualification")
    parser.add_argument("--without-host-capture", action="store_true", help="Run the same local media workload while explicitly recording privileged host capture unavailable; never complete cell qualification")
    parser.add_argument("--native-port", type=int, help="Explicit local media fixture UDP port for separately owned packet capture")
    parser.add_argument("--signing-algorithm", choices=("EdDSA", "ES256"), default="EdDSA", help="Generate and exercise the exact server/operator/actor signing cohort")
    parser.add_argument("--network-profile", choices=("local", "remote"), default="local", help="Owned native loopback or isolated Ubuntu systemd/network-namespace fixture")
    parser.add_argument("--mac-local-scratch-parent", type=Path,
                        help="Run one Mac-local native media component in a fresh directory on an admitted private volume")
    args = parser.parse_args()
    if args.resource_cycles == 3 and not args.media_workload:
        parser.error("--resource-cycles=3 requires the full media workload")
    if args.trace_replacement_metadata and not args.media_workload:
        parser.error("--trace-replacement-metadata requires --media-workload")
    if args.trace_replacement_commit and not args.media_workload:
        parser.error("--trace-replacement-commit requires --media-workload")
    if args.trace_packet_policy and not args.media_workload:
        parser.error("--trace-packet-policy requires --media-workload")
    if args.arm64_component and args.network_profile != "local":
        parser.error("--arm64-component requires the local component profile")
    if args.without_host_capture and (not args.media_workload or args.network_profile != "local"):
        parser.error("--without-host-capture requires the explicit local --media-workload component")
    if args.native_port is not None and (not args.media_workload or args.network_profile != "local" or not 1024 <= args.native_port <= 65535):
        parser.error("--native-port requires an explicit local media fixture port in1024..65535")
    if args.mac_local_scratch_parent and (platform.system() != "Darwin" or not args.media_workload or args.network_profile != "local"):
        parser.error("--mac-local-scratch-parent requires a Mac-local media workload")
    raise SystemExit(main(args.actors, args.conversation, args.data_workload, args.signing_algorithm, args.network_profile, args.media_workload, not args.without_host_capture, args.native_port, args.arm64_component, args.trace_replacement_metadata, args.trace_replacement_commit, args.trace_packet_policy, resource_cycles=args.resource_cycles, mac_local_scratch_parent=args.mac_local_scratch_parent))
