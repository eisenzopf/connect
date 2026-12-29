"""The named guest's seven dedicated checks. No matrix cells run here."""
import hashlib
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile

from . import incoming_calls, named_evidence

HOOK = "python3 scripts/check-gate6-incoming-calls.py --carried-by G6-100 --refusal-only"
AV_PROGRAM = ("connect-server", "gate6_canonical_webtransport")
AV_LOG = ".local/gate-6/system-components/cases.log"
LOGS = (incoming_calls.REFUSAL_LOG, AV_LOG)


def components():
    script = Path(__file__).resolve().parents[1] / "verify-gate6-final-system-components.py"
    spec = importlib.util.spec_from_file_location("guest_components", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def inputs(check):
    if not os.environ.get("CONNECT_GATE6_AV_FIXTURE_DIR") or not os.environ.get("CONNECT_GATE6_FFMPEG"):
        raise SystemExit("set CONNECT_GATE6_AV_FIXTURE_DIR and CONNECT_GATE6_FFMPEG to verified guest inputs")
    av = Path(os.environ["CONNECT_GATE6_AV_FIXTURE_DIR"])
    decoder = Path(os.environ["CONNECT_GATE6_FFMPEG"])
    if not av.is_absolute() or not decoder.is_absolute():
        raise SystemExit("the guest requires absolute AV input paths")
    av, decoder = av.resolve(strict=True), decoder.resolve(strict=True)
    return check.check_fixture_inputs(av, av.parent / "vp8-sha256.json", decoder)


def prepare(out, run):
    if not incoming_calls.outside_address_present():
        raise SystemExit(incoming_calls.ADDRESS_HELP)
    inputs(components())
    folder = Path(out).resolve() / run
    folder.mkdir(mode=0o700)
    return folder


def refusal(repo, folder):
    return subprocess.run(HOOK.split(), cwd=repo,
                          env=dict(os.environ, CONNECT_NAMED_GUEST_LOG_ROOT=str(folder))).returncode


def av_cases(exceptions):
    return [test for (crate, program, test), row in exceptions.items()
            if (crate, program) == AV_PROGRAM and row[0] == "ignored-by-design" and row[3] == AV_LOG]


def av(repo, folder, binary, exceptions, commit):
    """Reuse the listed binary and the component verifier's exact, ignored case custody."""
    check = components()
    root = Path(repo).resolve()
    source, lock = check.source_identity(root)
    if source != commit:
        raise SystemExit("source changed before the guest AV checks")
    fixture = inputs(check)
    target = AV_PROGRAM[1]
    requested = av_cases(exceptions)
    if not requested or check.CASES_LOG != AV_LOG:
        raise SystemExit("missing dedicated AV assignment")
    entry = {"path": str(Path(binary).resolve(strict=True)), "sha256": check.digest(Path(binary))}
    identity = {"source": source, "source_lock_sha256": lock, "target": target,
                "binary_sha256": entry["sha256"], "fixtures": fixture}
    scratch = Path(tempfile.mkdtemp(prefix="named-guest-av-"))
    sealed = check.seal_binary(entry, target, scratch)
    cases = []
    resolved = check.resolve_cases(sealed, root, requested, scratch)
    if resolved != [(name, True) for name in requested]:
        raise SystemExit("every dedicated AV case must be an exact ignored selector")
    for number, (name, ignored) in enumerate(resolved):
        leaf = f"av-{number}"
        case = check.run_case(sealed, identity, name, ignored, folder / leaf, scratch / leaf,
                              240, os.environ, root)
        cases.append(case)
        print(f"DEDICATED AV {name} passed={case['passed']}", flush=True)
        if (case["interrupted"] or case["timed_out"] or not check.fully_joined(
                case["custody"], case["outer_group_drained"]) or not case["fixture_child_joined"]):
            raise SystemExit(f"guest AV custody failed for {name}")
    if check.digest(sealed) != entry["sha256"]:
        raise SystemExit("sealed guest AV binary changed")
    sealed.unlink()
    summary = {"scratch": str(scratch), "targets": {target: {"cases": cases}}}
    check.write_cases_log(root, source, summary, guest_folder=folder)
    return all(case["passed"] for case in cases)


def digests(folder, exceptions, commit, tree):
    required = [(name, row[3]) for (_, _, name), row in exceptions.items() if row[0] == "ignored-by-design"]
    if set(path for _, path in required) != set(LOGS):
        raise SystemExit("guest dedicated checks do not match the committed exceptions")
    hashes = {}
    for path in LOGS:
        log = folder / path
        if not log.is_file() or log.resolve() != log.absolute():
            raise SystemExit(f"missing or redirected guest log: {path}")
        data = log.read_bytes()
        text = data.decode(errors="replace")
        if not text.partition("\n")[0].endswith(f" run {folder.name}"):
            raise SystemExit(f"guest dedicated log belongs to another run: {path}")
        for name, where in required:
            if path == where:
                issue = named_evidence.dedicated_log_shows(text, name, commit, tree)
                if issue:
                    raise SystemExit(f"{name}: {issue}")
        hashes[path] = hashlib.sha256(data).hexdigest()
    return hashes
