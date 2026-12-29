"""Adjudicate three macOS-only cases without removing any assigned program."""
import hashlib
from pathlib import Path

RETIREMENT = ("connect-server", "gate4_vapi_retirement_load")
LOAD = "retired_setups_reuse_capacity_through_the_full_session_limit"
SECRETS = ("connect-server", "secrets_native")
KEYCHAIN = ("isolated_native_keychain", "native_keychain_child")
LISTENERS = ("retirement::only_connection_refused_proves_a_listener_closed",
             "retirement::an_accepting_listener_is_observed_as_open")
LINUX = ("linux::protected_references_select_only_the_configured_environment",
         "linux::protected_file_required_and_neither_backend_allows_linux_mutations")
PINS = {
    "crates/connect-server/tests/gate4_vapi_retirement_load.rs":
        "0021b42e30beacff926dd50f68a8de0f8c130d78f68fe6fca8f0ecccfaedb1cd",
    "scripts/check-voice-retirement.py":
        "796d53c9cf74b68c0b0d96945225c2dff63a336da0167c3d77de91634806026b",
}


def not_run():
    return {"--".join(RETIREMENT): [LOAD], "--".join(SECRETS): list(KEYCHAIN)}


def notices():
    return [f"NOT RUN ON LINUX\t{program}\t{test}\tmacOS only, no Linux evidence"
            for program, tests in not_run().items() for test in tests]


def check(repo, results, named_tests, exceptions):
    """The pinned load case must be listed as ignored. All Linux siblings must pass."""
    problems = []
    for path, expected in PINS.items():
        source = Path(repo) / path
        if not source.is_file() or source.is_symlink() or hashlib.sha256(source.read_bytes()).hexdigest() != expected:
            problems.append(f"REVIEW CHANGED MACOS LOAD PROFILE\t{path}")
    if results.get(RETIREMENT, {}).get(LOAD) != "ignored":
        problems.append(f"EXPECTED MACOS LOAD CASE LISTED AS IGNORED\t{LOAD}")
    if named_tests.get((RETIREMENT, LOAD)) != {"scripts/lib/qualification_report.py", "scripts/lib/voice_retirement_report.py"}:
        problems.append(f"REVIEW CHANGED MACOS LOAD EVIDENCE CLAIMS\t{LOAD}")
    if RETIREMENT + ("*",) in exceptions or RETIREMENT + (LOAD,) in exceptions:
        problems.append(f"MACOS LOAD PROFILE CANNOT BE EXCEPTED\t{LOAD}")
    for test in KEYCHAIN:
        if test in results.get(SECRETS, {}):
            problems.append(f"MACOS TEST LISTED ON LINUX\t{'--'.join(SECRETS)}\t{test}")
    for target, names in ((RETIREMENT, LISTENERS), (SECRETS, LINUX)):
        for test in names:
            if results.get(target, {}).get(test) != "pass":
                problems.append(f"LINUX TEST MISSING OR RED\t{'--'.join(target)}\t{test}")
    return problems
