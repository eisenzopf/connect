"""Where the programs of the confirming run run.

Owner's choice of 2027-01-01 (22:56 UTC), with the reviewer's conditions: the test programs count from x86-64
cloud machines, one machine named for each program before the run. On ARM, in the gate's guest, stay the
programs of ARM_ONLY: the telephone program, the device moves with revocation, the five consultation programs,
and the two release measurements (their numbers are judged and belong to the machine that ships), and every
program whose own sources guard on the ARM machine or use what only the guest's run provides
(bound_to_the_guest), and the programs of ORDINARY_USER, BUILT_BEFORE and SDK_STEP. No place runs as root. A program
that runs in committed parts is spread over machines, one part each. The five picture tests and the two
refused-caller tests are ignored by design everywhere but in the guest, where their own steps prove them.
scripts/tests/test_named_evidence.py holds the committed assignment
(scripts/fixtures/confirming-run-places.tsv) against place_rule().

The ruling of 2026-12-29 (no judged time and no guest fixture outside the guest) is replaced by this one.
CLOCK still says what "judges a time" means: lib/cloud_machines.py makes the list of tests that may be
repeated once from it.
"""
import glob
import os
import re

CLOCK = re.compile(r'elapsed\(\)(?:\.as_\w+\(\))?\s*(?:<=?|>=?)|assert!\([^;]{0,200}elapsed\(|Instant::now\(\)\s*(?:<=?|>=?)'
                   r'|SystemTime::now\(\)[^;]{0,80}(?:<=?|>=?)')
FIXTURE = re.compile(r'CONNECT_GATE6_|\.local/gate-6|ffmpeg|chromium|firefox|/workspace/|systemd|sudo ')
ARM_ONLY = (("connect-server", "behaviour_telephone"), ("connect-server", "behaviour_replace_revocation"),
            ("connect-server", "behaviour_consult_after_handoff"), ("connect-server", "behaviour_consultation_answer"),
            ("connect-server", "behaviour_consultation_leaving"), ("connect-server", "behaviour_consultation_reservation"),
            ("connect-server", "behaviour_private_consultation"), ("connect-durable", "pages"), ("connect-durable", "wall_time"))
# Programs with a test that can check a refusal only as an ordinary user in a folder it cannot write: the guest.
# (Every place runs as an ordinary user, lib/cloud_machines.py refuse_root; this one stays where that is proven.)
ORDINARY_USER = (("connect-store", "gate3_artifact_lifecycle"),)
# Programs that start a program the guest's commands build before the runner (confirming-run-commands.txt builds
# the connector host example there; a cloud machine runs the runner only, and the test is red without it).
BUILT_BEFORE = (("connect-server", "connector_host"),)
# The four SDK-HTTP programs: the guest's own step scripts/gate6-sdk-step-19.sh runs them against the installed
# packages there, and the runner's result and that step's logs are read in one place.
SDK_STEP = tuple(("connect-server", f"gate6_sdk_http_{surface}") for surface in ("browser", "node", "python", "rust"))


# What makes a program need the guest, found in its own sources: a guard on the ARM machine (the program refuses,
# skips or fails elsewhere), or the picture fixtures that only the guest holds. The decoder is no such thing: a
# cloud machine has ffmpeg and exports CONNECT_GATE6_FFMPEG like the guest, and every test that reads the
# setting fails without it (expect or unwrap), none skips.
ARM_GUARD = re.compile(r'consts::ARCH|target_arch\s*=\s*"aarch64"')
GUEST_GIVES = re.compile(r'CONNECT_GATE6_AV_FIXTURE_DIR')


def module_files(root):
    """Every source file of one test program: its root and all that it declares with mod, #[path] or include!,
    followed to the end."""
    seen, todo = set(), [(os.path.normpath(root), True)]
    while todo:
        path, is_root = todo.pop()
        if path in seen or not os.path.isfile(path):
            continue
        seen.add(path)
        with open(path, errors="replace") as handle:
            text = handle.read()
        here, base = os.path.dirname(path), os.path.basename(path)
        own = here if is_root or base in ("mod.rs", "lib.rs", "main.rs") else os.path.join(here, base[:-3])
        pathed = set()
        for m in re.finditer(r'#\[path\s*=\s*"([^"]+)"\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;', text):
            todo.append((os.path.normpath(os.path.join(here, m[1])), False))
            pathed.add(m[2])
        for m in re.finditer(r'^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;',text, re.M):
            if m[1] not in pathed:
                todo += [(os.path.join(own, m[1] + ".rs"), False), (os.path.join(own, m[1], "mod.rs"), False)]
        for m in re.finditer(r'include!\(\s*"([^"]+)"\s*\)', text):
            todo.append((os.path.normpath(os.path.join(here, m[1])), False))
    return sorted(seen)


def bound_to_the_guest(repo, source):
    """(ARM guards, things only the guest gives) in the program's whole module tree."""
    guard = gives = 0
    for path in module_files(os.path.join(repo, source)):
        with open(path, errors="replace") as handle:
            text = handle.read()
        guard += len(ARM_GUARD.findall(text))
        gives += len(GUEST_GIVES.findall(text))
    return guard, gives


def place_rule(repo, crate, program, source, divided):
    """guest, spread, or cloud (one of the cloud machines)."""
    if (crate, program) in ARM_ONLY + ORDINARY_USER + BUILT_BEFORE + SDK_STEP or any(bound_to_the_guest(repo, source)):
        return "guest"
    return "spread" if divided else "cloud"
def sources(repo, program, source):
    """The files whose tests the program holds: a library's test code, or the test file with its modules."""
    source = os.path.join(repo, source)
    if program == "lib":
        return glob.glob(os.path.join(os.path.dirname(source), "**", "*.rs"), recursive=True)
    folder = os.path.dirname(source)
    out = {source, *glob.glob(os.path.join(folder, program, "**", "*.rs"), recursive=True)}
    with open(source, errors="replace") as handle:
        text = handle.read()
    named = [os.path.normpath(os.path.join(folder, path)) for path in re.findall(r'#\[path\s*=\s*"([^"]+)"\]', text)]
    named += [os.path.join(folder, name + ".rs") for name in re.findall(r'^\s*mod (\w+);', text, re.M)]
    named += [os.path.join(folder, name, "mod.rs") for name in re.findall(r'^\s*mod (\w+);', text, re.M)]
    for path in named:
        out.add(path)
        out.update(glob.glob(os.path.join(path[:-3] if not path.endswith("mod.rs") else os.path.dirname(path), "**", "*.rs"), recursive=True))
    return sorted(path for path in out if os.path.isfile(path))
