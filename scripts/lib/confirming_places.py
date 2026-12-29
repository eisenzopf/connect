"""Which programs of the confirming run may run in the second place (a cloud Linux machine).

Ruled 2026-12-29: only a program that needs no fixture of the gate's guest and judges no wall-clock time.
The rule is text, so it errs to the guest: a program whose test sources compare an elapsed time or the
clock, or name a guest fixture, runs in the guest. scripts/tests/test_named_evidence.py holds the
committed assignment (scripts/fixtures/confirming-run-places.tsv) against it.
"""
import glob
import os
import re

CLOCK = re.compile(r'elapsed\(\)(?:\.as_\w+\(\))?\s*(?:<=?|>=?)|assert!\([^;]{0,200}elapsed\(|Instant::now\(\)\s*(?:<=?|>=?)'
                   r'|SystemTime::now\(\)[^;]{0,80}(?:<=?|>=?)')
FIXTURE = re.compile(r'CONNECT_GATE6_|\.local/gate-6|ffmpeg|chromium|firefox|/workspace/|systemd|sudo ')
GUEST_CRATES = ("connect-server", "connect-service", "connect-media-conformance")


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


def needs_the_guest(repo, crate, program, source):
    """(clock judgments, fixture names) found in the program's test sources; the crates of the server always."""
    if crate in GUEST_CRATES:
        return (1, 0)
    clock = fixture = 0
    for path in sources(repo, program, source):
        with open(path, errors="replace") as handle:
            text = handle.read()
        if program == "lib":
            start = text.find("#[cfg(test)]")
            text = text[start:] if start >= 0 else (text if "tests" in os.path.relpath(path, repo) else "")
        clock += len(CLOCK.findall(text))
        fixture += len(FIXTURE.findall(text))
    return (clock, fixture)
