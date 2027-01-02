"""One test program run in named parts, one after another, and the proof that the parts are the whole.

The parts stand in a committed file. The runner keeps, under logs/, the program's own full list
(<program>.whole.list), each part's own list (<program>.<part>.list) and libtest's file for each part
(<program>.<part>.libtest.log). The first line of the one result file carries, in the order of the
committed file:

    parts 3 a=<libtest's file>,<list>,<program file>,<exit> b=... c=... whole=<list> after=<program file>

(each a sha256, the exit a number or "time-limit"). The final check accepts exactly this form, and only
for a program that the committed file divides.
"""
import hashlib
import os
import re
import shlex

PARTS = "scripts/fixtures/confirming-run-parts.tsv"
HEX = "[0-9a-f]{64}"
PART = re.compile(r"[a-z][a-z0-9-]*")
ONE = re.compile(rf"([a-z][a-z0-9-]*)=({HEX}),({HEX}),({HEX}),(-?\d+|time-limit)")


def read(repo):
    """(crate, program) -> [(part, libtest arguments)], in the order they run."""
    path = os.path.join(repo, PARTS)
    out = {}
    if not os.path.isfile(path):
        return out
    with open(path) as handle:
        for number, line in enumerate(handle, 1):
            if not line.strip() or line.startswith("#"):
                continue
            cols = line.rstrip("\n").split("\t")
            crate, _, program = cols[0].rpartition("--")
            words = shlex.split(cols[2]) if len(cols) == 3 else []
            rest = list(words)
            while rest and (not rest[0].startswith("-") or (rest[0] == "--skip" and len(rest) > 1 and not rest[1].startswith("-"))):
                rest = rest[2 if rest[0] == "--skip" else 1:]
            rows = out.setdefault((crate, program), [])
            if (not crate or not program or not words or rest or not PART.fullmatch(cols[1])
                    or cols[1] in ("whole", "after") or cols[1] in dict(rows)):
                raise SystemExit(f"{path}:{number}: a line reads crate--program<TAB>part<TAB>name filters and --skip only, each part once")
            rows.append((cols[1], words))
    for key, rows in out.items():
        if len(rows) < 2:
            raise SystemExit(f"{path}: {'--'.join(key)} has one part only")
    return out


def sha(data):
    return hashlib.sha256(data).hexdigest()


def list_text(names):
    return "".join(name + "\n" for name in names)


def coverage_problem(whole, lists):
    """None when the lists together are exactly `whole`, each name once and no list empty."""
    joined = [name for names in lists for name in names]
    if not whole or len(set(whole)) != len(whole):
        return "PARTS OF A PROGRAM WHOSE LIST IS EMPTY OR NAMES A TEST TWICE"
    if not all(lists):
        return "AN EMPTY PART"
    if len(set(joined)) != len(joined):
        return "A TEST IN TWO PARTS"
    if set(joined) - set(whole):
        return "A PART HOLDS A TEST THAT THE PROGRAM DOES NOT LIST"
    if set(whole) - set(joined):
        return "A TEST IN NO PART"
    return None


def states(listed, log, code):
    """The states of one part's tests from libtest's own file. A part that did not finish (a listed test
    without a line, a time limit, an exit that does not fit what the file says) is red for all its tests."""
    fits = code == ("101" if "fail" in log.values() else "0")
    if not fits or set(log) != set(listed):
        return dict.fromkeys(listed, "fail")
    return {name: log[name] for name in listed}


def header(rows, whole, after):
    """`rows`: (part, sha256 of libtest's file, of the list, of the program file before the part, exit)."""
    return (f"parts {len(rows)} " + " ".join(f"{part}={log},{names},{program},{code}" for part, log, names, program, code in rows)
            + f" whole={whole} after={after}")


def problem(path, head, tests, rows, read_run_log):
    """What is wrong with the result file of a divided program, or None. `rows` is its committed division."""
    prefix, _, command = head.partition(" command ")
    found = re.findall(rf" parts (\d+) ((?:\S+ )+)whole=({HEX}) after=({HEX}) ", prefix + " ")
    if len(found) != 1 or re.search(r"\bresults ", prefix):
        return "RESULT WITHOUT THE RECORD OF ITS PARTS"
    count, body, whole_sha, after = found[0]
    said = [ONE.fullmatch(word) for word in body.split()]
    if not all(said) or int(count) != len(rows) or [one[1] for one in said] != [part for part, _ in rows]:
        return "RESULT WITHOUT EXACTLY ITS COMMITTED PARTS"
    commands = command.split(" ; ")
    base = re.fullmatch(r"(cargo test --locked --offline --no-fail-fast -p \S+(?: --features \S+)? (?:--lib|--test \S+) -- --test-threads=\d+) .*", commands[0])
    if not base or commands != [f"{base[1]} {shlex.join(words)}" for _, words in rows]:
        return "PARTS WITHOUT THEIR COMMITTED COMMANDS"
    if {one[4] for one in said} != {after}:
        return "PARTS OF MORE THAN ONE PROGRAM FILE"
    stem = os.path.join(os.path.dirname(path), "logs", os.path.basename(path)[:-len(".tsv")])

    def kept(name, digest):
        where = f"{stem}.{name}"
        if os.path.islink(where) or not os.path.isfile(where):
            return None, f"PART WITHOUT ITS FILE ({name})"
        with open(where, "rb") as handle:
            data = handle.read()
        if sha(data) != digest:
            return None, f"PART FILE CHANGED OR FROM ANOTHER RUN ({name})"
        return data.decode(errors="replace"), None

    text, wrong = kept("whole.list", whole_sha)
    if wrong:
        return wrong
    whole, lists, expected = text.splitlines(), [], {}
    for one in said:
        text, wrong = kept(one[1] + ".list", one[3])
        if wrong:
            return wrong
        log, wrong = kept(one[1] + ".libtest.log", one[2])
        if wrong:
            return wrong
        lists.append(text.splitlines())
        expected.update(states(lists[-1], read_run_log(log), one[5]))
    wrong = coverage_problem(whole, lists)
    if wrong:
        return wrong
    if list(tests) != whole:
        return "RESULT DIFFERS FROM THE PROGRAM'S OWN LIST"
    if tests != expected:
        return "RESULT DIFFERS FROM LIBTEST'S OWN FILES"
    return None
