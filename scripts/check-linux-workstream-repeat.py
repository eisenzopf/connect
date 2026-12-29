#!/usr/bin/env python3
"""Recheck Linux reruns of the migration groups whose inputs changed.

Keep the published Mac receipts intact. Reconstruct the subset and selector
identities from the pinned receipt and the tested Git tree. Pass --log-dir
to verify the named results against the private exported Cargo logs.
"""
import argparse
from collections import Counter
from functools import cache
import hashlib
import json
from pathlib import Path
import re
import runpy

ROOT = Path(__file__).resolve().parents[1]
BASE = runpy.run_path(str(ROOT / "scripts/check-runtime-workstreams.py"))
require = BASE["require"]
blob = BASE["historical_blob"]
SOURCE = "2aa20eb2d7135c4d677cada100e082472986cfef"
LOGS = {
    "supp-2aa2.log": ({"connect-store", "connect-session-runtime"},
                      "58ae40706eb81d60b7df73aa3d679cf1623e338b4977da5cc465c72f4eb6ee4e"),
    "supp-durable-2aa2.log": ({"connect-durable"},
                              "b8858cc632170566368468f27738a2b531f7ab90c2ea6b1591f0be3dcad47a9d"),
    "supp-handoff-2aa2.log": ({"connect-installation-conformance"},
                              "467d7fddc9cc17c66199d07700d4d7c1a1bcb85fc4b5008c367425dd4691997d"),
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


@cache
def source(path):
    return blob(SOURCE, path)


def affected():
    raw = source("docs/developer/" + BASE["SUPPLEMENTAL"])
    require(digest(raw) == BASE["SUPPLEMENTAL_DIGEST"], "Unexpected original receipt")
    groups = json.loads(raw, object_pairs_hook=BASE["unique"])
    selected = {}
    changes = set()
    for name, group in groups.items():
        current = {path: digest(source(path)) for path in group["sources"]}
        changed = {path for path, sha in current.items() if sha != group["sources"][path]}
        if not changed:
            continue
        changes.update(changed)
        packages = {item["path"].split("/")[1] for item in group["checks"]}
        matches = [name for name, (covered, _) in LOGS.items() if packages <= covered]
        require(len(matches) == 1, "Ambiguous scope " + name)
        log = matches[0]
        selected[name] = dict(log=log, sha256=LOGS[log][1], sources=current, checks=group["checks"])
    require(len(changes) == 18 and len(selected) == 8, "Unexpected affected groups")
    return selected


def verify(log_dir):
    records = affected()
    index = BASE["read"]("connect-runtime-workstreams.json")
    totals = Counter()
    for name, record in records.items():
        require(all(case["result"] == "Passed" for case in record["checks"]), name)
        totals.update(case["stream"] for case in record["checks"])
    require(sum(totals.values()) == 63, "Missing supplemental cases")
    for filename, (_, sha) in LOGS.items():
        require(sha and re.fullmatch("[a-f0-9]{64}", sha), "Missing digest for " + filename)
        if log_dir:
            raw = (log_dir / filename).read_bytes()
            require(digest(raw) == sha, "Unreviewed raw report " + filename)
            lines = raw.decode().splitlines()
            require(SOURCE in lines and "Linux aarch64" in lines, "Missing build identity")
            if "connect-durable" in LOGS[filename][0]:
                require("Finished `release` profile [optimized]" in raw.decode()
                        and all("/release/deps/" in line for line in lines if line.strip().startswith("Running ")),
                        "Expected optimized writer measurements")
            expected = Counter(c["binary"] for r in records.values() if r["log"] == filename
                               for c in r["checks"])
            found = Counter()
            for block in re.split(r"^[ \t]*Running +", raw.decode(), flags=re.M)[1:]:
                target = re.match(r"(?:unittests src/lib|tests/\w+)\.rs \((?:[^\n]*/)?(\w+)-[a-f0-9]+\)", block)
                if not target:
                    continue
                key = target[1]
                require(key in expected and key not in found, "Unexpected test program " + key)
                footers = re.findall(r"^test result: (.+)$", block, re.M)
                require(len(footers) == 1 and footers[0].startswith(
                    f"ok. {expected[key]} passed; 0 failed; 0 ignored;"), "Wrong result " + key)
                found[key] = expected[key]
            require(found == expected, "Missing Cargo target " + filename)
    BASE["verify_supplemental"](index, log_dir, records, source)
    for name, record in records.items():
        print(f'{name}: {len(record["checks"])} cases in {record["log"]}')
    print(f'{SOURCE[:9]} Linux ARM64. 63 checks across {len(records)} groups. '
          + ("Raw logs verified." if log_dir else "Source bindings only."))
    print("Historical scopes and full workstream acceptance are unchanged.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path)
    verify(parser.parse_args().log_dir)
