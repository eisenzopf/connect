#!/usr/bin/env python3
"""Audit every saved Firefox sender in a closed Linux matrix archive.

A clean run need not contain any repeated draws. Independently exercise the
publication links on all moved senders, even in that case. This diagnostic
never grades media or modifies the closed reports and cannot replace the
source-frame verifier's full packet proof.
"""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path

from lib.rtc_source_frame_witness import (
    CYCLE_JSON_BYTES, StatsIndex, census_point, decode_census, mapping_summaries,
    need, prepare_pair, public_intervals, read_json,
)


def check_cycle(cycle, summaries):
    stats = StatsIndex(cycle)
    checked = set()
    moves = cycle["programme"]["moves"]
    need(len(moves) == 4, "expected-four-moves")
    for index in sorted({move["source_index"] for move in moves}):
        routes = [row for row in cycle["decoded_media"]["routes"]
                  if row["source_route_index"] == index]
        need(len(routes) == 1, "ambiguous-receiving-route")
        route = routes[0]
        census = decode_census(route)
        for interval in public_intervals(cycle, index)[1:]:
            # Select once from original public callbacks, independent of the
            # resulting mapping. Never search for a pair that happens to pass.
            start = interval["start_ms"] / 1000 + 1
            end = min(start + 1, (interval["end_ms"] or 62000) / 1000)
            rows = [n for n, row in enumerate(census["rows"]) if start <= row[2] < end]
            need(len(rows) >= 2, "missing-replacement-callbacks")
            pair = dict(first=census_point(census, rows[0]), current=census_point(census, rows[1]))
            binding = prepare_pair(cycle, route, pair, summaries, stats)["source_publication_binding"]
            need(binding["phase"] == "replacement-published"
                 and binding["public_connection_id"] == interval["owner"]
                 and binding["publication_operation_id"] == interval["operation_id"],
                 "wrong-replacement-publication")
            checked.add(binding["runtime_connection_id"])
    need(len(checked) == len(moves), "missing-unique-replacement")
    return checked


def audit(folder):
    component = (folder / "component.json").read_bytes()
    report = json.loads(component)
    need(report["transport"] == "firefox-wss-webrtc" and report["stage"] == "quality"
         and report["diagnostic_options"]["rtc_source_frame_witness"] is True,
         "expected-prospective-firefox-quality")
    servers = [s for s in report["servers"] if s["name"] == "materialized-server"]
    need(len(servers) == 1 and servers[0]["original_joined"] is True
         and servers[0]["original_exit_code"] == 0 and servers[0]["original_process_group_joined"] is True,
         "original-server-not-joined")
    summaries, digest = mapping_summaries(folder / "private/materialized-server.log",
                                           servers[0]["original_pid"])
    raw = folder / "private/browser"
    archives = report["browser_observation"]["resource_cycles"]
    need([a["index"] for a in archives] == [1, 2, 3], "expected-three-cycles")
    checked = set()
    for archive in archives:
        path = raw / "cycles" / f"cycle-{archive['index']}" / "cycle-observation.json"
        cycle, sha = read_json(path, CYCLE_JSON_BYTES)
        need(sha == archive["observation_sha256"]
             and cycle["cycle"]["workload_id"] == archive["workload_id"], "cycle-hash-or-owner")
        checked.update(check_cycle(cycle, summaries))
    counts = Counter(b["phase"] for b in summaries.source_bindings)
    need(counts == {"initial-ready": 18, "replacement-published": 12}
         and len(checked) == 12, "incomplete-publication-coverage")
    return dict(cell=report["cell_id"], source=report["source_revision"],
                component_sha256=hashlib.sha256(component).hexdigest(),
                server_log_sha256=digest, publications=counts, checked_moves=len(checked))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="Unpacked original Firefox component archive")
    print(json.dumps(audit(parser.parse_args().folder), sort_keys=True))
