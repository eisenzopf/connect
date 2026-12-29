"""Read the record that scripts/lib/calls_started.mjs writes before the first move."""
import math

# Four people talk in one call and two of them also in the other: sessionRoles in
# scripts/check-transport-conversation.mjs, routes in lib/browser_matrix_admission.mjs.
PEOPLE_PER_CALL = [2, 4]


def calls_started(observation):
    """Every person was told of the start of each of their calls and read it as active."""
    if not isinstance(observation, dict) or not isinstance(observation.get("calls"), list):
        return False
    if not isinstance(observation.get("refused_reads"), list):
        return False
    calls = observation["calls"]
    if not all(isinstance(call, dict) and isinstance(call.get("role"), str) and isinstance(call.get("session_id"), str)
               and call.get("state") == "active" and call.get("failure") is None
               and type(call.get("told_after_ms")) in (int, float) and math.isfinite(call["told_after_ms"])
               and call["told_after_ms"] >= 0 for call in calls):
        return False
    people = {}
    for call in calls:
        people.setdefault(call["session_id"], []).append(call["role"])
    return (sorted(map(len, people.values())) == PEOPLE_PER_CALL
        and all(len(set(roles)) == len(roles) for roles in people.values()))


def reads_refused(report):
    """How many reads the server refused for a moment, anywhere in the report.

    The gate repeats such a read to see what follows (scripts/lib/busy_reads.mjs).
    The repeat must not hide the refusal, so a run with one does not qualify."""
    if isinstance(report, list):
        return sum(map(reads_refused, report))
    if not isinstance(report, dict):
        return 0
    own = report.get("refused_reads", 0)
    return (len(own) if isinstance(own, list) else own) + sum(
        reads_refused(value) for key, value in report.items() if key != "refused_reads")


def refused_read_records(report):
    """Every record of a refused read anywhere in the report: which read, why, and how long it was pending.
    The native driver writes them as `refused_read_records`; the browser programme writes them as the
    entries of its `refused_reads` list. The same record found twice (a report repeats its parts) is one."""
    out = []

    def walk(value):
        if isinstance(value, list):
            for item in value:
                walk(item)
        elif isinstance(value, dict):
            for key in ("refused_read_records", "refused_reads"):
                own = value.get(key)
                for record in own if isinstance(own, list) else []:
                    if isinstance(record, dict) and record not in out:
                        out.append(record)
            for key, item in value.items():
                if key not in ("refused_read_records", "refused_reads"):
                    walk(item)

    walk(report)
    return out


def _routes(report, kind):
    """(route, the dict of that kind of media) for every route in the report, each once. A native report
    names the route `index` and marks its picture by `decoded_window_frames`; a browser report names it
    `route` and keeps sound and picture under `audio` and `video`."""
    seen = []

    def walk(value, route=None, key=None):
        if isinstance(value, list):
            for item in value:
                walk(item, route, key)
        elif isinstance(value, dict):
            for name in ("index", "route"):
                if isinstance(value.get(name), int) and not isinstance(value.get(name), bool):
                    route = value[name]
            picture = key == "video" or "decoded_window_frames" in value
            if isinstance(value.get("transition_coverage"), dict) and picture == (kind == "video") \
                    and (key in ("audio", "video") or "decoded_window_frames" in value or kind == "audio") \
                    and (route, value["transition_coverage"]) not in seen:
                seen.append((route, value["transition_coverage"]))
            for name, item in value.items():
                walk(item, route, name)

    walk(report)
    return seen


def picture_holes(report):
    """The picture hole of every move, as the decoded media of each route shows it: the time between the last
    picture before the cut and the first after. A hole the profile does not accept as a handoff (over one
    second) is no entry here; it shows as `longest_other_gap_ms` of its route."""
    out = []
    for route, coverage in _routes(report, "video"):
        cuts = coverage.get("original_public_cuts") or []
        seen = {t.get("id"): t for t in coverage.get("transitions") or [] if isinstance(t, dict)}
        out.append(dict(route=route, moves=[dict(cut=cut.get("id"), cut_ms=cut.get("atMs"),
                picture_hole_ms=(seen.get(cut.get("id")) or {}).get("interruption_ms"))
            for cut in cuts if isinstance(cut, dict)], longest_other_gap_ms=coverage.get("maximum_clean_gap_ms")))
    return out


def silences(report, limit_ms=100):
    """For each person's sound as someone else heard it: how many moves cut it, and the longest silence
    outside a move. A route no move cut belongs to people the moves did not involve; `over_limit` marks
    one of those whose longest silence passed `limit_ms`. Read by people, judged by nothing."""
    out = []
    for route, coverage in _routes(report, "audio"):
        if "maximum_clean_gap_ms" not in coverage:
            continue
        cuts = len(coverage.get("original_public_cuts") or [])
        longest = coverage.get("maximum_clean_gap_ms")
        out.append(dict(route=route, moves=cuts, longest_silence_ms=longest,
            over_limit=bool(cuts == 0 and isinstance(longest, (int, float)) and longest > limit_ms)))
    return out


def moves_made(report):
    """Every move the report names with its times, each once: when it began and when it was complete, or
    the stage times the native driver wrote. A failed move of a browser has the phase it failed in and the
    problem it was told, and no end."""
    out = []

    def walk(value):
        if isinstance(value, list):
            for item in value:
                walk(item)
        elif isinstance(value, dict):
            if isinstance(value.get("operation_id"), str) and ("actual_start_ms" in value or "stage_times" in value
                    or ("phase" in value and "problem" in value)):
                record = {key: value.get(key) for key in ("operation_id", "source_index", "ordinal", "scheduled_start_ms",
                    "actual_start_ms", "completed_ms", "stage_times", "phase", "problem") if key in value}
                if "actual_start_ms" in value and isinstance(value.get("completed_ms"), (int, float)):
                    record["took_ms"] = value["completed_ms"] - value["actual_start_ms"]
                if record not in out:
                    out.append(record)
            for item in value.values():
                walk(item)

    walk(report)
    return out
