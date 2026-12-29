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
    """Every record of a refused read anywhere in the report: which read, why, and how long it was pending."""
    if isinstance(report, list):
        return [record for value in report for record in refused_read_records(value)]
    if not isinstance(report, dict):
        return []
    own = report.get("refused_read_records", [])
    return [record for record in (own if isinstance(own, list) else []) if isinstance(record, dict)] + [
        record for key, value in report.items() if key != "refused_read_records" for record in refused_read_records(value)]


def picture_holes(report):
    """The picture hole of every move, as the decoded media of each route shows it: the time between the last
    picture before the cut and the first after. A hole the profile does not accept as a handoff (over one
    second) is no entry here; it shows as `longest_other_gap_ms` of its route."""
    out = []

    def walk(value, route=None):
        if isinstance(value, list):
            for item in value:
                walk(item, route)
        elif isinstance(value, dict):
            if isinstance(value.get("index"), int) and isinstance(value.get("video"), dict):
                route = value["index"]
            coverage = value.get("transition_coverage") if "decoded_window_frames" in value else None
            if isinstance(coverage, dict):
                cuts = coverage.get("original_public_cuts") or []
                seen = {t.get("id"): t for t in coverage.get("transitions") or [] if isinstance(t, dict)}
                out.append(dict(route=route, moves=[dict(cut=cut.get("id"), cut_ms=cut.get("atMs"),
                        picture_hole_ms=(seen.get(cut.get("id")) or {}).get("interruption_ms"))
                    for cut in cuts if isinstance(cut, dict)], longest_other_gap_ms=coverage.get("maximum_clean_gap_ms")))
            for item in value.values():
                walk(item, route)

    walk(report)
    return out


def silences(report, limit_ms=100):
    """For each person's sound as someone else heard it: how many moves cut it, and the longest silence
    outside a move. A route no move cut belongs to people the moves did not involve; `over_limit` marks
    one of those whose longest silence passed `limit_ms`. Read by people, judged by nothing."""
    out = []

    def walk(value, route=None):
        if isinstance(value, list):
            for item in value:
                walk(item, route)
        elif isinstance(value, dict):
            if isinstance(value.get("index"), int):
                route = value["index"]
            coverage = value.get("transition_coverage") if "decoded_window_frames" not in value else None
            if isinstance(coverage, dict) and "maximum_clean_gap_ms" in coverage:
                cuts = len(coverage.get("original_public_cuts") or [])
                longest = coverage.get("maximum_clean_gap_ms")
                out.append(dict(route=route, moves=cuts, longest_silence_ms=longest,
                    over_limit=bool(cuts == 0 and isinstance(longest, (int, float)) and longest > limit_ms)))
            for item in value.values():
                walk(item, route)

    walk(report)
    return out
