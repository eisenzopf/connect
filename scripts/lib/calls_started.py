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
