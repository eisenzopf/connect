"""The record of a run in which both calls started for everybody."""


def started():
    people = [("main", role) for role in range(1, 5)] + [("side", role) for role in (1, 2)]
    return dict(waited_ms=310, refused_reads=[], calls=[dict(role=f"participant-{role}", session_id=session, state="active",
        told_after_ms=200 + role, failure=None) for session, role in people])
