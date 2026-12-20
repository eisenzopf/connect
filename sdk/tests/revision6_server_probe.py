"""Revision 6 shared methods and solo admission through the public Python SDK.

Runs against the real canonical server. Credentials stay in the helper
configs named by the spec file; this script never reads or prints them.
"""
import asyncio
import json
import sys

from connect_sdk import Client
from connect_sdk.sdk_types import (ConversationCloseOptions, MessageHistoryQuery,
                                   MutationOptions, RequestOptions, SdkError)

OPTIONS = RequestOptions(5000)
CAPS = {"audio": ["g.711-mu"]}


def mutation(operation_id):
    return MutationOptions(operation_id, OPTIONS)


def emit(value):
    sys.stdout.write(json.dumps(value) + "\n")
    sys.stdout.flush()


async def phase(expected):
    line = await asyncio.get_running_loop().run_in_executor(None, sys.stdin.readline)
    if line.strip() != expected:
        raise RuntimeError("expected phase " + expected)


def failure(error):
    if isinstance(error, SdkError):
        return {"kind": error.kind, "certainty": error.certainty,
                "observation": error.observation is not None,
                "answered": error.problem is not None}
    return {"error": str(error)}


async def outcome(work):
    try:
        value = await work()
        if hasattr(value, "wait"):
            await value.wait(OPTIONS)
        return {"accepted": True}
    except Exception as error:  # every refusal is reported, never retried
        return failure(error)


async def end(view):
    """Read until this client itself reports its end. Afterwards it sends nothing."""
    reads = []
    while True:
        reads.append(await outcome(lambda: view.history(MessageHistoryQuery(limit=1), OPTIONS)))
        if reads[-1].get("answered") is not True or len(reads) == 10000:
            return reads


async def main(spec):
    tag = spec["tag"]
    close_input = ConversationCloseOptions(reason_code=200, reason="revocation")
    owner = Client(spec["owner_config"], spec["executable"])
    peer = Client(spec["peer_config"], spec["executable"])
    try:
        await phase("solo")
        room = owner.conversations.by_id(spec["cid"])

        def invite(operation_id):
            return room.sessions.invite(spec["solo_session"], [], "voice", "conference", CAPS,
                                        mutation(operation_id))
        first = await (await invite(tag + "-solo")).wait(OPTIONS)
        session = await first.value.refresh(OPTIONS)
        conversation = await room.refresh(OPTIONS)
        issuer = next((p for p in conversation.participants
                       if p.identity_id == spec["owner_identity"] and p.active), None)
        replay = await (await invite(tag + "-solo")).wait(OPTIONS)
        reopen = await outcome(lambda: invite(tag + "-solo-again"))
        emit({"phase": "solo", "record_id": first.snapshot.record_id, "state": session.state,
              "topology_revision": int(session.topology_revision),
              "session_revision": int(session.revision),
              "issuer_participant": issuer and issuer.id,
              "issuer_epoch": issuer and issuer.membership_epoch,
              "replay_record_id": replay.snapshot.record_id, "reopen": reopen})

        await phase("allowed")
        view, closing = peer.conversations.by_id(spec["cid"]), owner.conversations.by_id(spec["cid"])
        page = await view.history(MessageHistoryQuery(limit=1), OPTIONS)
        read = await view.report_read(spec["message_id"], spec["read_at"], mutation(tag + "-read"))
        read_reference, read_done = read.reference_json(), await read.wait(OPTIONS)
        close = await closing.close(close_input, mutation(tag + "-close"))
        close_reference, close_done = close.reference_json(), await close.wait(OPTIONS)
        emit({"phase": "allowed", "history": [m.message_id for m in page.messages],
              "read_record": read_done.snapshot.record_id,
              "read_message": read_done.value.message_id,
              "read_participant": read_done.value.participant_id,
              "read_epoch": read_done.value.membership_epoch,
              "close_record": close_done.snapshot.record_id, "closed_id": close_done.value.id})

        await phase("revoked")
        peer_end, owner_end = await end(view), await end(closing)
        refusals = {
            "history": await outcome(lambda: view.history(MessageHistoryQuery(limit=1), OPTIONS)),
            "read_replay": await outcome(lambda: view.report_read(
                spec["message_id"], spec["read_at"], mutation(tag + "-read"))),
            "close_replay": await outcome(lambda: closing.close(close_input, mutation(tag + "-close"))),
            "read_restore": await outcome(lambda: peer.operations.restore(
                read_reference, peer.operation_kinds.message_read).status(OPTIONS)),
            "close_restore": await outcome(lambda: owner.operations.restore(
                close_reference, owner.operation_kinds.conversation_close).status(OPTIONS)),
        }
        # A replay normally arrives on a new connection: open fresh clients with
        # the revoked credentials and replay every original there too.
        owner2 = Client(spec["owner_config"], spec["executable"])
        peer2 = Client(spec["peer_config"], spec["executable"])
        try:
            view2 = peer2.conversations.by_id(spec["cid"])
            closing2 = owner2.conversations.by_id(spec["cid"])
            fresh = {
                "history": await outcome(lambda: view2.history(MessageHistoryQuery(limit=1), OPTIONS)),
                "read_replay": await outcome(lambda: view2.report_read(
                    spec["message_id"], spec["read_at"], mutation(tag + "-read"))),
                "close_replay": await outcome(lambda: closing2.close(close_input, mutation(tag + "-close"))),
                "read_restore": await outcome(lambda: peer2.operations.restore(
                    read_reference, peer2.operation_kinds.message_read).status(OPTIONS)),
                "close_restore": await outcome(lambda: owner2.operations.restore(
                    close_reference, owner2.operation_kinds.conversation_close).status(OPTIONS)),
            }
        finally:
            for client in (peer2, owner2):
                try:
                    await client.close(OPTIONS)
                except SdkError:
                    pass
        emit({"phase": "revoked", "peer_end": peer_end, "owner_end": owner_end, "refusals": refusals, "fresh": fresh})
    finally:
        for client in (peer, owner):
            try:
                await client.close(OPTIONS)
            except SdkError:
                pass  # a revoked owner may refuse its own bounded close


if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as stream:
        SPEC = json.load(stream)
    try:
        asyncio.run(main(SPEC))
    except Exception as error:
        emit({"phase": "failed", "error": repr(error), "detail": failure(error)})
        sys.exit(1)
