"""Invite, be answered, prepare audio through the public Python SDK.

Runs against the real canonical server. Credentials stay in the helper
configs named by the spec file; this script never reads or prints them.
"""
import asyncio
import json
import sys

from connect_sdk import Client, ConnectionId, SessionId, StreamId
from connect_sdk.sdk_types import (MutationOptions, NonEmpty, OfferedStream, RequestOptions,
                                   SdkError)

OPTIONS = RequestOptions(20000)
CAPS = {"audio": ["g.711-mu"]}


def mutation(name):
    return MutationOptions("python-" + name, OPTIONS)


async def main(spec):
    owner = Client(spec["owner_config"], spec["executable"])
    peer = Client(spec["peer_config"], spec["executable"])
    answered = 0

    def session(client, index):
        return client.conversations.by_id(spec["cid"]).sessions.by_id(
            SessionId(f"python-session-{index}"))

    async def one(index):
        nonlocal answered
        sessions = owner.conversations.by_id(spec["cid"]).sessions
        invitation = await sessions.invite(
            SessionId(f"python-session-{index}"), [spec["peer_participant"]], "voice",
            "conference", CAPS, mutation(f"invite-{index}"))
        await invitation.wait(OPTIONS)
        invited = session(peer, index)
        current = await invited.refresh(OPTIONS)
        accepted = await invited.accept(CAPS, current.topology_revision, mutation(f"accept-{index}"))
        await accepted.wait(OPTIONS)
        answered += 1
        if index == 0:
            return
        # One person may have 32 open Sessions. The first one stays.
        ending = session(owner, index)
        current = await ending.refresh(OPTIONS)
        ended = await ending.end(200, "complete", current.topology_revision, mutation(f"end-{index}"))
        await ended.wait(OPTIONS)

    try:
        for index in range(spec["invitations"]):
            await one(index)
        offer = await session(owner, 0).connections.offer(
            ConnectionId("python-connection"),
            NonEmpty(OfferedStream(StreamId("python-audio"), "audio", "sendrecv",
                                   NonEmpty("g.711-mu"))),
            mutation("audio"))
        connection = (await offer.wait(OPTIONS)).value
        print(json.dumps({"answered": answered, "connection": connection.id,
                          "stream_revision": int(connection.receipt_stream_revision),
                          "state": (await session(owner, 0).refresh(OPTIONS)).state}))
        return 0
    except SdkError as error:
        print(json.dumps({"answered": answered, "failed": str(error), "kind": error.kind,
                          "certainty": error.certainty}))
        return 1
    finally:
        for client in (peer, owner):
            try:
                await client.close(OPTIONS)
            except SdkError:
                pass


if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as stream:
        SPEC = json.load(stream)
    sys.exit(asyncio.run(main(SPEC)))
