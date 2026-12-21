"""Canonical HTTP cursor pages and the private observation application API."""
import asyncio
import json
import sys
from connect_sdk import (
    CanonicalHttpClient, ConversationId, HttpClient, HttpCommandScope, RequestOptions,
)


async def probe(v):
    scope = HttpCommandScope(ConversationId(v["cid"]))
    async with CanonicalHttpClient(v["base"], v["token"]) as client:
        async def read(kind, payload, expected):
            batch = await client.request(kind, payload, scope, RequestOptions(5000))
            frames = [frame.to_json() for frame in batch]
            assert frames[-1]["type"] == "ack"
            matches = [frame for frame in frames if frame["type"] == expected]
            assert len(matches) == 1 and matches[0]["cid"] == v["cid"]
            return matches[0]["payload"]

        first = await read("conversation.get", {"limit": 1}, "conversation.snapshot")
        assert first["has_more"]
        count = len(first["items"])
        cursor = first["next_page"]
        while cursor:
            page = await read("conversation.get", {"page": cursor, "limit": 1}, "conversation.snapshot")
            assert page["cursor"] == first["cursor"]
            count += len(page["items"])
            cursor = page.get("next_page")
        assert count >= 5
        event = await read("conversation.subscribe", {"live": False, "after": v["cursor"], "limit": 1}, "conversation.event")
        assert event["data"]["data"]["data"]["id"] == v["message_id"]
        assert event["revision"] == 1 and event["data"]["operation_id"] == "message"


v = json.load(sys.stdin)
asyncio.run(probe(v))
client = HttpClient(v["base"], v["token"])
own = client.session_observations(v["cid"], v["sid"])
assert own["observations"][0]["observation_id"] == v["observation_id"]
assert own["observations"][0]["source"]["correlation_id"] == own["routes"][0]["correlation_id"]
assert own["routes"][0]["capabilities"]["speech"] is False
peer = HttpClient(v["base"], v["foreign_token"]).session_observations(v["cid"], v["sid"])
assert not peer["observations"] and not peer["routes"]
assert not hasattr(client, "publish_session_observation")
print(json.dumps(dict(passed=True)))
