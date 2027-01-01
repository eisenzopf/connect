"""Sends canonical commands, one JSON line each, through the public
CanonicalHttpClient, and prints what came back. The credential comes from the
private spec file named on the command line and is never printed.
"""
import asyncio
import dataclasses
import json
import sys

from connect_sdk import CanonicalHttpClient, HttpCommandScope
from connect_sdk.sdk_types import RequestOptions, SdkError


async def main(spec):
    client = CanonicalHttpClient(spec["endpoint"], spec["credential"])
    names = {"cid": "conversation_id"}
    loop = asyncio.get_running_loop()
    while line := await loop.run_in_executor(None, sys.stdin.readline):
        ask = json.loads(line)
        scope = HttpCommandScope(**{names.get(k, k): v for k, v in ask["scope"].items()})
        try:
            frames = await client.request(ask["type"], ask["payload"], scope, RequestOptions(15000))
            answer = {"frames": [frame.to_json() for frame in frames]}
        except SdkError as error:
            problem = error.problem and {field.name: str(getattr(error.problem, field.name))
                                         for field in dataclasses.fields(error.problem)}
            answer = {"refused": {"kind": error.kind, "certainty": error.certainty,
                                  "problem": problem}}
        sys.stdout.write(json.dumps(answer) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as stream:
        SPEC = json.load(stream)
    asyncio.run(main(SPEC))
