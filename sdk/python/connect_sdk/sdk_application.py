"""Named functions for the server's application HTTP operations.

Each function forms one request and hands it to the Rust owner, which sends it
once to the application endpoint of the client configuration. Nothing here
retries, caches, pages or waits. A refusal by the server reaches the caller
with its public code unchanged. Results are the protocol's own objects,
checked by the validators the package already has.
"""
from __future__ import annotations

import base64
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Never

from .sdk_types import Json, MutationOptions, RequestOptions, SdkError, freeze, identifier
from .task_types import TASK_PROFILE, TaskCommand

if TYPE_CHECKING:
    from .client import Client

_U32 = 2**32
_U64 = 2**64
_I64 = 2**63
# The bound of one base64 chunk inside an operation body, as the server has it.
APPEND_BYTES = 32 * 1024
# The bound of one chunk on the byte routes.
CHUNK_BYTES = 1024 * 1024


def _refuse(mutation: bool) -> Never:
    # One value for reads and writes, as the Rust owner answers a body it cannot read.
    raise SdkError("validation", "not-submitted")


def _read(options: Any) -> RequestOptions:
    if type(options) is not RequestOptions:
        _refuse(False)
    return options


def _write(options: Any) -> tuple[str, RequestOptions]:
    """The caller's saved id is the endpoint's request id; no extensions travel."""
    if type(options) is not MutationOptions or options.extensions is not None:
        _refuse(True)
    return options.operation_id, options.request


def _name(value: Any, mutation: bool) -> str:
    if not identifier(value):
        _refuse(mutation)
    return value


def _text(value: Any, mutation: bool, maximum: int = 4096) -> str:
    if type(value) is not str or not 0 < len(value) <= maximum:
        _refuse(mutation)
    return value


def _whole(value: Any, mutation: bool, limit: int = _U64, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value < limit:
        _refuse(mutation)
    return value


def _fields(value: Any, required: tuple[str, ...], optional: tuple[str, ...], mutation: bool) -> Mapping[str, Any]:
    if (not isinstance(value, Mapping) or any(type(key) is not str for key in value)
            or not set(required) <= set(value) <= set(required) | set(optional)):
        _refuse(mutation)
    return value


def _chunk(value: Any, maximum: int) -> str:
    if not isinstance(value, (bytes, bytearray, memoryview)) or not 0 < len(value) <= maximum:
        _refuse(True)
    return base64.b64encode(bytes(value)).decode("ascii")


def _outcome(expected: str):
    from .protocol import valid_data

    def decode(value):
        if (type(value) is not dict or set(value) != {"kind", "data"} or value["kind"] != expected
                or not valid_data(expected, value["data"])):
            raise ValueError()
        return freeze(value["data"])
    return decode


async def _operate(client: Client, operation: dict, options: RequestOptions, mutation: bool) -> Json:
    """One application operation, one request; an answer of another kind is a protocol error."""
    from .protocol import expected_kind
    return await client._helper.request({"type": "application", "operation": operation}, options,
                                        _outcome(expected_kind(operation)), None, mutation)


def _link(value: Any, cid: str, mutation: bool) -> dict:
    """An ArtifactLink as the server issued it. Its path is a secret."""
    if (not isinstance(value, Mapping) or value.get("conversation_id") != cid or not identifier(value.get("artifact_id"))
            or type(value.get("path")) is not str or not 0 < len(value["path"]) <= 4096):
        _refuse(mutation)
    return {key: child for key, child in value.items()}


async def _download(client: Client, cid: str, file_id: str, link: dict | None, offset: Any, limit: Any, options: Any) -> Json:
    action = {"type": "application_bytes", "direction": "download", "conversation_id": cid, "artifact_id": _name(file_id, False),
              "offset": _whole(offset, False), "limit": _whole(limit, False, CHUNK_BYTES + 1, 1)}
    if link is not None:
        action["link"] = link

    def decode(value):
        if (type(value) is not dict or set(value) != {"data", "offset", "eof"} or type(value["data"]) is not str
                or value["offset"] != action["offset"] or type(value["eof"]) is not bool):
            raise ValueError()
        raw = base64.b64decode(value["data"], validate=True)
        if len(raw) > action["limit"]:
            raise ValueError()
        return freeze({"data": raw, "offset": value["offset"], "eof": value["eof"]})
    return await client._helper.request(action, _read(options), decode, None, False)


async def _upload(client: Client, cid: str, file_id: str, link: dict | None, offset: Any, data: Any, options: Any) -> Json:
    request_id, request = _write(options)
    action = {"type": "application_bytes", "direction": "upload", "conversation_id": cid, "artifact_id": _name(file_id, True),
              "offset": _whole(offset, True), "data": _chunk(data, CHUNK_BYTES), "request_id": request_id}
    if link is not None:
        action["link"] = link
    return await client._helper.request(action, request, _outcome("artifact"), None, True)


@dataclass(frozen=True, repr=False)
class Files:
    """Files of one conversation. Link values are secrets and stay out of errors."""
    _client: Client
    _cid: str

    async def download(self, file_id: str, offset: int, limit: int, options: RequestOptions) -> Json:
        """One chunk of raw bytes: {data, offset, eof}. At most 1 MiB."""
        return await _download(self._client, self._cid, file_id, None, offset, limit, options)

    async def upload(self, file_id: str, offset: int, data: bytes, options: MutationOptions) -> Json:
        """One chunk of raw bytes, at most 1 MiB."""
        return await _upload(self._client, self._cid, file_id, None, offset, data, options)

    async def download_by_link(self, link: Mapping[str, Json], offset: int, limit: int, options: RequestOptions) -> Json:
        value = _link(link, self._cid, False)
        return await _download(self._client, self._cid, value["artifact_id"], value, offset, limit, options)

    async def upload_by_link(self, link: Mapping[str, Json], offset: int, data: bytes, options: MutationOptions) -> Json:
        value = _link(link, self._cid, True)
        return await _upload(self._client, self._cid, value["artifact_id"], value, offset, data, options)

    async def begin(self, input: Mapping[str, Json], options: MutationOptions) -> Json:
        request_id, request = _write(options)
        value = _fields(input, ("name", "media_type", "size", "sha256", "to"), ("expires_at",), True)
        operation = {"op": "artifact_begin", "to": value["to"], "request_id": request_id, "conversation_id": self._cid,
                     "name": _text(value["name"], True), "media_type": _text(value["media_type"], True),
                     "size": _whole(value["size"], True), "sha256": _text(value["sha256"], True, 64)}
        if value.get("expires_at") is not None:
            operation["expires_at"] = _whole(value["expires_at"], True, _I64, -_I64)
        return await _operate(self._client, operation, request, True)

    async def append(self, file_id: str, offset: int, data: bytes, options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "artifact_append", "request_id": request_id, "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, True), "offset": _whole(offset, True),
                                             "data": _chunk(data, APPEND_BYTES)}, request, True)

    async def finish(self, file_id: str, options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "artifact_finish", "request_id": request_id, "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, True)}, request, True)

    async def read(self, file_id: str, offset: int, limit: int, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "artifact_get", "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, False), "offset": _whole(offset, False),
                                             "limit": _whole(limit, False, _U32, 1)}, _read(options), False)

    async def inspect(self, file_id: str, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "artifact_inspect", "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, False)}, _read(options), False)

    async def issue_upload_link(self, file_id: str, expires_in: int, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "artifact_upload_link", "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, False),
                                             "expires_in": _whole(expires_in, False, _U32)}, _read(options), False)

    async def issue_download_link(self, file_id: str, message_id: str, expires_in: int, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "artifact_download_link", "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, False), "message_id": _name(message_id, False),
                                             "expires_in": _whole(expires_in, False, _U32)}, _read(options), False)

    async def read_by_link(self, file_id: str, link: str, offset: int, limit: int, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "artifact_link_get", "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, False), "link": _text(link, False),
                                             "offset": _whole(offset, False), "limit": _whole(limit, False, _U32, 1)},
                              _read(options), False)

    async def append_by_link(self, file_id: str, link: str, offset: int, data: bytes, options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "artifact_link_append", "request_id": request_id, "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, True), "link": _text(link, True),
                                             "offset": _whole(offset, True), "data": _chunk(data, APPEND_BYTES)}, request, True)

    async def delete(self, file_id: str, options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "artifact_delete", "request_id": request_id, "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, True)}, request, True)


@dataclass(frozen=True, repr=False)
class Contacts:
    """Native ownership pairing. The start answer holds a one-use challenge."""
    _client: Client

    async def start_pairing(self, peer_identity_id: str, expires_at: int, options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "contact_pairing_start", "request_id": request_id,
                                             "peer_identity_id": _name(peer_identity_id, True),
                                             "expires_at": _whole(expires_at, True, _I64, -_I64)}, request, True)

    async def complete_pairing(self, pairing_id: str, challenge: str, options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "contact_pairing_complete", "request_id": request_id,
                                             "pairing_id": _name(pairing_id, True), "challenge": _text(challenge, True)},
                              request, True)

    async def revoke_pairing(self, pairing_id: str, options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "contact_pairing_revoke", "request_id": request_id,
                                             "pairing_id": _name(pairing_id, True)}, request, True)

    async def state(self, peer_identity_id: str, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "contact_state", "peer_identity_id": _name(peer_identity_id, False)},
                              _read(options), False)


@dataclass(frozen=True, repr=False)
class Tasks:
    _client: Client

    async def command(self, command: TaskCommand, options: RequestOptions) -> Json:
        """One connect-task/1 command. It carries its own request id; keep it to repeat the call."""
        if not isinstance(command, Mapping) or type(command.get("action")) is not str:
            _refuse(True)
        return await _operate(self._client, {"op": "task", "request": {"task_profile": TASK_PROFILE, "command": command}},
                              _read(options), True)


@dataclass(frozen=True, repr=False)
class Context:
    _client: Client
    _cid: str

    async def deliveries(self, input: Mapping[str, Json], options: RequestOptions) -> Json:
        value = _fields(input, ("limit",), ("before",), False)
        before = value.get("before")
        return await _operate(self._client, {"op": "context_deliveries", "conversation_id": self._cid,
                                             "before": None if before is None else _text(before, False),
                                             "limit": _whole(value["limit"], False, _U32)}, _read(options), False)

    async def view(self, limit: int, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "context_view", "conversation_id": self._cid,
                                             "limit": _whole(limit, False, _U32)}, _read(options), False)


@dataclass(frozen=True, repr=False)
class Inbox:
    _client: Client

    async def read(self, input: Mapping[str, Json], options: RequestOptions) -> Json:
        """One page. The server holds the request for at most wait_ms (0 to 5000)."""
        value = _fields(input, ("limit", "wait_ms"), ("cursor",), False)
        cursor = value.get("cursor")
        return await _operate(self._client, {"op": "inbox", "cursor": None if cursor is None else _text(cursor, False),
                                             "limit": _whole(value["limit"], False, _U32),
                                             "wait_ms": _whole(value["wait_ms"], False, 5001)}, _read(options), False)


@dataclass(frozen=True, repr=False)
class Availability:
    _client: Client

    async def set(self, input: Mapping[str, Json], options: MutationOptions) -> Json:
        request_id, request = _write(options)
        value = _fields(input, ("state", "expires_at"), ("preferred_route",), True)
        route = value.get("preferred_route")
        return await _operate(self._client, {"op": "availability_set", "request_id": request_id,
                                             "state": _text(value["state"], True, 64),
                                             "preferred_route": None if route is None else _text(route, True),
                                             "expires_at": _whole(value["expires_at"], True, _I64, -_I64)}, request, True)

    async def get(self, identity_id: str, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "availability_get", "identity_id": _name(identity_id, False)},
                              _read(options), False)
