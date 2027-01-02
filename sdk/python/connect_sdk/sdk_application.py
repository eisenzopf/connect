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
# The largest chunk a server can be configured to take, on the byte routes
# and inside an operation body alike. The package has no smaller bound of its
# own: a server with a smaller one says so itself.
CHUNK_BYTES = 1024 * 1024
# The server bounds the whole path of a file link at 8,192 bytes.
LINK_BYTES = 8192
# The server gives at most 100 invitations in one page and refuses a page of none.
INVITATION_PAGE = 100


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


def _text(value: Any, mutation: bool, maximum: int | None = None) -> str:
    # No bound of the package's own: the server decides how long a cursor or a
    # pairing challenge may be. Only a file link has a bound, the server's.
    if type(value) is not str or not value or (maximum is not None and len(value) > maximum):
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
            or type(value.get("path")) is not str or not 0 < len(value["path"]) <= LINK_BYTES):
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
                                             "data": _chunk(data, CHUNK_BYTES)}, request, True)

    async def finish(self, file_id: str, options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "artifact_finish", "request_id": request_id, "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, True)}, request, True)

    async def read(self, file_id: str, offset: int, limit: int, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "artifact_get", "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, False), "offset": _whole(offset, False),
                                             "limit": _whole(limit, False, CHUNK_BYTES + 1, 1)}, _read(options), False)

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
                                             "artifact_id": _name(file_id, False), "link": _text(link, False, LINK_BYTES),
                                             "offset": _whole(offset, False), "limit": _whole(limit, False, CHUNK_BYTES + 1, 1)},
                              _read(options), False)

    async def append_by_link(self, file_id: str, link: str, offset: int, data: bytes, options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "artifact_link_append", "request_id": request_id, "conversation_id": self._cid,
                                             "artifact_id": _name(file_id, True), "link": _text(link, True, LINK_BYTES),
                                             "offset": _whole(offset, True), "data": _chunk(data, CHUNK_BYTES)}, request, True)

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
                              _read(options), "request_id" in command)


    async def issue_access(self, input: Mapping[str, Json], options: MutationOptions) -> Json:
        """Issue a task access. The answer holds a bearer: never log or print it."""
        value = _fields(input, ("definition",), (), True)
        if not isinstance(value["definition"], Mapping):
            _refuse(True)
        return await _routed(self._client, "application_route", "task-access.issue", None, {"definition": value["definition"]}, options, True, True)

    async def revoke_access(self, input: Mapping[str, Json], options: MutationOptions) -> Json:
        value = _fields(input, ("grant_id",), (), True)
        return await _routed(self._client, "application_route", "task-access.revoke", None, {"grant_id": _name(value["grant_id"], True)}, options, True)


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
        """One page. wait_ms is how long the server may hold the request for something new."""
        value = _fields(input, ("limit", "wait_ms"), ("cursor",), False)
        cursor = value.get("cursor")
        return await _operate(self._client, {"op": "inbox", "cursor": None if cursor is None else _text(cursor, False),
                                             "limit": _whole(value["limit"], False, _U32),
                                             "wait_ms": _whole(value["wait_ms"], False, _U32)}, _read(options), False)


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


def _route(value: Any) -> bool:
    """The server's ParticipantRoute; candidates are the server's own objects."""
    return (isinstance(value, dict)
            and set(value) == {"conversation_id", "conversation_revision", "participant_id", "membership_epoch", "reason", "selected", "candidates"}
            and identifier(value["conversation_id"]) and identifier(value["participant_id"])
            and all(type(value[key]) is int and value[key] >= 0 for key in ("conversation_revision", "membership_epoch"))
            and type(value["reason"]) is str and (value["selected"] is None or isinstance(value["selected"], dict))
            and isinstance(value["candidates"], list) and all(isinstance(item, dict) for item in value["candidates"]))


async def session_observations(client: Client, cid: str, sid: str, query: Any, options: Any) -> Json:
    value = _fields(query, (), ("after", "limit", "wait_ms"), False)
    after, limit = value.get("after"), value.get("limit")
    sent: dict = {"after": None if after is None else _text(after, False), "limit": None if limit is None else _whole(limit, False, _U32)}
    if "wait_ms" in value:
        sent["wait_ms"] = _whole(value["wait_ms"], False, _U32)
    return await _operate(client, {"op": "session_observations", "conversation_id": cid, "session_id": sid, "query": sent},
                          _read(options), False)


async def participant_route(client: Client, cid: str, pid: str, input: Any, options: Any) -> Json:
    value = _fields(input, ("purpose", "direction", "media", "transports", "failover"), ("preferred_device_id", "reachability"), False)
    for key in ("media", "transports"):
        if type(value[key]) not in (list, tuple) or any(type(item) is not str for item in value[key]):
            _refuse(False)
    device = value.get("preferred_device_id")
    request = {"conversation_id": cid, "participant_id": pid, "purpose": _text(value["purpose"], False, 64),
               "direction": _text(value["direction"], False, 64), "media": list(value["media"]),
               "transports": list(value["transports"]), "preferred_device_id": None if device is None else _name(device, False),
               "failover": _text(value["failover"], False, 64)}
    if value.get("reachability") is not None:
        request["reachability"] = _text(value["reachability"], False, 64)

    def decode(outcome):
        if type(outcome) is not dict or set(outcome) != {"kind", "data"} or outcome["kind"] != "participant_route" or not _route(outcome["data"]):
            raise ValueError()
        if outcome["data"]["conversation_id"] != cid or outcome["data"]["participant_id"] != pid:
            raise ValueError()
        return freeze(outcome["data"])
    return await client._helper.request({"type": "application", "operation": {"op": "participant_route", "request": request}},
                                        _read(options), decode, None, False)


async def resolve(client: Client, address: str, options: Any) -> Json:
    return await _operate(client, {"op": "resolve", "address": _text(address, False)}, _read(options), False)


async def capabilities_of(client: Client, address: str, conversation_id: Any, options: Any) -> Json:
    """What the addressed identity can take, as the server answers; not what this package can do."""
    return await _operate(client, {"op": "capabilities", "address": _text(address, False),
                                   "conversation_id": None if conversation_id is None else _name(conversation_id, False)},
                          _read(options), False)


async def browser_binding(client: Client, input: Any, options: Any) -> Json:
    value = _fields(input, (), ("conversation_id", "session_id"), False)
    operation = {"op": "browser_binding"}
    for key in ("conversation_id", "session_id"):
        if value.get(key) is not None:
            operation[key] = _name(value[key], False)
    return await _operate(client, operation, _read(options), False)


async def health(client: Client, options: Any) -> Json:
    return await _operate(client, {"op": "health"}, _read(options), False)


async def membership_invitations(client: Client, input: Any, options: Any) -> Json:
    value = _fields(input, ("limit",), ("after",), False)
    after = value.get("after")
    return await _operate(client, {"op": "membership_invitations", "after": None if after is None else _text(after, False),
                                   "limit": _whole(value["limit"], False, INVITATION_PAGE + 1, 1)}, _read(options), False)


@dataclass(frozen=True, repr=False)
class Membership:
    """Invitations, leaving and shared history of one conversation."""
    _client: Client
    _cid: str

    async def _change(self, change: dict, expected_revision: Any, options: Any) -> Json:
        operation_id, request = _write(options)
        result = await _operate(self._client, {"op": "membership", "request": {
            "operation_id": operation_id, "conversation_id": self._cid,
            "expected_revision": _whole(expected_revision, True), "change": change}}, request, True)
        if result["receipt"]["operation_id"] != operation_id or result["receipt"]["conversation_id"] != self._cid:
            raise SdkError("protocol", "uncertain")
        return result

    async def invite(self, input: Mapping[str, Json], expected_revision: int, options: MutationOptions) -> Json:
        value = _fields(input, ("identity_id", "kind", "role", "expires_at"), (), True)
        return await self._change({"action": "invite", "identity_id": _name(value["identity_id"], True),
                                   "kind": _text(value["kind"], True, 64), "role": _text(value["role"], True, 64),
                                   "expires_at": _whole(value["expires_at"], True, _I64, -_I64)}, expected_revision, options)

    async def join(self, invitation_id: str, expected_revision: int, options: MutationOptions) -> Json:
        return await self._change({"action": "join", "invitation_id": _name(invitation_id, True)}, expected_revision, options)

    async def decline(self, invitation_id: str, expected_revision: int, options: MutationOptions) -> Json:
        return await self._change({"action": "decline", "invitation_id": _name(invitation_id, True)}, expected_revision, options)

    async def cancel_invitation(self, invitation_id: str, expected_revision: int, options: MutationOptions) -> Json:
        return await self._change({"action": "cancel_invitation", "invitation_id": _name(invitation_id, True)}, expected_revision, options)

    async def leave(self, expected_revision: int, options: MutationOptions) -> Json:
        return await self._change({"action": "leave"}, expected_revision, options)

    async def share_history(self, input: Mapping[str, Json], expected_revision: int, options: MutationOptions) -> Json:
        value = _fields(input, ("resources", "participants", "provenance"), (), True)
        if (type(value["resources"]) not in (list, tuple) or any(not isinstance(item, Mapping) for item in value["resources"])
                or type(value["participants"]) not in (list, tuple)):
            _refuse(True)
        return await self._change({"action": "share_history", "resources": [dict(item) for item in value["resources"]],
                                   "participants": [_name(item, True) for item in value["participants"]],
                                   "provenance": _text(value["provenance"], True)}, expected_revision, options)

    async def revoke_history_share(self, sharing_id: str, expected_revision: int, options: MutationOptions) -> Json:
        return await self._change({"action": "revoke_history_share", "sharing_id": _name(sharing_id, True)}, expected_revision, options)

    async def snapshot(self, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "membership_snapshot", "conversation_id": self._cid}, _read(options), False)


async def report_delivered(client: Client, cid: str, message_id: str, options: Any) -> Json:
    request_id, request = _write(options)
    return await _operate(client, {"op": "message_receipt", "request_id": request_id, "conversation_id": cid,
                                   "message_id": _name(message_id, True), "state": "delivered"}, request, True)


@dataclass(frozen=True, repr=False)
class ReceiptPreferences:
    _client: Client
    _cid: str

    async def get(self, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "receipt_preferences_get", "conversation_id": self._cid}, _read(options), False)

    async def set(self, input: Mapping[str, Json], options: MutationOptions) -> Json:
        request_id, request = _write(options)
        value = _fields(input, ("delivery", "read"), (), True)
        if type(value["delivery"]) is not bool or type(value["read"]) is not bool:
            _refuse(True)
        return await _operate(self._client, {"op": "receipt_preferences_set", "request_id": request_id, "conversation_id": self._cid,
                                             "delivery": value["delivery"], "read": value["read"]}, request, True)


async def provider_status(client: Client, cid: str, options: Any) -> Json:
    return await _operate(client, {"op": "provider_status", "conversation_id": cid}, _read(options), False)


def _release(value: Any) -> dict:
    """The caller's own statement about a call this server cannot settle."""
    fields = _fields(value, ("attestation",), ("original_stopped", "call_over", "accepted_by_unknown", "without_ring_limit"), True)
    release: dict = {"attestation": _text(fields["attestation"], True, 512)}
    for key in ("original_stopped", "call_over", "accepted_by_unknown", "without_ring_limit"):
        if key in fields:
            if type(fields[key]) is not bool:
                _refuse(True)
            release[key] = fields[key]
    return release


@dataclass(frozen=True, repr=False)
class Calls:
    _client: Client
    _cid: str

    async def status(self, call_id: str, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "call_status", "conversation_id": self._cid, "call_id": _name(call_id, False)},
                              _read(options), False)

    async def release(self, call_id: str, release: Mapping[str, Json], options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "call_release", "request_id": request_id, "conversation_id": self._cid,
                                             "call_id": _name(call_id, True), "release": _release(release)}, request, True)


@dataclass(frozen=True, repr=False)
class PhoneLegs:
    _client: Client
    _cid: str

    async def status(self, sip_leg_id: str, options: RequestOptions) -> Json:
        return await _operate(self._client, {"op": "sip_status", "conversation_id": self._cid, "sip_leg_id": _name(sip_leg_id, False)},
                              _read(options), False)

    async def release(self, sip_leg_id: str, release: Mapping[str, Json], options: MutationOptions) -> Json:
        request_id, request = _write(options)
        return await _operate(self._client, {"op": "sip_release", "request_id": request_id, "conversation_id": self._cid,
                                             "sip_leg_id": _name(sip_leg_id, True), "release": _release(release)}, request, True)


class _Secret(dict):
    """A result that holds a secret: its text form shows no value."""
    __slots__ = ()

    def __repr__(self) -> str:
        return "<secret result>"
    __str__ = __repr__


async def _routed(client: Any, verb: str, route: str, identifier_: str | None, body: Mapping[str, Json] | None,
                  options: Any, mutation: bool, secret: bool = False) -> Json:
    """One request on a named route outside /v1/operations, through the helper."""
    action: dict = {"type": verb, "route": route}
    if identifier_ is not None:
        action["id"] = identifier_
    if body is not None:
        action["body"] = {key: value for key, value in body.items()}
    if mutation:
        operation_id, request = _write(options)
        action["mutation"] = {"operation_id": operation_id}
    else:
        request = _read(options)

    def decode(value):
        if type(value) is not dict:
            raise ValueError()
        return _Secret(value) if secret else freeze(value)
    return await client._helper.request(action, request, decode, None, mutation)


async def discover_transports(client: Client, options: Any) -> Json:
    return await _routed(client, "application_route", "discovery", None, None, options, False)


class RecordingReference:
    """Where a recording can be fetched. It belongs to the client that got it
    and shows nothing: its address is a secret the helper keeps."""
    __slots__ = ("_client", "_handle", "__weakref__")

    def __init__(self):
        raise SdkError("validation", "read-only")

    def __repr__(self) -> str:
        return "<recording reference>"


def _reference(client: Client, handle: str) -> RecordingReference:
    reference = object.__new__(RecordingReference)
    object.__setattr__(reference, "_client", client)
    object.__setattr__(reference, "_handle", handle)
    return reference


@dataclass(frozen=True, repr=False)
class Recordings:
    """Recordings of one Session."""
    _client: Client
    _cid: str
    _sid: str

    async def fetch(self, selector: Mapping[str, Json], options: RequestOptions) -> Json:
        """One request. The record itself ({delivery: "inline", record}) or where
        it is ({delivery: "url", reference}); fetch that with Client.records.download."""
        value = _fields(selector, (), ("uuid", "url", "content_hash"), False)
        sent = {key: _text(value[key], False) for key in ("uuid", "url", "content_hash") if value.get(key) is not None}
        if "uuid" not in sent and "url" not in sent:
            _refuse(False)
        client = self._client

        def decode(answer):
            if type(answer) is not dict or answer.get("delivery") not in ("inline", "url"):
                raise ValueError()
            if answer["delivery"] == "inline":
                if set(answer) != {"delivery", "record"} or type(answer["record"]) is not dict:
                    raise ValueError()
                return freeze(answer)
            if set(answer) != {"delivery", "reference"} or type(answer["reference"]) is not str or not 0 < len(answer["reference"]) <= 256:
                raise ValueError()
            return freeze({"delivery": "url", "reference": _reference(client, answer["reference"])})
        return await client._helper.request({"type": "recording_fetch", "conversation_id": self._cid, "session_id": self._sid,
                                             "selector": sent}, _read(options), decode, None, False)


@dataclass(frozen=True, repr=False)
class Records:
    _client: Client

    async def download(self, reference: RecordingReference, options: RequestOptions) -> Json:
        """One request: {media_type, data}. The reference comes from Session.recordings.fetch of this client."""
        if type(reference) is not RecordingReference or reference._client is not self._client:
            _refuse(False)

        def decode(answer):
            if (type(answer) is not dict or set(answer) != {"media_type", "data"} or type(answer["media_type"]) is not str
                    or type(answer["data"]) is not str):
                raise ValueError()
            return freeze({"media_type": answer["media_type"], "data": base64.b64decode(answer["data"], validate=True)})
        return await self._client._helper.request({"type": "record_download", "reference": reference._handle},
                                                  _read(options), decode, None, False)
