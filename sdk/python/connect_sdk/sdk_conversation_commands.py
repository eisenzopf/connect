"""Conversation input and response checks. History never publishes a read."""
from __future__ import annotations

from datetime import datetime
import re
from typing import Any, TYPE_CHECKING

from .sdk_types import (
    CanonicalHistoryPage, ConversationCloseOptions, HistoryMessage, Json,
    MessageHistoryQuery, NonEmpty, OperationKey, ReceiptAcknowledgement, SdkError,
    freeze, identifier,
)

if TYPE_CHECKING:
    from .client import Client


def instant(value: str) -> datetime:
    if (type(value) is not str or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:[Zz]|[+-][0-9]{2}:[0-5][0-9])", value)):
        raise SdkError("validation", "not-submitted")
    try:
        return datetime.fromisoformat(value.upper().replace("Z", "+00:00"))
    except ValueError:
        raise SdkError("validation", "not-submitted") from None


def _cursor(value: Any) -> bool:
    return type(value) is str and re.fullmatch(r"[A-Za-z0-9._~-]{1,2048}", value) is not None


def close_input(value: ConversationCloseOptions) -> dict:
    if (type(value) is not ConversationCloseOptions
            or (value.reason_code is not None and (type(value.reason_code) is not int or not 0 <= value.reason_code <= 65535))
            or (value.expected_revision is not None and (type(value.expected_revision) is not int or not 0 <= value.expected_revision < 2**53-1))
            or (value.reason is not None and (type(value.reason) is not str
                or any(ord(c) < 32 or 127 <= ord(c) <= 159 or 0xd800 <= ord(c) <= 0xdfff for c in value.reason)
                or len(value.reason.encode("utf-8")) > 512))):
        raise SdkError("validation", "not-submitted")
    return {k: v for k, v in vars(value).items() if v is not None}


def history_input(query: MessageHistoryQuery) -> dict:
    if (type(query) is not MessageHistoryQuery
            or type(query.include_attachments) is not bool
            or (query.limit is not None and (type(query.limit) is not int or not 1 <= query.limit < 128))
            or (query.since_msg_id is not None and not identifier(query.since_msg_id))
            or (query.cursor is not None and not _cursor(query.cursor))):
        raise SdkError("validation", "not-submitted")
    since = instant(query.since) if query.since is not None else None
    until = instant(query.until) if query.until is not None else None
    if since is not None and until is not None and since > until:
        raise SdkError("validation", "not-submitted")
    return {k: v for k, v in vars(query).items() if v is not None}


def history_page(value: Any, query: MessageHistoryQuery) -> CanonicalHistoryPage:
    if (type(value) is not dict or set(value) != {"messages", "nextCursor"}
            or type(value["messages"]) is not list or len(value["messages"]) > (query.limit or 100)
            or (value["nextCursor"] is not None and (not _cursor(value["nextCursor"]) or value["nextCursor"] == query.cursor))):
        raise ValueError()
    messages = []
    ids = set()
    for payload in value["messages"]:
        if (type(payload) is not dict or not identifier(payload.get("msg_id"))
                or payload["msg_id"] in ids or not identifier(payload.get("from"))
                or type(payload.get("body")) is not str or type(payload.get("content_type")) is not str
                or type(payload.get("to")) is not list or not payload["to"]
                or not all(identifier(recipient) for recipient in payload["to"])
                or len(set(payload["to"])) != len(payload["to"])):
            raise ValueError()
        ids.add(payload["msg_id"])
        recipients = NonEmpty(payload["to"][0], payload["to"][1:])
        messages.append(HistoryMessage(payload["msg_id"], payload["from"], recipients, freeze(payload)))
    return CanonicalHistoryPage(tuple(messages), value["nextCursor"])


def report_result(value: Any, client: Client, key: OperationKey, saved: Json) -> ReceiptAcknowledgement:
    if (type(value) is not dict or set(value) != {"conversationId", "messageId", "participantId", "membershipEpoch", "recorded"}
            or value["conversationId"] != key.scope.conversation_id
            or not identifier(value["messageId"]) or not identifier(value["participantId"])
            or type(value["membershipEpoch"]) is not int or not 1 <= value["membershipEpoch"] < 2**53
            or value["recorded"] not in (None, "read", "delivered")):
        raise ValueError()
    return ReceiptAcknowledgement(value["conversationId"], value["messageId"], value["participantId"],
                                  value["membershipEpoch"], value["recorded"])


async def list_page(client, query, options):
    """One conversation.list on the signed connection; the acknowledgement's page as it is."""
    from collections.abc import Mapping
    from datetime import timezone
    import uuid
    from .sdk_raw import _batch
    from .sdk_types import RequestOptions
    if type(options) is not RequestOptions:
        raise SdkError("validation", "not-submitted")
    if (not isinstance(query, Mapping) or not {"filter"} <= set(query) <= {"filter", "cursor", "limit"}
            or not isinstance(query["filter"], Mapping)
            or query.get("cursor") is not None and type(query["cursor"]) is not str
            or query.get("limit") is not None and (type(query["limit"]) is not int or not 0 <= query["limit"] < 2**32)):
        raise SdkError("validation", "not-submitted")
    envelope = {"v": 2, "id": "env_" + uuid.uuid4().hex,
                "ts": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "type": "conversation.list", "payload": {key: value for key, value in query.items() if value is not None}}

    def decode(value):
        ack = _batch(value, captured)[-1].value["payload"]
        details = ack.get("details") if isinstance(ack, Mapping) else None
        page = details.get("page") if isinstance(details, Mapping) else None
        if (not isinstance(page, Mapping) or ack.get("next_cursor") != page.get("next_cursor") or set(page) != {"conversations", "next_cursor"} or type(page["conversations"]) is not tuple
                or len(page["conversations"]) > 100 or any(not isinstance(item, Mapping) for item in page["conversations"])
                or page["next_cursor"] is not None and (type(page["next_cursor"]) is not str or len(page["next_cursor"]) > 2048)):
            raise ValueError()
        return page
    from ._sdk_helper import _encode
    try:
        captured, _ = _encode(envelope, 1024 * 1024)
    except (ValueError, TypeError, UnicodeError, RecursionError):
        raise SdkError("validation", "not-submitted") from None
    return await client._helper.request({"type": "raw_request", "envelope": captured}, options, decode)
