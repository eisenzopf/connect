"""Claiming an approved enrollment, before any client exists.

A claim carries no sign-in: the proof signed with the approved key is the
right. One call is one request, made by the one-shot command
`connect sdk-enrollment-claim`; nothing is tried twice.
"""
from __future__ import annotations

import asyncio
import os
import shutil
from typing import Any, Mapping

from ._sdk_helper import _encode, _parse
from ._sdk_validation import _validate
from .sdk_application import _Secret
from .sdk_types import CERTAINTIES, ERROR_KINDS, CanonicalProblem, Json, OperationKey, RequestOptions, Scope, SdkError, identifier

_PROFILE = "connect-sdk-enrollment-claim/1"
_REQUIRED = ("operation_id", "enrollment_id", "identity_id", "device_id", "endpoint_id", "key_id", "transport",
             "challenge", "signature")
_ANSWER = ("enrollment_id", "endpoint_id", "device_id", "key_id", "transport", "credential")


def _object(value: Any, required: tuple[str, ...], optional: tuple[str, ...] = ()) -> bool:
    return type(value) is dict and set(required) <= set(value) <= set(required) | set(optional)


class Enrollment:
    """The server a device enrolls with. `trust` is the path of a PEM root
    certificate, or None for the platform's trust."""
    __slots__ = ("_endpoint", "_trust", "_executable")

    def __init__(self, endpoint: str, trust: str | os.PathLike | None = None, executable: str | os.PathLike = "connect"):
        if type(endpoint) is not str or not endpoint or (trust is not None and not isinstance(trust, (str, os.PathLike))):
            raise SdkError("validation", "not-submitted")
        self._endpoint = endpoint
        self._trust = None if trust is None else os.fspath(trust)
        self._executable = os.fspath(executable)

    def __repr__(self) -> str:
        return "<Enrollment>"

    async def claim(self, enrollment_id: str, input: Mapping[str, Json], options: RequestOptions) -> Json:
        """Claim the credential of an approved enrollment with the signed claim
        body. The answer holds a secret: never log or print it. A credential
        that is not for the claimed enrollment, device and key is thrown away."""
        if (type(options) is not RequestOptions or not identifier(enrollment_id) or not isinstance(input, Mapping)
                or any(type(key) is not str for key in input)):
            raise SdkError("validation", "not-submitted")
        body = {key: value for key, value in input.items()}
        if (not _object(body, _REQUIRED, ("browser_origin",)) or body["enrollment_id"] != enrollment_id
                or not identifier(body["operation_id"])
                or any(type(body[key]) is not str or not body[key] for key in _REQUIRED)):
            raise SdkError("validation", "not-submitted")
        key = OperationKey(body["operation_id"], "enrollment.claim", Scope())
        try:
            _, raw = _encode({"endpoint": self._endpoint, "trust": self._trust, "enrollment_id": enrollment_id,
                              "body": body, "timeout_ms": options.timeout_ms}, 65_536)
        except (ValueError, TypeError, UnicodeError, RecursionError):
            raise SdkError("validation", "not-submitted", key) from None
        if shutil.which(self._executable) is None:
            raise SdkError("configuration", "not-submitted", key)
        try:
            output = await asyncio.get_running_loop().run_in_executor(
                None, lambda: _validate(self._executable, "sdk-enrollment-claim", raw, maximum_output=65_536,
                                        seconds=options.timeout_ms / 1000 + 2))
        except SdkError:
            # The command was started and gave no answer: the claim may have arrived.
            raise SdkError("transport-uncertain", "uncertain", key) from None
        try:
            answer = _parse(output)
            if type(answer) is not dict or answer.get("profile") != _PROFILE or len(answer) != 2:
                raise ValueError()
            if "error" in answer:
                raise self._refusal(answer["error"], key)
            result = answer["result"]
            credential = result.get("credential") if type(result) is dict else None
            # The command does not check whose credential it prints. Keep it
            # only if it is for this enrollment, this device, this key and
            # this claim (its operation id).
            if (not _object(result, _ANSWER, ("browser_origin",)) or type(credential) is not dict
                    or type(credential.get("credential")) is not str or not credential["credential"]
                    or any(result[name] != body[name] for name in ("enrollment_id", "endpoint_id", "device_id", "key_id", "transport"))
                    or credential.get("identity_id") != body["identity_id"]
                    or credential.get("operation_id") != body["operation_id"]
                    or result.get("browser_origin") != body.get("browser_origin")):
                raise ValueError()
            return _Secret(result)
        except SdkError:
            raise
        except (KeyError, ValueError, TypeError, UnicodeError, RecursionError):
            # Nothing of the answer is kept or shown.
            raise SdkError("protocol", "uncertain", key) from None

    @staticmethod
    def _refusal(error: Any, key: OperationKey) -> SdkError:
        if (not _object(error, ("kind", "certainty", "operation", "problem", "observation"))
                or error["kind"] not in ERROR_KINDS or error["certainty"] not in CERTAINTIES
                or error["observation"] is not None
                or error["operation"] not in (None, key._wire())):
            raise ValueError()
        problem = error["problem"]
        if problem is not None and (not _object(problem, ("code", "category", "reason")) or type(problem["code"]) is not int
                                    or problem["code"] < 0 or type(problem["category"]) is not str
                                    or type(problem["reason"]) is not str):
            raise ValueError()
        return SdkError(error["kind"], error["certainty"], key, None if problem is None else CanonicalProblem(**problem))
