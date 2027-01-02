"""One owned original SDK process, bounded FIFO and absolute caller deadlines.

Internal transport only; the typed facade supplies intent and result decoders.
No automatic reconnect, credential reload, mutation replay or alternate journal.
"""
from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
import math
import os
import sys
from typing import Any, Callable, Coroutine, Generic, TypeVar
import uuid

from .sdk_types import (CERTAINTIES, ERROR_KINDS, CanonicalProblem, OperationKey,
                        RequestOptions, SdkError, SdkCancelledError, cancelled)

T = TypeVar("T")

# The profile 4 reader action tags are fixed. Each wait yields a single
# observation, failure or deadline. Controls remain strictly FIFO.
_WAITS = frozenset(("events_poll", "incoming_poll"))
# A cancel ends one parked wait by its reader ID without closing the reader.
_READERS = _WAITS | {"events_close", "incoming_close", "events_cancel", "incoming_cancel"}
# Local expiry abandons the result. Allow the helper to return its own
# deadline frame before declaring the entire child unresponsive.
_REPLY_GRACE = 5.0


def _pairs(values):
    result = {}
    for key, value in values:
        if key in result:
            raise ValueError()
        result[key] = value
    return result


def _normal(value, depth=0, *, maximum_depth=32, maximum_nodes=100_000, maximum_bytes=65_536):
    budget = [maximum_nodes, maximum_bytes]

    def charge(amount):
        if budget[1] is not None:
            budget[1] -= amount
            if budget[1] < 0:
                raise ValueError()

    def visit(item, level):
        budget[0] -= 1
        if budget[0] < 0 or level > maximum_depth:
            raise ValueError()
        if item is None or type(item) is bool:
            charge(4 if item is None or item is True else 5)
            result = item
        elif type(item) is int:
            if not -(2**63) <= item < 2**64:
                raise ValueError()
            charge(len(str(item)))
            result = item
        elif type(item) is float:
            if not math.isfinite(item):
                raise ValueError()
            charge(len(json.dumps(item, allow_nan=False)))
            result = item
        elif type(item) is str:
            charge(len(item.encode("utf-8")) + 2)
            result = item
        elif isinstance(item, Mapping):
            charge(2 + max(0, len(item) - 1) + len(item))
            result = {}
            for key, child in item.items():
                if type(key) is not str:
                    raise ValueError()
                visit(key, level + 1)
                result[key] = visit(child, level + 1)
        elif isinstance(item, Sequence) and not isinstance(item, (bytes, bytearray)):
            charge(2 + max(0, len(item) - 1))
            result = [visit(child, level + 1) for child in item]
        else:
            raise ValueError()
        return result

    return visit(value, depth)


def _encode(value, limit, large=False):
    value = _normal(value, maximum_depth=40 if large else 32,
                    maximum_nodes=1_100_000 if large else 100_000,
                    maximum_bytes=limit)
    raw = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
    if len(raw) > limit:
        raise ValueError()
    return value, raw


def _application_key(value, action):
    from .sdk_types import Scope
    if (not _object(value, ("operationId", "command", "scope"))
            or not _object(value["scope"], ("conversationId", "sessionId", "connectionId"))
            or value["scope"]["connectionId"] is not None):
        raise ValueError()
    if action["type"] in ("application_route", "administration_http"):
        # A change on a named route: the id is the caller's, the scope is the
        # body's. Only a record change names a Session, the one of its body.
        body = action.get("body") or {}
        if (value["operationId"] != action["mutation"]["operation_id"]
                or value["scope"]["conversationId"] not in (None, body.get("conversation_id"))
                or value["scope"]["sessionId"] not in (None, body.get("session_id"))
                or value["scope"]["sessionId"] is not None and value["scope"]["conversationId"] is None):
            raise ValueError()
        try:
            return OperationKey(value["operationId"], value["command"],
                                Scope(value["scope"]["conversationId"], value["scope"]["sessionId"]))
        except SdkError:
            raise ValueError() from None
    if value["scope"]["sessionId"] is not None:
        raise ValueError()
    body = action["operation"] if action["type"] == "application" else action
    inner = body.get("request") if type(body.get("request")) is dict else {}
    command = inner.get("command") if type(inner.get("command")) is dict else {}
    definition = command.get("definition") if type(command.get("definition")) is dict else {}
    sent = body.get("request_id", inner.get("operation_id", command.get("request_id")))
    room = body.get("conversation_id", inner.get("conversation_id", command.get("conversation_id", definition.get("conversation_id"))))
    if sent is None or value["operationId"] != sent or value["scope"]["conversationId"] not in (None, room):
        raise ValueError()
    try:
        return OperationKey(value["operationId"], value["command"], Scope(value["scope"]["conversationId"]))
    except SdkError:
        raise ValueError() from None


def _load(raw, maximum_bytes):
    if len(raw) > maximum_bytes:
        raise ValueError()
    return json.loads(raw.decode("utf-8", errors="strict"), object_pairs_hook=_pairs,
                      parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))


def _parse(raw, large=False, *, maximum_bytes=2 * 1024 * 1024):
    return _normal(_load(raw, maximum_bytes), maximum_depth=40 if large else 32,
                   maximum_nodes=1_100_000 if large else 100_000,
                   maximum_bytes=None)


def _object(value, fields):
    return type(value) is dict and set(value) == set(fields)


@dataclass(eq=False, repr=False)
class _Job(Generic[T]):
    id: str
    action: dict
    options: RequestOptions
    deadline: float
    decode: Callable[[Any], T]
    key: OperationKey | None
    mutation: bool
    future: asyncio.Future[T]
    sent: bool = False
    operation_wait: bool = False
    observe_error: Callable[[dict], None] | None = None
    timer: asyncio.TimerHandle | None = None
    watcher: asyncio.Task | None = None


class _SdkHelper:
    def __init__(self, config: str | os.PathLike, executable: str | os.PathLike = "connect", *, administrative=False, http=False):
        try:
            self._config, self._executable = os.fspath(config), os.fspath(executable)
            if any(type(value) is not str or not value or len(value) > 4096 or "\0" in value for value in (self._config, self._executable)):
                raise ValueError()
        except (ValueError, TypeError):
            raise SdkError("configuration", "not-submitted") from None
        if administrative and http:
            raise SdkError("configuration", "not-submitted")
        self._profile = "connect-sdk-http-control/1" if http else "connect-sdk-administration/2" if administrative else "connect-sdk-helper/4"
        self._command = "sdk-admin-stdio" if administrative else "sdk-stdio"
        self._administrative = administrative
        self._http = http
        self._loop: asyncio.AbstractEventLoop | None = None
        self._queue: deque[_Job[Any]] = deque()
        self._active = None
        self._readers: dict[str, _Job[Any]] = {}
        self._worker = None
        self._spawn = None
        self._process = None
        self._tasks: set[asyncio.Task[Any]] = set()
        self._closed = False
        self._terminating = False
        self._termination = None
        self._force_killed = False
        self._joined = False

    def __repr__(self):
        return "<Connect SDK owned helper>"

    def _task(self, coroutine):
        task = self._loop.create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        task.add_done_callback(lambda done: done.exception() if not done.cancelled() else None)
        return task

    def _own(self, coroutine: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        """Keep a reader's bounded RPC owned when its local waiter is cancelled."""
        loop = asyncio.get_running_loop()
        if self._closed or self._loop is not None and self._loop is not loop:
            coroutine.close()
            raise SdkError("configuration", "read-only")
        self._loop = loop
        return self._task(coroutine)

    def _error(self, job, kind):
        return SdkError(kind, "uncertain" if job.mutation and job.sent else "not-submitted" if job.mutation else "read-only", job.key)

    def _release(self, job):
        if job.timer:
            job.timer.cancel()
        if job.watcher:
            job.watcher.cancel()

    def _cancel(self, job, kind):
        if job.future.done():
            return
        if job.sent:
            if job.operation_wait:
                # A dropped observer cannot cancel its durable operation or
                # interrupt another command. Correlate and discard the reply.
                self._release(job)
                job.future.set_exception(self._error(job, kind))
                job.timer = self._loop.call_at(job.deadline + _REPLY_GRACE, self._fence, "deadline")
            else:
                self._fence(kind)
        else:
            if job is self._active:
                self._active = None
            elif self._readers.pop(job.id, None) is None:
                self._queue.remove(job)
            self._release(job)
            job.future.set_exception(self._error(job, kind))

    async def _watch(self, job):
        await job.options.signal.wait_cancelled()
        self._cancel(job, "cancelled")

    async def _wait_future(self, future):
        # asyncio.wait leaves the original future owned on caller cancellation,
        # without creating a shield proxy that logs an expected inner refusal.
        await asyncio.wait({future}, return_when=asyncio.FIRST_COMPLETED)
        return future.result()

    async def request(self, action: dict, options: RequestOptions, decode: Callable[[Any], T],
                      key: OperationKey | None = None, mutation=False,
                      observe_error: Callable[[dict], None] | None = None) -> T:
        loop = asyncio.get_running_loop()
        started = loop.time()
        fail = lambda kind: SdkError(kind, "not-submitted" if mutation else "read-only", key)
        try:
            if type(options) is not RequestOptions or type(action) is not dict or type(action.get("type")) is not str:
                raise ValueError()
            raw_action = action["type"] == "raw_request"
            # File bytes travel as base64 on this line only: 1 MiB of raw data.
            file_bytes = (action["type"] == "application_bytes" or action["type"] == "application"
                          and type(action.get("operation")) is dict
                          and action["operation"].get("op") in ("artifact_append", "artifact_link_append")
                          ) and not (self._http or self._administrative)
            captured, _ = _encode(action, 128 * 1024 if self._http else 1024 * 1024 + 1024 if raw_action else 2 * 1024 * 1024 - 1024 if file_bytes else 65_536 + 1024 if self._administrative else 63 * 1024, raw_action or self._administrative or self._http)
        except (ValueError, TypeError, UnicodeError, RecursionError):
            raise fail("validation") from None
        if cancelled(options.signal):
            raise fail("cancelled")
        if self._closed:
            raise fail("configuration")
        if self._loop is not None and loop is not self._loop:
            raise fail("configuration")
        self._loop = loop
        deadline = started + options.timeout_ms / 1000
        if loop.time() >= deadline:
            raise fail("deadline")
        participant_read = not (self._http or self._administrative or mutation)
        operation_wait = (participant_read and captured["type"] == "operation"
                          and type(captured.get("action")) is dict
                          and captured["action"].get("type") in ("wait", "wait_until_ready"))
        reader = operation_wait or participant_read and captured["type"] in _READERS
        if (len(self._queue) + int(self._active is not None) + len(self._readers) >= 16
                or (operation_wait or captured["type"] in _WAITS) and len(self._readers) >= 15):
            raise fail("application")
        future = loop.create_future()
        future.add_done_callback(lambda done: done.exception() if not done.cancelled() else None)
        job = _Job("sdk_" + uuid.uuid4().hex, captured, options, deadline,
                   decode, key, mutation, future, operation_wait=operation_wait, observe_error=observe_error)
        grace = _REPLY_GRACE if reader and captured["type"] in _WAITS else 0
        job.timer = loop.call_at(job.deadline + grace, self._cancel, job, "deadline")
        if options.signal is not None:
            job.watcher = self._task(self._watch(job))
        if reader:
            self._readers[job.id] = job
            self._task(self._dispatch(job))
        else:
            self._queue.append(job)
            if self._worker is None or self._worker.done():
                self._worker = self._task(self._run())
        try:
            return await self._wait_future(future)
        except asyncio.CancelledError:
            self._cancel(job, "cancelled")
            raise SdkCancelledError(self._error(job, "cancelled")) from None

    async def _start(self):
        try:
            arguments = [self._executable, self._command, "--config", self._config]
            if self._http:
                arguments = [sys.executable, "-m", "connect_sdk._sdk_http_worker"]
            self._process = await asyncio.create_subprocess_exec(
                *arguments,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE, limit=2 * 1024 * 1024 + (1024 if self._http else 0) + 1)
        except OSError:
            self._fence("configuration")
            return
        self._task(self._read())
        self._task(self._stderr())
        self._task(self._exit())
        if self._closed:
            self._terminate()

    async def _run(self):
        try:
            while self._queue and not self._closed:
                job = self._queue.popleft()
                if job.future.done():
                    continue
                self._active = job
                await self._dispatch(job)
                if not job.future.done():
                    try:
                        await self._wait_future(job.future)
                    except SdkError:
                        pass
        finally:
            self._worker = None

    async def _dispatch(self, job):
        if self._closed or job.future.done():
            return
        if self._spawn is None:
            self._spawn = self._task(self._start())
        await asyncio.shield(self._spawn)
        if self._closed or job.future.done():
            return
        remaining = int((job.deadline - self._loop.time()) * 1000)
        if remaining < 1 or cancelled(job.options.signal):
            self._cancel(job, "cancelled" if cancelled(job.options.signal) else "deadline")
            return
        try:
            raw_action = job.action["type"] == "raw_request" or (
                job.action["type"] == "application_bytes" or job.action["type"] == "application"
                and type(job.action.get("operation")) is dict
                and job.action["operation"].get("op") in ("artifact_append", "artifact_link_append")
            ) and not (self._http or self._administrative)
            _, line = _encode({"profile": self._profile, "id": job.id,
                              "request": {"timeout_ms": remaining, "action": job.action}},
                              2 * 1024 * 1024 if raw_action else 128 * 1024 if self._administrative or self._http else 65_536,
                              raw_action or self._administrative or self._http)
            # A whole frame is written before yielding. Only the response
            # waiter is concurrent with other reader and control exchanges.
            job.sent = True
            self._process.stdin.write(line + b"\n")
            await self._process.stdin.drain()
        except (OSError, ConnectionError):
            self._fence("transport-uncertain")
        except (ValueError, TypeError, UnicodeError, RecursionError):
            self._fence("protocol")

    def _response(self, value, job):
        if not _object(value, ("profile","id","phase","result")) or value["profile"] != self._profile or value["id"] != job.id or type(value["phase"]) is not str or value["phase"] not in ("startup","request"):
            raise ValueError()
        result = value["result"]
        if type(result) is not dict or len(result) != 1 or not set(result) <= {"Ok","Err"}:
            raise ValueError()
        if "Ok" in result:
            if value["phase"] != "request":
                raise ValueError()
            if job.operation_wait and job.future.done():
                return None, None
            return job.decode(result["Ok"]), None
        error = result["Err"]
        if not _object(error, ("kind","certainty","operation","problem","observation")) or type(error["kind"]) is not str or error["kind"] not in ERROR_KINDS or type(error["certainty"]) is not str or error["certainty"] not in CERTAINTIES:
            raise ValueError()
        named = None
        if job.key is None and job.mutation and job.action["type"] in ("application", "application_bytes", "application_route", "administration_http") and error["operation"] is not None:
            # The Rust owner names a refused change of the application endpoint
            # from the request itself: its id, the operation's name, its conversation.
            named = _application_key(error["operation"], job.action)
        elif error["operation"] is not None and error["operation"] != (job.key._wire() if job.key else None):
            raise ValueError()
        problem = error["problem"]
        if problem is not None and (not _object(problem,("code","category","reason")) or type(problem["code"]) is not int or problem["code"] < 0 or type(problem["category"]) is not str or type(problem["reason"]) is not str):
            raise ValueError()
        startup = value["phase"] == "startup"
        if startup and (error["operation"] is not None or problem is not None or error["observation"] is not None or error["certainty"] not in ("not-submitted","read-only")):
            raise ValueError()
        # Rust retains the terminal snapshot or the completed observation whose
        # result could not be projected. Never bind a late reply to a live handle.
        snapshot = error["observation"]
        terminal = error["certainty"] == "recorded" and error["kind"] in ("application", "cancelled")
        if snapshot is not None:
            if (job.observe_error is None or job.key is None or error["operation"] is None
                    or problem is not None or type(snapshot) is not dict or snapshot.get("key") != error["operation"]):
                raise ValueError()
            if terminal:
                if snapshot.get("state") != ("failed" if error["kind"] == "application" else "cancelled"):
                    raise ValueError()
            elif (snapshot.get("state") != "completed" or job.action["action"]["type"] != "wait"
                  or error["certainty"] not in ("read-only", "uncertain")
                  or error["kind"] not in ("protocol", "receipt-unavailable", "validation")):
                raise ValueError()
            if job.future.done():
                return None, None
            job.observe_error(snapshot)
        elif terminal and job.observe_error is not None:
            raise ValueError()
        certainty = ("not-submitted" if job.mutation else "read-only") if startup else error["certainty"]
        return None, SdkError(error["kind"], certainty, named or job.key,
                              CanonicalProblem(**problem) if problem is not None else None, error["observation"])

    async def _read(self):
        usual = 2 * 1024 * 1024 + (1024 if self._http else 0)
        try:
            pending = bytearray()
            while chunk := await self._process.stdout.read(65_536):
                pending.extend(chunk)
                # A downloaded record may be 16 MiB; the helper bounds the
                # answer line of that one verb at 24 MiB. Every other line: 2 MiB.
                waiting = list(self._readers.values()) + ([self._active] if self._active is not None else [])
                record = any(job.action["type"] == "record_download" for job in waiting)
                maximum = 24 * 1024 * 1024 if record and not (self._http or self._administrative) else usual
                if b"\n" not in chunk:
                    if len(pending) > maximum or not self._readers and self._active is None:
                        raise ValueError()
                    continue
                lines = pending.split(b"\n")
                pending = lines.pop()
                sent = sum(job.sent for job in self._readers.values()) + int(self._active is not None and self._active.sent)
                if len(pending) > maximum or len(lines) + bool(pending) > sent:
                    raise ValueError()
                for raw in lines:
                    if self._closed:
                        return
                    self._receive(raw, maximum)
            if pending:
                raise ValueError()
        except (OSError, ConnectionError):
            self._fence("transport-uncertain")
        except Exception:
            self._fence("protocol")
        finally:
            self._fence("transport-uncertain")

    def _receive(self, raw, maximum):
        # Identify the exchange before applying its own strict limits.
        # Never route a late or duplicate frame to a new request.
        value = _load(raw, maximum)
        identifier = value.get("id") if type(value) is dict else None
        job = self._readers.get(identifier, self._active)
        if job is None or not job.sent or job.id != identifier:
            raise ValueError()
        large = self._administrative or self._http or job.action["type"] in ("raw_request", "events_poll")
        value = _normal(value, maximum_depth=40 if large else 32,
                        maximum_nodes=1_100_000 if large else 100_000, maximum_bytes=None)
        wait = job.operation_wait or job.id in self._readers and job.action["type"] in _WAITS
        if job.operation_wait and self._loop.time() >= job.deadline:
            self._cancel(job, "deadline")
        if not wait and self._loop.time() >= job.deadline:
            self._fence("deadline")
            return
        result, error = self._response(value, job)
        if not wait and self._loop.time() >= job.deadline:
            self._fence("deadline")
            return
        if job is self._active:
            self._active = None
        else:
            del self._readers[job.id]
        self._release(job)
        if job.future.done():
            return
        if job.operation_wait and self._loop.time() >= job.deadline:
            job.future.set_exception(self._error(job, "deadline"))
            return
        if error is not None:
            job.future.set_exception(error)
            if error.kind in ("protocol","transport-uncertain","cleanup-incomplete") and not (error.kind == "protocol" and job.action["type"] == "events_poll" and value["phase"] == "request"):
                self._fence(error.kind)
                return
        else:
            job.future.set_result(result)

    async def _stderr(self):
        while await self._process.stderr.read(65_536):
            pass

    async def _exit(self):
        await self._process.wait()
        self._joined = True
        if self._termination is not None:
            self._termination.cancel()
        self._fence("transport-uncertain")

    def _fence(self, kind):
        self._closed = True
        jobs = ([self._active] if self._active is not None else []) + list(self._queue) + list(self._readers.values())
        self._readers.clear()
        self._active = None
        self._queue.clear()
        for job in jobs:
            self._release(job)
            if not job.future.done():
                job.future.set_exception(self._error(job, kind))
        self._terminate()

    def _terminate(self, force=False):
        process = self._process
        if process is None or process.returncode is not None:
            return
        try:
            if force:
                self._force_killed = True
                process.kill()
            elif not self._terminating:
                self._terminating = True
                process.stdin.close()
                process.terminate()
                self._termination = self._task(self._fallback())
        except ProcessLookupError:
            pass

    async def _fallback(self):
        await asyncio.sleep(5)
        self._terminate(True)

    async def close(self, options: RequestOptions):
        if type(options) is not RequestOptions:
            raise SdkError("validation","read-only")
        if self._loop is not None and self._loop is not asyncio.get_running_loop():
            raise SdkError("configuration","read-only")
        self._fence("cancelled")
        if self._loop is None:
            return
        deadline = self._loop.time() + options.timeout_ms / 1000
        wake = asyncio.create_task(options.signal.wait_cancelled()) if options.signal else None
        try:
            while self._tasks:
                # A task can finish before its scheduled discard callback runs.
                # Complete ownership transfer synchronously at this boundary.
                self._tasks.difference_update({task for task in self._tasks if task.done()})
                if not self._tasks:
                    break
                pending = self._tasks.copy()
                remaining = deadline - self._loop.time()
                if remaining <= 0 or cancelled(options.signal):
                    self._terminate(True)
                    raise SdkError("cleanup-incomplete","read-only")
                if wake:
                    pending.add(wake)
                await asyncio.wait(pending, timeout=remaining, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            self._terminate(True)
            raise SdkCancelledError(SdkError("cleanup-incomplete", "read-only")) from None
        finally:
            if wake:
                wake.cancel()
        if self._force_killed:
            raise SdkError("cleanup-incomplete","read-only")
