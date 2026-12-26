"""Bounded notification waits. Only an application delivery earns an ACK."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Generic, Self, TypeVar
import uuid

from ._sdk_helper import _SdkHelper
from .sdk_types import Cursor, RequestOptions, SdkCancelledError, SdkError, cancelled

T = TypeVar("T")


@dataclass(frozen=True, repr=False)
class _Reply(Generic[T]):
    value: T | None = None
    acknowledged: Any = None
    ready: bool = False
    cursor: Cursor | None = None
    done: bool = False


class _Reader(Generic[T]):
    def __init__(self, helper: _SdkHelper, options: RequestOptions, prefix: str):
        if type(options) is not RequestOptions:
            raise SdkError("validation", "read-only")
        self._helper = helper
        self._options = options
        self._reader = prefix + uuid.uuid4().hex
        self._acknowledged = None
        self._flight: asyncio.Task[_Reply[T]] | None = None
        self._closing: asyncio.Task[Any] | None = None
        self._busy = False
        self._closed = False
        self._stopped = asyncio.Event()
        self._started = False
        self._detached = False

    def __repr__(self):
        return "<Connect SDK owned reader>"

    def _wait_action(self, ready: bool) -> dict:
        raise NotImplementedError()

    def _close_action(self) -> dict:
        raise NotImplementedError()

    def _decode(self, value: Any) -> _Reply[T]:
        raise NotImplementedError()

    def _decode_close(self, value: Any) -> None:
        raise NotImplementedError()

    def _cancel_action(self) -> dict:
        raise NotImplementedError()

    def _decode_cancel(self, value: Any) -> None:
        raise NotImplementedError()

    def _cancel_wait(self, task: asyncio.Task) -> None:
        """End the helper's parked wait by reader ID. Its reply is a hint only;
        the abandoned original still settles and never advances the cursor."""
        if self._closed or task.done() or self._flight is not task:
            return
        try:
            cancel = self._helper._own(self._helper.request(self._cancel_action(), RequestOptions(2000), self._decode_cancel))
        except SdkError:
            return
        cancel.add_done_callback(lambda done: done.cancelled() or done.exception())

    def _delivered(self, value: T) -> None:
        pass

    async def _wait(self, task: asyncio.Task, expires: float, options: RequestOptions | None, *, closing: bool = False):
        loop = asyncio.get_running_loop()
        wake = []
        if not closing:
            wake.append(loop.create_task(self._stopped.wait()))
        if options is not None and options.signal is not None:
            wake.append(loop.create_task(options.signal.wait_cancelled()))
        try:
            # Only the local wake registrations are disposable. The helper
            # still owns the original read when this caller goes away.
            await asyncio.wait({task, *wake}, timeout=max(0, expires - loop.time()),
                               return_when=asyncio.FIRST_COMPLETED)
            if (not closing and self._closed) or (options is not None and cancelled(options.signal)):
                raise SdkError("cancelled", "read-only")
            if not task.done() or loop.time() >= expires:
                raise SdkError("deadline", "read-only")
            return task.result()
        finally:
            for listener in wake:
                listener.cancel()

    def _request(self, ready: bool, expires: float) -> asyncio.Task[_Reply[T]]:
        remaining = expires - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise SdkError("deadline", "read-only")
        self._started = True
        budget = RequestOptions(max(1, int(remaining * 1000)))
        task = self._helper._own(self._helper.request(self._wait_action(ready), budget, self._decode))
        self._flight = task
        def failed(done):
            if (done.cancelled() or done.exception() is not None) and self._flight is done:
                self._flight = None
        task.add_done_callback(failed)
        return task

    async def _next(self, ready: bool = False, options: RequestOptions | None = None) -> _Reply[T]:
        selected = self._options if options is None else options
        if type(selected) is not RequestOptions:
            raise SdkError("validation", "read-only")
        if self._closed:
            raise StopAsyncIteration()
        if cancelled(selected.signal):
            raise SdkError("cancelled", "read-only")
        if self._busy:
            raise SdkError("conflict", "read-only")
        self._busy = True
        expires = asyncio.get_running_loop().time() + selected.timeout_ms / 1000
        try:
            abandoned = self._flight
            if abandoned is not None:
                # Discard an abandoned result. Only the Rust owner can
                # revalidate its still-unacknowledged front under current authority.
                try:
                    await self._wait(abandoned, expires, selected)
                except SdkError as error:
                    if error.kind not in ("deadline", "cancelled") or not abandoned.done():
                        raise
                if self._flight is abandoned:
                    self._flight = None
            task = self._request(ready, expires)
            try:
                reply = await self._wait(task, expires, selected)
            except SdkError as error:
                if error.kind == "cancelled" and cancelled(selected.signal):
                    self._cancel_wait(task)
                raise
            except asyncio.CancelledError:
                self._cancel_wait(task)
                raise
            if self._closed or cancelled(selected.signal):
                self._cancel_wait(task)
                raise SdkError("cancelled", "read-only")
            if self._flight is task:
                self._flight = None
            if reply.done:
                await self.close()
                raise StopAsyncIteration()
            if ready and reply.ready and reply.value is None:
                return reply
            if not ready and reply.value is not None:
                self._delivered(reply.value)
                self._acknowledged = reply.acknowledged
                return reply
            self._helper._fence("protocol")
            raise SdkError("protocol", "read-only")
        except asyncio.CancelledError:
            raise SdkCancelledError(SdkError("cancelled", "read-only")) from None
        finally:
            self._busy = False

    async def close(self) -> None:
        if self._detached:
            return
        self._closed = True
        self._stopped.set()
        if not self._started:
            self._detached = True
            return
        if self._closing is None:
            def decode(value):
                self._decode_close(value)
                self._detached = True
                self._flight = None
            task = self._helper._own(self._helper.request(self._close_action(), RequestOptions(2000), decode))
            self._closing = task
            def failed(done):
                if (done.cancelled() or done.exception() is not None) and self._closing is done:
                    self._closing = None
            task.add_done_callback(failed)
        try:
            await self._wait(self._closing, asyncio.get_running_loop().time() + 5, None, closing=True)
        except asyncio.CancelledError:
            raise SdkCancelledError(SdkError("cancelled", "read-only")) from None

    async def aclose(self) -> None:
        await self.close()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> T:
        reply = await self._next()
        assert reply.value is not None
        return reply.value

    async def next(self, options: RequestOptions | None = None) -> T:
        reply = await self._next(options=options)
        assert reply.value is not None
        return reply.value

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        await self.close()
