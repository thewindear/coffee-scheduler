import asyncio
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from typing import Any

import httpx

from .client import (
    EmitEvent,
    SchedulerClient,
    Task,
    TaskAckResult,
    TaskNackResult,
    TaskResult,
    lease_lost,
    transient,
)

HandlerResult = EmitEvent | TaskResult | Mapping[str, Any] | None
Handler = Callable[[Task], Awaitable[HandlerResult]]

_ENVELOPE_KEYS = frozenset({"receipt", "emit_event"})


class JobError(Exception):
    def __init__(self, code: str, message: str, *, retryable: bool = True) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


def resolve_result(result: HandlerResult) -> tuple[dict[str, Any] | None, EmitEvent | None]:
    """Split a handler return value into the ACK ``receipt`` and optional ``emit_event``.

    - ``None`` or ``{}``: complete the task without a receipt or event.
    - ``EmitEvent(...)``: complete the task and emit the event.
    - ``{"receipt": {...}, "emit_event": EmitEvent | {...}}``: both (either key optional).
    - Any other mapping: the whole mapping is the receipt; no event is emitted.
    """
    if result is None:
        return None, None
    if isinstance(result, EmitEvent):
        return None, result
    if not isinstance(result, Mapping):
        raise TypeError("Handler must return None, a mapping, or an EmitEvent")
    if "emit_event" in result:
        unknown = set(result) - _ENVELOPE_KEYS
        if unknown:
            raise ValueError(f"Unexpected keys next to emit_event: {sorted(unknown)}")
    elif not (result and set(result) <= _ENVELOPE_KEYS):
        return (dict(result) or None), None
    receipt = result.get("receipt")
    if receipt is not None and not isinstance(receipt, Mapping):
        raise TypeError("receipt must be a mapping")
    emit = result.get("emit_event")
    return (
        None if receipt is None else dict(receipt),
        None if emit is None else EmitEvent.from_value(emit),
    )


def _error_detail(response: httpx.Response) -> str:
    try:
        detail = response.json().get("detail", response.text)
    except ValueError:
        detail = response.text
    return str(detail)[:4096]


class Worker:
    """Pull only into available slots and supervise each handler's lease and deadline."""

    def __init__(
        self,
        client: SchedulerClient,
        queue: str,
        worker_id: str,
        *,
        capacity: int = 1,
        poll_interval: float = 0.5,
        auto_renew: bool = False,
        extend_seconds: int | None = None,
        execution_timeout: float | Callable[[Task], float] | None = None,
    ) -> None:
        if capacity < 1 or poll_interval <= 0:
            raise ValueError("Capacity and polling interval must be positive")
        if extend_seconds is not None and not 1 <= extend_seconds <= 86400:
            raise ValueError("Heartbeat extension must be between 1 and 86400 seconds")
        self.client = client
        self.queue = queue
        self.worker_id = worker_id
        self.capacity = capacity
        self.poll_interval = poll_interval
        self.auto_renew = auto_renew
        self.extend_seconds = extend_seconds
        self.execution_timeout = execution_timeout

    async def _watch_lease(self, task: Task) -> None:
        expires = task.lease_expire_at_ms
        deadline = asyncio.get_running_loop().time() + max(0, (expires - time.time() * 1000) / 1000)
        if not self.auto_renew:
            await asyncio.sleep(max(0, deadline - asyncio.get_running_loop().time()))
            return
        loop = asyncio.get_running_loop()
        while (remaining := deadline - loop.time()) > 0:
            await asyncio.sleep(remaining / 3)
            while loop.time() < deadline:
                try:
                    async with asyncio.timeout_at(deadline):
                        receipt = await self.client.heartbeat(
                            task, self.worker_id, extend_seconds=self.extend_seconds
                        )
                    expires = receipt["lease_expire_at_ms"]
                    deadline = loop.time() + max(0, (expires - time.time() * 1000) / 1000)
                    break
                except TimeoutError:
                    return
                except httpx.HTTPError as exc:
                    if lease_lost(exc):
                        return
                    if not transient(exc):
                        raise
                    await asyncio.sleep(min(0.1, max(0, (deadline - loop.time()) / 3)))

    async def execute(self, task: Task, handler: Handler) -> TaskAckResult | TaskNackResult | None:
        """Run one task. A lost lease cancels the handler and yields no receipt.

        Returning an ``EmitEvent`` (or ``{"emit_event": ...}``) publishes it with the ACK.
        If the scheduler rejects the event (HTTP 422, e.g. ``max_event_depth`` reached),
        the task is NACKed as non-retryable with ``EMIT_EVENT_REJECTED``.
        """
        timeout = (
            self.execution_timeout(task)
            if callable(self.execution_timeout)
            else self.execution_timeout
        )
        Outcome = tuple[dict[str, Any] | None, EmitEvent | None, int, JobError | None]

        async def work() -> Outcome:
            started = time.monotonic()
            try:
                async with asyncio.timeout(timeout):
                    result = await handler(task)
            except TimeoutError:
                return (
                    None,
                    None,
                    None,
                    0,
                    JobError("EXECUTION_TIMEOUT", "Task execution deadline reached"),
                )
            except JobError as exc:
                return None, None, None, 0, exc
            except Exception as exc:
                return None, None, None, 0, JobError("EXECUTION_ERROR", type(exc).__name__)
            duration_ms = int((time.monotonic() - started) * 1000)
            if isinstance(result, TaskResult):
                return None, None, result, duration_ms, None
            try:
                receipt, emit = resolve_result(result)
            except (TypeError, ValueError) as exc:
                return None, None, None, 0, JobError("INVALID_RESULT", str(exc), retryable=False)
            return receipt, emit, None, duration_ms, None

        if task.lease_expire_at_ms <= time.time() * 1000:
            return None
        execution = asyncio.create_task(work())
        watcher = asyncio.create_task(self._watch_lease(task))
        try:
            done, _ = await asyncio.wait({execution, watcher}, return_when=asyncio.FIRST_COMPLETED)
            if watcher in done:
                watcher.result()
                return None
            receipt, emit, task_result, duration_ms, failure = execution.result()
        finally:
            for pending in (execution, watcher):
                if not pending.done():
                    pending.cancel()
            await asyncio.gather(execution, watcher, return_exceptions=True)

        try:
            if failure is None:
                try:
                    if task_result is not None:
                        return await self.client.ack(
                            task,
                            self.worker_id,
                            duration_ms=duration_ms,
                            summary=dict(task_result.summary),
                            artifacts=list(task_result.artifacts),
                            extra=dict(task_result.extra),
                            business_request_id=task_result.business_request_id,
                            suppress_default_event=task_result.suppress_default_event,
                        )
                    return await self.client.ack(
                        task,
                        self.worker_id,
                        duration_ms=duration_ms,
                        receipt=receipt,
                        emit_event=emit,
                    )
                except httpx.HTTPStatusError as exc:
                    if (emit is None and task_result is None) or exc.response.status_code != 422:
                        raise
                    failure = JobError(
                        "EMIT_EVENT_REJECTED", _error_detail(exc.response), retryable=False
                    )
            return await self.client.nack(
                task,
                self.worker_id,
                error_code=failure.code,
                error_message=str(failure),
                retryable=failure.retryable,
            )
        except httpx.HTTPError as exc:
            if lease_lost(exc):
                return None
            raise

    async def _run_graceful(
        self,
        handler: Handler,
        stop_event: asyncio.Event,
        shutdown_timeout: float | None,
    ) -> None:
        if shutdown_timeout is not None and shutdown_timeout < 0:
            raise ValueError("shutdown_timeout must be non-negative")
        running: set[asyncio.Task[Any]] = set()
        try:
            while not stop_event.is_set():
                done_now = {t for t in running if t.done()}
                for t in done_now:
                    t.result()
                running -= done_now
                available = self.capacity - len(running)
                if available:
                    try:
                        jobs = await self.client.pull(
                            self.queue, self.worker_id, batch_size=min(100, available)
                        )
                    except httpx.HTTPError as exc:
                        if not transient(exc):
                            raise
                        jobs = []
                    for task in jobs:
                        running.add(asyncio.create_task(self.execute(task, handler)))
                    if jobs and not stop_event.is_set():
                        continue
                if stop_event.is_set():
                    break
                stop_waiter = asyncio.create_task(stop_event.wait())
                try:
                    wait_targets: set[asyncio.Task[Any]] = {stop_waiter, *running}
                    timeout = self.poll_interval if available else None
                    await asyncio.wait(
                        wait_targets,
                        timeout=timeout,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    if not stop_waiter.done():
                        stop_waiter.cancel()
                    with suppress(asyncio.CancelledError):
                        await stop_waiter
        except BaseException:
            for t in running:
                if not t.done():
                    t.cancel()
            if running:
                await asyncio.gather(*running, return_exceptions=True)
            raise

        done_now = {t for t in running if t.done()}
        for t in done_now:
            t.result()
        running -= done_now
        if not running:
            return
        done, pending = await asyncio.wait(running, timeout=shutdown_timeout)
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        for t in done:
            t.result()

    async def run(
        self,
        handler: Handler,
        *,
        stop_event: asyncio.Event | None = None,
        shutdown_timeout: float | None = None,
    ) -> None:
        """Run until cancelled or ``stop_event`` is set."""
        if stop_event is not None:
            await self._run_graceful(handler, stop_event, shutdown_timeout)
            return
        async with asyncio.TaskGroup() as group:
            running = set()
            while True:
                running = {task for task in running if not task.done()}
                available = self.capacity - len(running)
                if available:
                    try:
                        jobs = await self.client.pull(
                            self.queue, self.worker_id, batch_size=min(100, available)
                        )
                    except httpx.HTTPError as exc:
                        if not transient(exc):
                            raise
                        jobs = []
                    for task in jobs:
                        running.add(group.create_task(self.execute(task, handler)))
                    if jobs:
                        continue
                if running:
                    await asyncio.wait(
                        running,
                        timeout=None if not available else self.poll_interval,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                else:
                    await asyncio.sleep(self.poll_interval)
