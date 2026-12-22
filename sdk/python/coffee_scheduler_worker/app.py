import asyncio
import inspect
import logging
import os
import signal
import socket
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Final

import httpx

from .client import SchedulerClient, Task, TaskAckResult, TaskNackResult
from .worker import Handler, Worker

logger = logging.getLogger(__name__)

_UNSET: Final[Any] = object()


def _default_worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}"


def _validate_non_empty(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def _validate_optional_non_empty(value: str | None, field_name: str) -> str | None:
    if value is None:
        return None
    return _validate_non_empty(value, field_name)


def _validate_queue(queue: str) -> str:
    return _validate_non_empty(queue, "queue")


def _validate_async_handler(handler: Any) -> Handler:
    if inspect.iscoroutinefunction(handler):
        return handler
    if callable(handler) and inspect.iscoroutinefunction(handler.__call__):
        return handler
    raise TypeError("Task handler must be an async def coroutine function")


def _resolve_option(value: Any, fallback: Any) -> Any:
    return fallback if value is _UNSET else value


@dataclass(frozen=True, slots=True)
class _TaskSpec:
    queue: str
    handler: Handler
    worker_id: Any = _UNSET
    capacity: Any = _UNSET
    poll_interval: Any = _UNSET
    auto_renew: Any = _UNSET
    extend_seconds: Any = _UNSET
    execution_timeout: Any = _UNSET


@dataclass(frozen=True, slots=True)
class _EventSpec:
    event_type: str
    business_id: str | None
    step: str | None
    handler: Handler
    worker_id: Any = _UNSET
    capacity: Any = _UNSET
    poll_interval: Any = _UNSET
    auto_renew: Any = _UNSET
    extend_seconds: Any = _UNSET
    execution_timeout: Any = _UNSET

    @property
    def key(self) -> tuple[str | None, str, str | None]:
        return (self.business_id, self.event_type, self.step)


class TaskRouter:
    """Modular collection of queue handler registrations with optional router-level defaults."""

    def __init__(
        self,
        *,
        worker_id: str | Any = _UNSET,
        capacity: int | Any = _UNSET,
        poll_interval: float | Any = _UNSET,
        auto_renew: bool | Any = _UNSET,
        extend_seconds: int | None | Any = _UNSET,
        execution_timeout: float | Callable[[Task], float] | None | Any = _UNSET,
    ) -> None:
        self._defaults = {
            "worker_id": worker_id,
            "capacity": capacity,
            "poll_interval": poll_interval,
            "auto_renew": auto_renew,
            "extend_seconds": extend_seconds,
            "execution_timeout": execution_timeout,
        }
        self._specs: dict[str, _TaskSpec] = {}
        self._event_specs: dict[tuple[str | None, str, str | None], _EventSpec] = {}

    @property
    def routes(self) -> tuple[_TaskSpec, ...]:
        return tuple(self._specs.values())

    @property
    def event_routes(self) -> tuple[_EventSpec, ...]:
        return tuple(self._event_specs.values())

    def add_task(
        self,
        queue: str,
        handler: Handler,
        *,
        worker_id: str | Any = _UNSET,
        capacity: int | Any = _UNSET,
        poll_interval: float | Any = _UNSET,
        auto_renew: bool | Any = _UNSET,
        extend_seconds: int | None | Any = _UNSET,
        execution_timeout: float | Callable[[Task], float] | None | Any = _UNSET,
    ) -> Handler:
        """Register an async task handler for ``queue`` and return it unchanged."""
        queue = _validate_queue(queue)
        validated = _validate_async_handler(handler)
        if queue in self._specs:
            raise ValueError(f"Duplicate handler registration for queue {queue!r}")

        self._specs[queue] = _TaskSpec(
            queue=queue,
            handler=validated,
            worker_id=_resolve_option(worker_id, self._defaults["worker_id"]),
            capacity=_resolve_option(capacity, self._defaults["capacity"]),
            poll_interval=_resolve_option(poll_interval, self._defaults["poll_interval"]),
            auto_renew=_resolve_option(auto_renew, self._defaults["auto_renew"]),
            extend_seconds=_resolve_option(extend_seconds, self._defaults["extend_seconds"]),
            execution_timeout=_resolve_option(
                execution_timeout, self._defaults["execution_timeout"]
            ),
        )
        return handler

    def task(
        self,
        queue: str,
        *,
        worker_id: str | Any = _UNSET,
        capacity: int | Any = _UNSET,
        poll_interval: float | Any = _UNSET,
        auto_renew: bool | Any = _UNSET,
        extend_seconds: int | None | Any = _UNSET,
        execution_timeout: float | Callable[[Task], float] | None | Any = _UNSET,
    ) -> Callable[[Handler], Handler]:
        """Decorator that registers an async handler for ``queue`` and returns it unchanged."""

        def decorator(fn: Handler) -> Handler:
            return self.add_task(
                queue,
                fn,
                worker_id=worker_id,
                capacity=capacity,
                poll_interval=poll_interval,
                auto_renew=auto_renew,
                extend_seconds=extend_seconds,
                execution_timeout=execution_timeout,
            )

        return decorator

    def add_event(
        self,
        event_type: str,
        handler: Handler,
        *,
        business_id: str | None = None,
        step: str | None = None,
        worker_id: str | Any = _UNSET,
        capacity: int | Any = _UNSET,
        poll_interval: float | Any = _UNSET,
        auto_renew: bool | Any = _UNSET,
        extend_seconds: int | None | Any = _UNSET,
        execution_timeout: float | Callable[[Task], float] | None | Any = _UNSET,
    ) -> Handler:
        """Register an async event handler for ``(business_id, event_type, step)`` and return it unchanged."""
        event_type = _validate_non_empty(event_type, "event_type")
        business_id = _validate_optional_non_empty(business_id, "business_id")
        step = _validate_optional_non_empty(step, "step")
        validated = _validate_async_handler(handler)
        key = (business_id, event_type, step)
        if key in self._event_specs:
            raise ValueError(f"Duplicate handler registration for event {key!r}")

        self._event_specs[key] = _EventSpec(
            event_type=event_type,
            business_id=business_id,
            step=step,
            handler=validated,
            worker_id=_resolve_option(worker_id, self._defaults["worker_id"]),
            capacity=_resolve_option(capacity, self._defaults["capacity"]),
            poll_interval=_resolve_option(poll_interval, self._defaults["poll_interval"]),
            auto_renew=_resolve_option(auto_renew, self._defaults["auto_renew"]),
            extend_seconds=_resolve_option(extend_seconds, self._defaults["extend_seconds"]),
            execution_timeout=_resolve_option(
                execution_timeout, self._defaults["execution_timeout"]
            ),
        )
        return handler

    def on_event(
        self,
        event_type: str,
        *,
        business_id: str | None = None,
        step: str | None = None,
        worker_id: str | Any = _UNSET,
        capacity: int | Any = _UNSET,
        poll_interval: float | Any = _UNSET,
        auto_renew: bool | Any = _UNSET,
        extend_seconds: int | None | Any = _UNSET,
        execution_timeout: float | Callable[[Task], float] | None | Any = _UNSET,
    ) -> Callable[[Handler], Handler]:
        """Decorator that registers an async handler for an event subscription and returns it unchanged."""

        def decorator(fn: Handler) -> Handler:
            return self.add_event(
                event_type,
                fn,
                business_id=business_id,
                step=step,
                worker_id=worker_id,
                capacity=capacity,
                poll_interval=poll_interval,
                auto_renew=auto_renew,
                extend_seconds=extend_seconds,
                execution_timeout=execution_timeout,
            )

        return decorator


class WorkerApp:
    """Decorator-driven multi-queue worker runtime built on top of ``Worker``."""

    def __init__(
        self,
        *,
        client: SchedulerClient | None = None,
        base_url: str | None = None,
        token: str | None = None,
        worker_id: str | None = None,
        capacity: int = 1,
        poll_interval: float = 0.5,
        auto_renew: bool = False,
        extend_seconds: int | None = None,
        execution_timeout: float | Callable[[Task], float] | None = None,
        auto_subscribe: bool = True,
    ) -> None:
        if client is None:
            if not base_url or not token:
                raise ValueError("Provide either 'client' or both 'base_url' and 'token'")
            self._client = SchedulerClient(base_url, token)
            self._owns_client = True
        else:
            self._client = client
            self._owns_client = False

        if worker_id is not None and (not isinstance(worker_id, str) or not worker_id.strip()):
            raise ValueError("worker_id must be a non-empty string")
        if capacity < 1 or poll_interval <= 0:
            raise ValueError("Capacity and polling interval must be positive")
        if extend_seconds is not None and not 1 <= extend_seconds <= 86400:
            raise ValueError("Heartbeat extension must be between 1 and 86400 seconds")

        self._worker_id = worker_id if worker_id is not None else _default_worker_id()
        self._auto_subscribe = bool(auto_subscribe)
        self._defaults = {
            "worker_id": self._worker_id,
            "capacity": capacity,
            "poll_interval": poll_interval,
            "auto_renew": auto_renew,
            "extend_seconds": extend_seconds,
            "execution_timeout": execution_timeout,
        }
        self._workers: dict[str, tuple[Worker, Handler]] = {}
        self._event_specs: dict[tuple[str | None, str, str | None], _EventSpec] = {}
        self._resolved_events: dict[tuple[str | None, str, str | None], str] = {}
        self._stop = asyncio.Event()

    @property
    def client(self) -> SchedulerClient:
        return self._client

    @property
    def worker_id(self) -> str:
        return self._worker_id

    @property
    def auto_subscribe(self) -> bool:
        return self._auto_subscribe

    @property
    def queues(self) -> tuple[str, ...]:
        return tuple(self._workers.keys())

    def add_task(
        self,
        queue: str,
        handler: Handler,
        *,
        worker_id: str | Any = _UNSET,
        capacity: int | Any = _UNSET,
        poll_interval: float | Any = _UNSET,
        auto_renew: bool | Any = _UNSET,
        extend_seconds: int | None | Any = _UNSET,
        execution_timeout: float | Callable[[Task], float] | None | Any = _UNSET,
    ) -> Handler:
        """Register an async handler for ``queue`` and return it unchanged."""
        queue = _validate_queue(queue)
        validated = _validate_async_handler(handler)
        if queue in self._workers:
            raise ValueError(f"Duplicate handler registration for queue {queue!r}")

        resolved_worker_id = _resolve_option(worker_id, self._defaults["worker_id"])
        if not isinstance(resolved_worker_id, str) or not resolved_worker_id.strip():
            raise ValueError("worker_id must be a non-empty string")

        worker = Worker(
            self._client,
            queue,
            resolved_worker_id,
            capacity=_resolve_option(capacity, self._defaults["capacity"]),
            poll_interval=_resolve_option(poll_interval, self._defaults["poll_interval"]),
            auto_renew=_resolve_option(auto_renew, self._defaults["auto_renew"]),
            extend_seconds=_resolve_option(extend_seconds, self._defaults["extend_seconds"]),
            execution_timeout=_resolve_option(
                execution_timeout, self._defaults["execution_timeout"]
            ),
        )
        self._workers[queue] = (worker, validated)
        return handler

    def task(
        self,
        queue: str,
        *,
        worker_id: str | Any = _UNSET,
        capacity: int | Any = _UNSET,
        poll_interval: float | Any = _UNSET,
        auto_renew: bool | Any = _UNSET,
        extend_seconds: int | None | Any = _UNSET,
        execution_timeout: float | Callable[[Task], float] | None | Any = _UNSET,
    ) -> Callable[[Handler], Handler]:
        """Decorator that registers an async handler for ``queue`` and returns it unchanged."""

        def decorator(fn: Handler) -> Handler:
            return self.add_task(
                queue,
                fn,
                worker_id=worker_id,
                capacity=capacity,
                poll_interval=poll_interval,
                auto_renew=auto_renew,
                extend_seconds=extend_seconds,
                execution_timeout=execution_timeout,
            )

        return decorator

    def add_event(
        self,
        event_type: str,
        handler: Handler,
        *,
        business_id: str | None = None,
        step: str | None = None,
        worker_id: str | Any = _UNSET,
        capacity: int | Any = _UNSET,
        poll_interval: float | Any = _UNSET,
        auto_renew: bool | Any = _UNSET,
        extend_seconds: int | None | Any = _UNSET,
        execution_timeout: float | Callable[[Task], float] | None | Any = _UNSET,
    ) -> Handler:
        """Register an async event handler resolved against queue-mode subscriptions on startup."""
        event_type = _validate_non_empty(event_type, "event_type")
        business_id = _validate_optional_non_empty(business_id, "business_id")
        step = _validate_optional_non_empty(step, "step")
        validated = _validate_async_handler(handler)
        key = (business_id, event_type, step)
        if key in self._event_specs:
            raise ValueError(f"Duplicate handler registration for event {key!r}")

        resolved_worker_id = _resolve_option(worker_id, self._defaults["worker_id"])
        if not isinstance(resolved_worker_id, str) or not resolved_worker_id.strip():
            raise ValueError("worker_id must be a non-empty string")

        self._event_specs[key] = _EventSpec(
            event_type=event_type,
            business_id=business_id,
            step=step,
            handler=validated,
            worker_id=resolved_worker_id,
            capacity=_resolve_option(capacity, self._defaults["capacity"]),
            poll_interval=_resolve_option(poll_interval, self._defaults["poll_interval"]),
            auto_renew=_resolve_option(auto_renew, self._defaults["auto_renew"]),
            extend_seconds=_resolve_option(extend_seconds, self._defaults["extend_seconds"]),
            execution_timeout=_resolve_option(
                execution_timeout, self._defaults["execution_timeout"]
            ),
        )
        return handler

    def on_event(
        self,
        event_type: str,
        *,
        business_id: str | None = None,
        step: str | None = None,
        worker_id: str | Any = _UNSET,
        capacity: int | Any = _UNSET,
        poll_interval: float | Any = _UNSET,
        auto_renew: bool | Any = _UNSET,
        extend_seconds: int | None | Any = _UNSET,
        execution_timeout: float | Callable[[Task], float] | None | Any = _UNSET,
    ) -> Callable[[Handler], Handler]:
        """Decorator that registers an async handler for an event subscription and returns it unchanged."""

        def decorator(fn: Handler) -> Handler:
            return self.add_event(
                event_type,
                fn,
                business_id=business_id,
                step=step,
                worker_id=worker_id,
                capacity=capacity,
                poll_interval=poll_interval,
                auto_renew=auto_renew,
                extend_seconds=extend_seconds,
                execution_timeout=execution_timeout,
            )

        return decorator

    def include_router(self, router: TaskRouter) -> None:
        """Merge all task and event registrations from ``router`` into this app atomically."""
        specs = router.routes
        event_specs = router.event_routes
        for spec in specs:
            if spec.queue in self._workers:
                raise ValueError(f"Duplicate handler registration for queue {spec.queue!r}")
        for event_spec in event_specs:
            if event_spec.key in self._event_specs:
                raise ValueError(f"Duplicate handler registration for event {event_spec.key!r}")
        for spec in specs:
            self.add_task(
                spec.queue,
                spec.handler,
                worker_id=spec.worker_id,
                capacity=spec.capacity,
                poll_interval=spec.poll_interval,
                auto_renew=spec.auto_renew,
                extend_seconds=spec.extend_seconds,
                execution_timeout=spec.execution_timeout,
            )
        for event_spec in event_specs:
            self.add_event(
                event_spec.event_type,
                event_spec.handler,
                business_id=event_spec.business_id,
                step=event_spec.step,
                worker_id=event_spec.worker_id,
                capacity=event_spec.capacity,
                poll_interval=event_spec.poll_interval,
                auto_renew=event_spec.auto_renew,
                extend_seconds=event_spec.extend_seconds,
                execution_timeout=event_spec.execution_timeout,
            )

    async def resolve_event_subscriptions(
        self,
    ) -> dict[tuple[str | None, str, str | None], str]:
        """Resolve registered event handlers to their server-assigned target queues."""
        pending_keys = [key for key in self._event_specs if key not in self._resolved_events]
        if not pending_keys:
            return dict(self._resolved_events)

        resp = await self._client.get_queue_subscriptions()
        if resp is None:
            raise RuntimeError("Unexpected 304 response while resolving event subscriptions")

        available = [
            f"(business_id={s.business_id!r}, event_type={s.event_type!r}, step={s.step!r}, queue={s.queue!r})"
            for s in resp.subscriptions
        ]
        available_text = ", ".join(available) if available else "<none>"

        pending_bindings: list[tuple[tuple[str | None, str, str | None], _EventSpec, Any]] = []
        for key in pending_keys:
            spec = self._event_specs[key]
            req_biz, event_type, req_step = key
            effective_biz = req_biz if req_biz is not None else resp.business_id
            matches = [
                sub
                for sub in resp.subscriptions
                if sub.event_type == event_type
                and (effective_biz is None or sub.business_id == effective_biz)
                and (req_step is None or sub.step == req_step)
            ]
            if not matches:
                if not self._auto_subscribe:
                    raise RuntimeError(
                        f"No queue subscription found for service {resp.service_name!r} matching "
                        f"(business_id={effective_biz!r}, event_type={event_type!r}, step={req_step!r}); "
                        f"available subscriptions: {available_text}"
                    )
                try:
                    ensured = await self._client.ensure_queue_subscription(
                        event_type,
                        business_id=effective_biz,
                        step=req_step,
                    )
                except httpx.HTTPStatusError as exc:
                    status_code = exc.response.status_code
                    if status_code in (400, 403, 404, 409):
                        try:
                            detail = exc.response.json().get("detail", exc.response.text)
                        except ValueError:
                            detail = exc.response.text
                        raise RuntimeError(
                            f"Failed to auto-subscribe service {resp.service_name!r} to "
                            f"(business_id={effective_biz!r}, event_type={event_type!r}, step={req_step!r}) "
                            f"[HTTP {status_code}]: {detail}"
                        ) from exc
                    raise
                if ensured.created:
                    logger.info(
                        "Auto-subscribed service %s to (%s, %s, step=%s) -> queue %r",
                        ensured.recipient_service,
                        ensured.business_id,
                        ensured.event_type,
                        ensured.step,
                        ensured.queue,
                    )
                matches = [ensured]
            if len(matches) > 1:
                candidates = ", ".join(
                    f"(business_id={m.business_id!r}, step={m.step!r}, queue={m.queue!r})"
                    for m in matches
                )
                raise RuntimeError(
                    f"Ambiguous queue subscription for service {resp.service_name!r} matching "
                    f"(business_id={effective_biz!r}, event_type={event_type!r}, step={req_step!r}); "
                    f"candidates: {candidates}. Specify business_id and/or step to disambiguate."
                )
            pending_bindings.append((key, spec, matches[0]))

        seen_queues: dict[str, tuple[str | None, str, str | None]] = {}
        for key, _, match in pending_bindings:
            if match.queue in self._workers:
                raise ValueError(
                    f"Event {key!r} resolved to queue {match.queue!r}, which is already registered"
                )
            if match.queue in seen_queues:
                raise ValueError(
                    f"Event {key!r} and event {seen_queues[match.queue]!r} both resolved to queue {match.queue!r}"
                )
            seen_queues[match.queue] = key

        for key, spec, match in pending_bindings:
            if not match.enabled:
                logger.warning(
                    "Event subscription for (%s, %s, step=%s) -> queue %r is disabled; "
                    "continuing to drain dispatched tasks",
                    match.business_id,
                    match.event_type,
                    match.step,
                    match.queue,
                )
            self.add_task(
                match.queue,
                spec.handler,
                worker_id=spec.worker_id,
                capacity=spec.capacity,
                poll_interval=spec.poll_interval,
                auto_renew=spec.auto_renew,
                extend_seconds=spec.extend_seconds,
                execution_timeout=spec.execution_timeout,
            )
            self._resolved_events[key] = match.queue

        return dict(self._resolved_events)

    def stop(self) -> None:
        """Signal all running queue loops to stop pulling new tasks and drain in-flight work."""
        self._stop.set()

    async def aclose(self) -> None:
        """Close the underlying ``SchedulerClient`` if owned by this ``WorkerApp``."""
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> "WorkerApp":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.aclose()

    async def run_once(self, queue: str) -> TaskAckResult | TaskNackResult | None:
        """Pull at most one task from ``queue`` and execute it once."""
        if queue not in self._workers:
            raise KeyError(f"No handler registered for queue {queue!r}")
        worker, handler = self._workers[queue]
        tasks = await self._client.pull(queue, worker.worker_id, batch_size=1)
        if not tasks:
            return None
        return await worker.execute(tasks[0], handler)

    async def run_once_event(
        self,
        event_type: str,
        *,
        business_id: str | None = None,
        step: str | None = None,
    ) -> TaskAckResult | TaskNackResult | None:
        """Resolve (if needed) and pull at most one task for the registered event handler."""
        key = (
            _validate_optional_non_empty(business_id, "business_id"),
            _validate_non_empty(event_type, "event_type"),
            _validate_optional_non_empty(step, "step"),
        )
        if key not in self._event_specs:
            raise KeyError(f"No event handler registered for {key!r}")
        if key not in self._resolved_events:
            await self.resolve_event_subscriptions()
        return await self.run_once(self._resolved_events[key])

    async def run(
        self,
        *,
        install_signal_handlers: bool = True,
        shutdown_timeout: float | None = 30.0,
    ) -> None:
        """Run all registered queue and event workers concurrently until stopped or failed."""
        if not self._workers and not self._event_specs:
            raise RuntimeError(
                "No task handlers or event handlers registered; use @app.task(...) or @app.on_event(...) before calling run()"
            )
        if shutdown_timeout is not None and shutdown_timeout < 0:
            raise ValueError("shutdown_timeout must be non-negative")

        self._stop.clear()
        loop = asyncio.get_running_loop()
        installed: list[signal.Signals] = []
        tasks: list[asyncio.Task[None]] = []
        try:
            if self._event_specs:
                await self.resolve_event_subscriptions()

            if install_signal_handlers:
                for sig in (signal.SIGINT, signal.SIGTERM):
                    with suppress(NotImplementedError):
                        loop.add_signal_handler(sig, self.stop)
                        installed.append(sig)

            tasks = [
                asyncio.create_task(
                    worker.run(handler, stop_event=self._stop, shutdown_timeout=shutdown_timeout),
                    name=f"sdk-worker-{queue}",
                )
                for queue, (worker, handler) in self._workers.items()
            ]
            pending = set(tasks)
            while pending:
                done, pending = await asyncio.wait(
                    pending, return_when=asyncio.FIRST_EXCEPTION
                )
                for task in done:
                    exc = task.exception()
                    if exc is not None:
                        self._stop.set()
                        for other in pending:
                            other.cancel()
                        if pending:
                            await asyncio.gather(*pending, return_exceptions=True)
                        raise exc
        except asyncio.CancelledError:
            self._stop.set()
            for task in tasks:
                if not task.done():
                    task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            raise
        finally:
            for sig in installed:
                with suppress(NotImplementedError):
                    loop.remove_signal_handler(sig)
            await self.aclose()
