import asyncio
import inspect
import os
import signal
import socket
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Final

from .client import SchedulerClient, Task, TaskAckResult, TaskNackResult
from .worker import Handler, Worker

_UNSET: Final[Any] = object()


def _default_worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}"


def _validate_queue(queue: str) -> str:
    if not isinstance(queue, str) or not queue.strip():
        raise ValueError("queue must be a non-empty string")
    return queue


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

    @property
    def routes(self) -> tuple[_TaskSpec, ...]:
        return tuple(self._specs.values())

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
        self._defaults = {
            "worker_id": self._worker_id,
            "capacity": capacity,
            "poll_interval": poll_interval,
            "auto_renew": auto_renew,
            "extend_seconds": extend_seconds,
            "execution_timeout": execution_timeout,
        }
        self._workers: dict[str, tuple[Worker, Handler]] = {}
        self._stop = asyncio.Event()

    @property
    def client(self) -> SchedulerClient:
        return self._client

    @property
    def worker_id(self) -> str:
        return self._worker_id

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

    def include_router(self, router: TaskRouter) -> None:
        """Merge all task registrations from ``router`` into this app atomically."""
        specs = router.routes
        for spec in specs:
            if spec.queue in self._workers:
                raise ValueError(f"Duplicate handler registration for queue {spec.queue!r}")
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

    async def run(
        self,
        *,
        install_signal_handlers: bool = True,
        shutdown_timeout: float | None = 30.0,
    ) -> None:
        """Run all registered queue workers concurrently until stopped or failed."""
        if not self._workers:
            raise RuntimeError("No task handlers registered; use @app.task(...) before calling run()")
        if shutdown_timeout is not None and shutdown_timeout < 0:
            raise ValueError("shutdown_timeout must be non-negative")

        self._stop.clear()
        loop = asyncio.get_running_loop()
        installed: list[signal.Signals] = []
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
        try:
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
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        finally:
            for sig in installed:
                with suppress(NotImplementedError):
                    loop.remove_signal_handler(sig)
            await self.aclose()
