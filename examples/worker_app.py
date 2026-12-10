"""Multi-queue decorator-driven worker example using WorkerApp and TaskRouter."""

import argparse
import asyncio
import json
import os
from dataclasses import asdict

from coffee_scheduler_worker import EmitEvent, Task, TaskRouter, WorkerApp

router = TaskRouter(auto_renew=True, execution_timeout=30)


@router.task("documents.inspect", capacity=4)
async def inspect_document(task: Task) -> EmitEvent:
    pages = task.payload.get("pages", [])
    return EmitEvent(
        "document.inspected",
        summary={"title": task.payload.get("title"), "page_count": len(pages)},
    )


@router.task("documents.archive", capacity=2, execution_timeout=60)
async def archive_document(task: Task) -> dict[str, object]:
    summary = task.payload.get("summary", {})
    return {"archived_title": summary.get("title")}


def build_app() -> WorkerApp:
    app = WorkerApp(
        base_url=os.environ.get("SCHEDULER_URL", "http://127.0.0.1:8000"),
        token=os.environ["SCHEDULER_TOKEN"],
        worker_id=os.environ.get("WORKER_ID"),
    )
    app.include_router(router)

    @app.task("documents.notify", capacity=1)
    async def notify_document(task: Task) -> dict[str, bool]:
        print(f"Notifying for task={task.task_id} trace={task.trace_id}")
        return {"notified": True}

    return app


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once-queue", help="Pull and execute at most one task from this queue")
    args = parser.parse_args()

    app = build_app()
    if args.once_queue:
        async with app:
            result = await app.run_once(args.once_queue)
            print(json.dumps(None if result is None else asdict(result)))
        return

    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
