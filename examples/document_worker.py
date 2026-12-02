"""Document inspection that emits an event consumed by two independent subscribers."""

import argparse
import asyncio
import json
import os
import sqlite3
from dataclasses import asdict
from pathlib import Path

from coffee_scheduler_worker import EmitEvent, SchedulerClient, Task, Worker

INSPECT_QUEUE = "documents.inspect"
EVENT_TYPE = "document.inspected"


async def inspect_document(task: Task) -> EmitEvent:
    pages = task.payload["pages"]
    summary = {"title": task.payload["title"], "page_count": len(pages)}
    artifact = task.payload.get("rendered_pdf")
    # ACK the inspection and publish document.inspected to its subscribers atomically.
    return EmitEvent(
        EVENT_TYPE,
        summary=summary,
        artifacts=[
            {"storage": "https", "uri": artifact["uri"], "meta": {"version": artifact["version"]}},
        ]
        if artifact
        else [],
    )


def write_result(database: Path, task: Task) -> dict:
    payload = task.payload
    if payload["step"] == "archive":
        output = {"document": payload["summary"]["title"], "pdfs": payload["artifacts"]}
    else:
        output = {"pages": payload["summary"]["page_count"], "title": payload["summary"]["title"]}
    with sqlite3.connect(database) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS processed_results (
                task_id TEXT PRIMARY KEY, trace_id TEXT NOT NULL,
                trigger_event_id TEXT NOT NULL, output TEXT NOT NULL
            )
        """)
        cursor = conn.execute(
            "INSERT INTO processed_results VALUES (?, ?, ?, ?) ON CONFLICT(task_id) DO NOTHING",
            (task.task_id, task.trace_id, task.trigger_event_id, json.dumps(output)),
        )
        inserted = cursor.rowcount == 1
    return {"inserted": inserted}


async def main() -> None:
    args_parser = argparse.ArgumentParser(description=__doc__)
    subparsers = args_parser.add_subparsers(dest="command", required=True)
    submit = subparsers.add_parser("submit")
    submit.add_argument("--with-artifact", action="store_true")
    for name, queue in [
        ("inspect", INSPECT_QUEUE),
        ("archive", "documents.archive"),
        ("preview", "documents.preview"),
    ]:
        worker = subparsers.add_parser(name)
        worker.add_argument("--queue", default=queue)
        worker.add_argument("--worker-id", required=True)
        worker.add_argument("--database", type=Path, default=Path(f"{name}.sqlite3"))
        worker.add_argument("--once", action="store_true")
    args = args_parser.parse_args()

    async with SchedulerClient(
        os.environ["SCHEDULER_URL"], os.environ["SCHEDULER_TOKEN"]
    ) as client:
        if args.command == "submit":
            payload = {"title": "Quarterly report", "pages": ["Summary", "Revenue"]}
            if args.with_artifact:
                payload["rendered_pdf"] = {
                    "uri": "https://example.com/documents/report.pdf",
                    "version": "v1",
                }
            submitted = await client.submit_task(INSPECT_QUEUE, payload, lease_seconds=30)
            print(json.dumps(asdict(submitted)))
            return

        async def consume(task: Task) -> dict:
            # Terminal subscriber: the returned dict becomes the ACK receipt.
            return write_result(args.database, task)

        handler = inspect_document if args.command == "inspect" else consume
        worker = Worker(client, args.queue, args.worker_id, auto_renew=True, execution_timeout=15)
        if args.once:
            tasks = await client.pull(args.queue, args.worker_id)
            if not tasks:
                raise SystemExit("No task was available")
            result = await worker.execute(tasks[0], handler)
            print(json.dumps(None if result is None else asdict(result)))
        else:
            await worker.run(handler)


if __name__ == "__main__":
    asyncio.run(main())
