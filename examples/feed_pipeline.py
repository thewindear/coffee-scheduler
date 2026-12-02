"""Autonomous feed collection with a parallel ETL / QA pipeline over the public API.

feed.raw (collector, batch emit)
  ├─> etl-svc  / step clean   / queue feed.etl  -> ACK emits feed.cleaned
  │     └─> mart-svc / step load / queue feed.mart (terminal)
  └─> qa-svc   / step inspect / queue feed.qa   (terminal)
"""

import argparse
import asyncio
import json
import os
import sqlite3
from dataclasses import asdict
from pathlib import Path

from coffee_scheduler_worker import EmitEvent, EventEmitItem, SchedulerClient, Task, Worker

SAMPLE_ITEMS = [
    {"item_id": "B0001", "title": "  Pour-over Kettle ", "price": "39.90", "currency": "usd"},
    {"item_id": "B0002", "title": "Burr Grinder", "price": "129.00", "currency": "USD"},
    {"item_id": "B0003", "title": "", "price": "n/a", "currency": "USD"},
]


def record(database: Path, task: Task, output: dict) -> bool:
    """Idempotent business write keyed by the processing task ID."""
    with sqlite3.connect(database) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS results (
                task_id TEXT PRIMARY KEY, trace_id TEXT NOT NULL,
                trigger_event_id TEXT NOT NULL, output TEXT NOT NULL
            )
        """)
        cursor = conn.execute(
            "INSERT INTO results VALUES (?, ?, ?, ?) ON CONFLICT(task_id) DO NOTHING",
            (task.task_id, task.trace_id, task.trigger_event_id, json.dumps(output)),
        )
        return cursor.rowcount == 1


async def collect(client: SchedulerClient) -> None:
    """Self-driven collector: one batch request, one trace per item."""
    results = await client.emit_events_batch(
        [
            EventEmitItem(
                "feed.raw",
                summary=item,
                artifacts=[{"storage": "oss", "uri": f"oss://feeds/raw/{item['item_id']}.json"}],
                # Re-running the collector deduplicates instead of re-dispatching.
                idempotency_key=f"feed.raw:{item['item_id']}",
            )
            for item in SAMPLE_ITEMS
        ]
    )
    for item, result in zip(SAMPLE_ITEMS, results, strict=True):
        print(
            json.dumps(
                {
                    "item_id": item["item_id"],
                    "event_id": result.event_id,
                    "trace_id": result.trace_id,
                    "dispatch_count": result.dispatch_count,
                    "deduplicated": result.deduplicated,
                }
            )
        )


def make_handler(command: str, database: Path):
    async def clean(task: Task) -> EmitEvent:
        raw = task.payload["summary"]
        cleaned = {
            "item_id": raw["item_id"],
            "title": raw["title"].strip(),
            "price_cents": round(float(raw["price"]) * 100) if raw["price"] != "n/a" else None,
            "currency": raw["currency"].upper(),
        }
        record(database, task, cleaned)
        # Intermediate hop: ACK and publish feed.cleaned in the same commit.
        return EmitEvent(
            "feed.cleaned",
            summary=cleaned,
            artifacts=[{"storage": "oss", "uri": f"oss://feeds/clean/{raw['item_id']}.json"}],
        )

    async def inspect(task: Task) -> dict:
        raw = task.payload["summary"]
        issues = []
        if not raw["title"].strip():
            issues.append("title")
        if raw["price"] == "n/a":
            issues.append("price")
        report = {"item_id": raw["item_id"], "issues": issues, "passed": not issues}
        record(database, task, report)
        # Terminal consumer: a plain dict becomes the ACK receipt, no event is emitted.
        return report

    async def load(task: Task) -> dict:
        cleaned = task.payload["summary"]
        inserted = record(database, task, cleaned)
        return {"receipt": {"item_id": cleaned["item_id"], "inserted": inserted}}

    return {"etl": clean, "qa": inspect, "mart": load}[command]


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("collect")
    trace = sub.add_parser("trace")
    trace.add_argument("trace_id")
    for name, queue in [("etl", "feed.etl"), ("qa", "feed.qa"), ("mart", "feed.mart")]:
        worker = sub.add_parser(name)
        worker.add_argument("--queue", default=queue)
        worker.add_argument("--worker-id", required=True)
        worker.add_argument("--database", type=Path, default=Path(f"{name}.sqlite3"))
        worker.add_argument("--capacity", type=int, default=4)
        worker.add_argument("--once", action="store_true")
    args = parser.parse_args()

    async with SchedulerClient(
        os.environ["SCHEDULER_URL"], os.environ["SCHEDULER_TOKEN"]
    ) as client:
        if args.command == "collect":
            await collect(client)
            return
        if args.command == "trace":
            print(json.dumps(await client.get_trace(args.trace_id), indent=2, default=str))
            return

        handler = make_handler(args.command, args.database)
        worker = Worker(
            client,
            args.queue,
            args.worker_id,
            capacity=args.capacity,
            auto_renew=True,
            execution_timeout=30,
        )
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
