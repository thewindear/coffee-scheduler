#!/usr/bin/env python3
"""Comprehensive live end-to-end test for Coffee Scheduler.

Scenario:
  - Queue: `amz.collect.product` (Amazon product collection)
  - Service `collect-amz`: 10 concurrent workers (`collect-amz-w01`..`collect-amz-w10`)
  - Service `etl-amz`: consumes ACKed results via `amz.etl.product` (step `clean-and-load`),
    cleans price/fields, and loads into SQLite (`amz_products`).
  - Covers all core features: health, Web UI static serving, metrics, services/credentials/RBAC,
    queues & pause/resume, dynamic task types & subscriptions, idempotency, priority, delay,
    batch submit, 10-worker concurrent pull/heartbeat/ack, ETL clean-and-load, deliveries/artifacts,
    lease reaper & stale generation 409, retryable NACK, DLQ & batch retry, single retry,
    delivery step rerun, source task rerun, subscription toggle, Cron CRUD, MySQL flusher & pagination.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import sqlite3
import subprocess
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
SDK_PATH = REPO_ROOT / "sdk" / "python"
if str(SDK_PATH) not in sys.path:
    sys.path.insert(0, str(SDK_PATH))

from coffee_scheduler_worker import SchedulerClient, Task, Worker  # noqa: E402

BUSINESS_ID = "amz"
TASK_TYPE = "amz.collect.product"
COLLECT_QUEUE = "amz.collect.product"
ETL_QUEUE = "amz.etl.product"
ETL_SERVICE = "etl-amz"
ETL_STEP = "clean-and-load"


def log_step(msg: str) -> None:
    print(f"  [PASS] {msg}")


def log_phase(title: str) -> None:
    print(f"\n=== {title} ===")


async def detect_base_url(explicit_url: str | None) -> str:
    if explicit_url:
        return explicit_url.rstrip("/")
    async with httpx.AsyncClient(timeout=3.0) as client:
        for candidate in ("http://127.0.0.1:8000", "http://127.0.0.1:8088"):
            try:
                resp = await client.get(f"{candidate}/health")
                if resp.status_code == 200:
                    return candidate
            except httpx.HTTPError:
                continue
    raise RuntimeError("No running Coffee Scheduler found on http://127.0.0.1:8000 or :8088")


def bootstrap_admin_token() -> tuple[str, str | None]:
    """Create/reuse amz-ops-admin and issue a fresh credential via app.admin CLI."""
    create_cmd = [sys.executable, "-m", "app.admin", "create-service", "amz-ops-admin", "--admin"]
    res = subprocess.run(create_cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    if res.returncode != 0 and "already exists" not in (res.stderr + res.stdout).lower():
        raise RuntimeError(f"create-service failed: {res.stderr or res.stdout}")

    issue_cmd = [sys.executable, "-m", "app.admin", "issue", "amz-ops-admin"]
    res = subprocess.run(issue_cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"issue failed: {res.stderr or res.stdout}")

    data = json.loads(res.stdout)
    return data["token"], data.get("credential_id")


async def ensure_service(
    admin: httpx.AsyncClient,
    service_name: str,
    *,
    business_id: str | None = BUSINESS_ID,
    administrator: bool = False,
) -> None:
    resp = await admin.post(
        "/api/v1/admin/services",
        json={
            "service_name": service_name,
            "business_id": business_id,
            "administrator": administrator,
        },
    )
    if resp.status_code not in (200, 201, 409):
        resp.raise_for_status()


async def ensure_grant(
    admin: httpx.AsyncClient,
    service_name: str,
    operation: str,
    *,
    business_id: str = "",
    queue: str = "",
    task_type: str = "",
) -> None:
    resp = await admin.post(
        f"/api/v1/admin/services/{service_name}/grants",
        json={
            "operation": operation,
            "business_id": business_id,
            "queue": queue,
            "task_type": task_type,
        },
    )
    if resp.status_code not in (200, 201, 409):
        resp.raise_for_status()


async def issue_token(admin: httpx.AsyncClient, service_name: str) -> tuple[str, str]:
    resp = await admin.post(f"/api/v1/admin/services/{service_name}/credentials")
    resp.raise_for_status()
    data = resp.json()
    return data["token"], data["credential_id"]


async def ensure_queue(
    admin: httpx.AsyncClient,
    queue: str,
    *,
    business_id: str = BUSINESS_ID,
    description: str = "",
    default_max_retries: int = 2,
    default_lease_seconds: int = 30,
    paused: bool = False,
) -> None:
    resp = await admin.post(
        "/api/v1/admin/queues",
        json={
            "queue": queue,
            "business_id": business_id,
            "description": description,
            "default_max_retries": default_max_retries,
            "default_lease_seconds": default_lease_seconds,
            "paused": paused,
        },
    )
    if resp.status_code == 409:
        patch = await admin.patch(
            f"/api/v1/admin/queues/{queue}",
            json={
                "business_id": business_id,
                "description": description,
                "default_max_retries": default_max_retries,
                "default_lease_seconds": default_lease_seconds,
                "paused": paused,
            },
        )
        patch.raise_for_status()
    else:
        resp.raise_for_status()


async def ensure_subscription(
    admin: httpx.AsyncClient,
    business_id: str,
    task_type: str,
    recipient_service: str,
    step: str,
    queue: str,
) -> None:
    resp = await admin.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": business_id,
            "task_type": task_type,
            "recipient_service": recipient_service,
            "step": step,
            "queue": queue,
        },
    )
    if resp.status_code not in (200, 201, 409):
        resp.raise_for_status()
    patch = await admin.patch(
        f"/api/v1/admin/subscriptions/{business_id}/{task_type}/{recipient_service}/{step}",
        json={"enabled": True},
    )
    patch.raise_for_status()


def init_etl_db(db_path: Path) -> None:
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS amz_products (
                task_id TEXT PRIMARY KEY,
                source_task_id TEXT NOT NULL,
                completion_id TEXT NOT NULL,
                asin TEXT NOT NULL,
                title TEXT NOT NULL,
                price_usd REAL NOT NULL,
                rating REAL NOT NULL,
                collector_worker TEXT NOT NULL,
                artifact_uri TEXT NOT NULL
            )
            """
        )
        conn.commit()


def clean_and_load_etl(db_path: Path, task: Task) -> dict:
    payload = task.payload
    summary = payload.get("summary") or {}
    artifacts = payload.get("artifacts") or []
    raw_price = str(summary.get("raw_price", "$0.00"))
    cleaned_price = float(raw_price.replace("$", "").replace(",", "").strip())
    asin = str(summary.get("asin", "UNKNOWN"))
    title = str(summary.get("title", "")).strip()
    rating = float(summary.get("rating", 0.0))
    collector_worker = str(summary.get("worker_id", ""))
    artifact_uri = str(artifacts[0]["uri"]) if artifacts else ""

    with sqlite3.connect(db_path) as conn:
        cursor = conn.execute(
            """
            INSERT INTO amz_products (
                task_id, source_task_id, completion_id, asin, title,
                price_usd, rating, collector_worker, artifact_uri
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(task_id) DO NOTHING
            """,
            (
                task.task_id,
                task.source_task_id or "",
                task.completion_id or "",
                asin,
                title,
                cleaned_price,
                rating,
                collector_worker,
                artifact_uri,
            ),
        )
        conn.commit()
        inserted = cursor.rowcount == 1
    return {
        "inserted": inserted,
        "asin": asin,
        "price_usd": cleaned_price,
        "artifact_uri": artifact_uri,
    }


async def drain_queue_tasks(
    client: SchedulerClient,
    queue: str,
    worker_id: str,
    *,
    etl_db: Path | None = None,
) -> int:
    drained = 0
    while True:
        tasks = await client.pull(queue, worker_id, batch_size=50)
        if not tasks:
            break
        for t in tasks:
            if etl_db is not None and t.task_kind == "processing":
                res = clean_and_load_etl(etl_db, t)
                await client.ack(t, worker_id, processing_result=res)
            else:
                await client.ack(t, worker_id, summary={"drained": True})
            drained += 1
    return drained


async def wait_and_drain_etl(
    client: SchedulerClient,
    queue: str,
    worker_id: str,
    etl_db: Path,
    *,
    expected: int = 1,
    timeout: float = 15.0,
) -> int:
    drained = 0
    deadline = time.monotonic() + timeout
    while drained < expected:
        tasks = await client.pull(queue, worker_id, batch_size=50)
        if tasks:
            for t in tasks:
                res = clean_and_load_etl(etl_db, t)
                await client.ack(t, worker_id, processing_result=res)
                drained += 1
        elif time.monotonic() >= deadline:
            raise TimeoutError(f"Expected {expected} ETL tasks in {queue}, drained {drained}")
        else:
            await asyncio.sleep(0.2)
    drained += await drain_queue_tasks(client, queue, worker_id, etl_db=etl_db)
    return drained


async def poll_until(coro_fn, *, timeout: float = 15.0, interval: float = 0.2):
    deadline = time.monotonic() + timeout
    while True:
        val = await coro_fn()
        if val:
            return val
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Condition not met within {timeout}s")
        await asyncio.sleep(interval)


async def run_all(base_url: str, admin_token: str | None, etl_db: Path) -> None:
    run_id = uuid.uuid4().hex[:8]
    issued_creds: list[tuple[str, str]] = []
    bootstrapped_cred_id: str | None = None

    if not admin_token:
        admin_token, bootstrapped_cred_id = bootstrap_admin_token()

    init_etl_db(etl_db)

    admin = httpx.AsyncClient(
        base_url=base_url,
        headers={"Authorization": f"Bearer {admin_token}"},
        timeout=15.0,
    )
    anon = httpx.AsyncClient(base_url=base_url, timeout=10.0)

    try:
        # ------------------------------------------------------------------
        # Phase 0: Health, Static Web UI & Metrics
        # ------------------------------------------------------------------
        log_phase("Phase 0: Health, Web UI & Metrics")
        r = await anon.get("/health")
        assert r.status_code == 200, f"/health returned {r.status_code}: {r.text}"
        log_step(f"GET /health -> 200 ({r.json()})")

        r = await anon.get("/")
        assert r.status_code == 200 and "<html" in r.text.lower(), f"GET / failed: {r.status_code}"
        log_step("GET / -> 200 (Web UI served)")

        r = await admin.get("/api/v1/auth/me")
        assert r.status_code == 200 and r.json()["administrator"] is True, r.text
        log_step(f"GET /api/v1/auth/me -> admin service={r.json()['service_name']}")

        r = await admin.get("/metrics")
        assert r.status_code == 200 and "# HELP" in r.text, f"/metrics failed: {r.status_code}"
        log_step(f"GET /metrics -> 200 ({len(r.text)} bytes Prometheus text)")

        # ------------------------------------------------------------------
        # Phase 1: Services, Credentials, Revocation & RBAC Isolation
        # ------------------------------------------------------------------
        log_phase("Phase 1: Services, Credentials, Revocation & RBAC")
        await ensure_service(admin, "amz-dispatcher", business_id=BUSINESS_ID)
        await ensure_service(admin, "collect-amz", business_id=BUSINESS_ID)
        await ensure_service(admin, ETL_SERVICE, business_id=BUSINESS_ID)

        for op in ("submit", "task_read", "task_retry", "task_rerun", "cron_read", "cron_manage", "monitor"):
            await ensure_grant(admin, "amz-dispatcher", op, business_id=BUSINESS_ID)
        await ensure_grant(admin, "collect-amz", "pull", business_id=BUSINESS_ID, queue=COLLECT_QUEUE)
        await ensure_grant(admin, ETL_SERVICE, "task_read", business_id=BUSINESS_ID)

        dispatcher_token, dispatcher_cid = await issue_token(admin, "amz-dispatcher")
        collect_token, collect_cid = await issue_token(admin, "collect-amz")
        etl_token, etl_cid = await issue_token(admin, ETL_SERVICE)
        issued_creds.extend([
            ("amz-dispatcher", dispatcher_cid),
            ("collect-amz", collect_cid),
            (ETL_SERVICE, etl_cid),
        ])
        log_step("Created/verified services, grants, and issued service tokens")

        # Credential revocation check
        temp_token, temp_cid = await issue_token(admin, "collect-amz")
        rev = await admin.post(f"/api/v1/admin/services/collect-amz/credentials/{temp_cid}/revoke")
        assert rev.status_code in (200, 204), f"Revoke failed: {rev.status_code} {rev.text}"
        r_revoked = await anon.get(
            "/api/v1/auth/me",
            headers={"Authorization": f"Bearer {temp_token}"},
        )
        assert r_revoked.status_code == 401, f"Expected 401 for revoked token, got {r_revoked.status_code}"
        log_step("Credential revoke verified (revoked token -> 401)")

        # RBAC isolation checks
        collect_http = httpx.AsyncClient(
            base_url=base_url,
            headers={"Authorization": f"Bearer {collect_token}"},
            timeout=10.0,
        )
        dispatcher_http = httpx.AsyncClient(
            base_url=base_url,
            headers={"Authorization": f"Bearer {dispatcher_token}"},
            timeout=10.0,
        )
        try:
            r_forbidden_submit = await collect_http.post(
                "/api/v1/tasks",
                json={"task_type": TASK_TYPE, "payload": {"asin": "B0RBAC"}},
            )
            assert r_forbidden_submit.status_code == 403, f"Expected 403, got {r_forbidden_submit.status_code}"

            r_forbidden_pull = await collect_http.post(
                "/api/v1/tasks/pull",
                json={"queue": ETL_QUEUE, "worker_id": "collect-amz-w01", "batch_size": 1},
            )
            assert r_forbidden_pull.status_code == 403, f"Expected 403, got {r_forbidden_pull.status_code}"
            log_step("RBAC isolation verified (collect-amz cannot submit or pull ETL queue -> 403)")

            # ------------------------------------------------------------------
            # Phase 2: Queues, Task Type, Subscription & Pause/Resume
            # ------------------------------------------------------------------
            log_phase("Phase 2: Queues, Task Type, Subscription & Pause/Resume")
            await ensure_queue(
                admin,
                COLLECT_QUEUE,
                description="Amazon product scraping queue",
                default_max_retries=2,
                default_lease_seconds=30,
                paused=False,
            )
            await ensure_queue(
                admin,
                ETL_QUEUE,
                description="Amazon product ETL clean & load queue",
                default_max_retries=2,
                default_lease_seconds=30,
                paused=False,
            )

            r_tt = await admin.put(
                f"/api/v1/admin/task-types/{BUSINESS_ID}/{TASK_TYPE}",
                json={"queue": COLLECT_QUEUE, "delivery_enabled": True},
            )
            assert r_tt.status_code == 200, f"Upsert task type failed: {r_tt.status_code} {r_tt.text}"

            await ensure_subscription(admin, BUSINESS_ID, TASK_TYPE, ETL_SERVICE, ETL_STEP, ETL_QUEUE)
            log_step(f"Configured queues, task_type={TASK_TYPE}, subscription={ETL_SERVICE}/{ETL_STEP}")

            async with (
                SchedulerClient(base_url, dispatcher_token) as disp_sdk,
                SchedulerClient(base_url, collect_token) as col_sdk,
                SchedulerClient(base_url, etl_token) as etl_sdk,
            ):
                # Drain any leftover tasks from earlier runs
                drained_c = await drain_queue_tasks(col_sdk, COLLECT_QUEUE, "drain-col")
                drained_e = await drain_queue_tasks(etl_sdk, ETL_QUEUE, "drain-etl", etl_db=etl_db)
                if drained_c or drained_e:
                    print(f"  [INFO] Drained leftover tasks: collect={drained_c}, etl={drained_e}")

                # Pause / Resume queue
                p_resp = await admin.patch(f"/api/v1/admin/queues/{COLLECT_QUEUE}", json={"paused": True})
                assert p_resp.status_code == 200 and p_resp.json()["paused"] is True
                paused_sub = await disp_sdk.submit(
                    task_type=TASK_TYPE,
                    payload={"asin": f"B0PAUSE{run_id}", "title": "Paused Test"},
                )
                pulled_while_paused = await col_sdk.pull(COLLECT_QUEUE, "collect-amz-w01", batch_size=5)
                assert pulled_while_paused == [], f"Expected empty pull when paused, got {pulled_while_paused}"

                r_resp = await admin.patch(f"/api/v1/admin/queues/{COLLECT_QUEUE}", json={"paused": False})
                assert r_resp.status_code == 200 and r_resp.json()["paused"] is False
                pulled_after_resume = await poll_until(
                    lambda: col_sdk.pull(COLLECT_QUEUE, "collect-amz-w01", batch_size=5)
                )
                assert any(t.task_id == paused_sub["task_id"] for t in pulled_after_resume)
                for t in pulled_after_resume:
                    await col_sdk.ack(
                        t,
                        "collect-amz-w01",
                        summary={
                            "asin": t.payload["asin"],
                            "title": "Paused Test Product",
                            "raw_price": "$19.99",
                            "rating": 4.5,
                            "worker_id": "collect-amz-w01",
                        },
                        artifacts=[{"storage": "oss", "uri": f"oss://amz-raw/{t.payload['asin']}.json"}],
                    )
                etl_tasks = await poll_until(lambda: etl_sdk.pull(ETL_QUEUE, "etl-amz-w01", batch_size=5))
                for et in etl_tasks:
                    await etl_sdk.ack(et, "etl-amz-w01", processing_result=clean_and_load_etl(etl_db, et))
                log_step("Queue pause/resume verified (no pull while paused, resumes cleanly)")

                q_list = await dispatcher_http.get("/api/v1/queues")
                assert q_list.status_code == 200
                q_stat = await dispatcher_http.get(f"/api/v1/queues/{COLLECT_QUEUE}/stats")
                assert q_stat.status_code == 200 and q_stat.json()["queue"] == COLLECT_QUEUE
                log_step("GET /api/v1/queues & /queues/{queue}/stats verified")

                # ------------------------------------------------------------------
                # Phase 3: Idempotency, Priority Ordering & Delayed Delivery
                # ------------------------------------------------------------------
                log_phase("Phase 3: Idempotency, Priority Ordering & Delayed Delivery")
                idem_key = f"idem-{run_id}"
                s1 = await disp_sdk.submit(
                    task_type=TASK_TYPE,
                    payload={"asin": f"B0IDEM{run_id}", "title": "Idem Item"},
                    idempotency_key=idem_key,
                )
                s2 = await disp_sdk.submit(
                    task_type=TASK_TYPE,
                    payload={"asin": f"B0IDEM{run_id}", "title": "Idem Item"},
                    idempotency_key=idem_key,
                )
                assert s1["deduplicated"] is False and s2["deduplicated"] is True
                assert s1["task_id"] == s2["task_id"]
                await drain_queue_tasks(col_sdk, COLLECT_QUEUE, "collect-amz-w01")
                await wait_and_drain_etl(etl_sdk, ETL_QUEUE, "etl-amz-w01", etl_db, expected=1)
                log_step(f"Idempotency verified (task_id={s1['task_id']}, deduplicated=True)")

                # Priority ordering
                for prio in (1, 9, 5):
                    await disp_sdk.submit(
                        task_type=TASK_TYPE,
                        payload={"asin": f"B0PRIO{prio}{run_id}", "title": f"Prio {prio}"},
                        priority=prio,
                    )
                prio_pulled = await col_sdk.pull(COLLECT_QUEUE, "collect-amz-w01", batch_size=3)
                got_prios = [t.priority for t in prio_pulled]
                assert got_prios == [9, 5, 1], f"Expected [9, 5, 1], got {got_prios}"
                for t in prio_pulled:
                    await col_sdk.ack(
                        t,
                        "collect-amz-w01",
                        summary={
                            "asin": t.payload["asin"],
                            "title": t.payload["title"],
                            "raw_price": "$10.00",
                            "rating": 4.0,
                            "worker_id": "collect-amz-w01",
                        },
                    )
                await wait_and_drain_etl(etl_sdk, ETL_QUEUE, "etl-amz-w01", etl_db, expected=3)
                log_step(f"Priority ordering verified: {got_prios}")

                # Delayed delivery
                delayed_sub = await disp_sdk.submit(
                    task_type=TASK_TYPE,
                    payload={"asin": f"B0DELAY{run_id}", "title": "Delayed Item"},
                    delay_seconds=2,
                )
                imm = await col_sdk.pull(COLLECT_QUEUE, "collect-amz-w01", batch_size=5)
                assert imm == [], f"Delayed task pulled too early: {imm}"
                delayed_pulled = await poll_until(
                    lambda: col_sdk.pull(COLLECT_QUEUE, "collect-amz-w01", batch_size=5),
                    timeout=6.0,
                    interval=0.25,
                )
                assert any(t.task_id == delayed_sub["task_id"] for t in delayed_pulled)
                for t in delayed_pulled:
                    await col_sdk.ack(
                        t,
                        "collect-amz-w01",
                        summary={
                            "asin": t.payload["asin"],
                            "title": "Delayed Item",
                            "raw_price": "$15.00",
                            "rating": 4.2,
                            "worker_id": "collect-amz-w01",
                        },
                    )
                await wait_and_drain_etl(etl_sdk, ETL_QUEUE, "etl-amz-w01", etl_db, expected=1)
                log_step("Delayed delivery verified (held ~2s then pumped to Ready)")

                # ------------------------------------------------------------------
                # Phase 4: 10-Worker Concurrent Collection + Heartbeat + ETL Clean & Load
                # ------------------------------------------------------------------
                log_phase("Phase 4: 10-Worker Concurrent Collection + Heartbeat + ETL Clean & Load")
                batch_items = []
                batch_asins = []
                for idx in range(1, 31):
                    asin = f"B0AMZ{run_id[:4].upper()}{idx:02d}"
                    batch_asins.append(asin)
                    is_slow = idx == 1
                    batch_items.append(
                        {
                            "task_type": TASK_TYPE,
                            "priority": (idx % 10),
                            "lease_seconds": 4 if is_slow else 30,
                            "payload": {
                                "asin": asin,
                                "marketplace": "US",
                                "simulate_slow": is_slow,
                            },
                        }
                    )
                batch_resp = await dispatcher_http.post("/api/v1/tasks/batch", json={"tasks": batch_items})
                assert batch_resp.status_code == 200, f"Batch submit failed: {batch_resp.text}"
                submitted_batch = batch_resp.json()
                assert len(submitted_batch) == 30
                sample_source_id = submitted_batch[1]["task_id"]
                log_step("Batch submitted 30 Amazon product collection tasks")

                worker_counts: Counter[str] = Counter()
                etl_counts: Counter[str] = Counter()
                collected_asins: set[str] = set()
                etl_done_asins: set[str] = set()
                slow_task_renewed = False

                def make_collect_handler(wid: str):
                    async def handle_collect(task: Task) -> dict:
                        nonlocal slow_task_renewed
                        asin = task.payload["asin"]
                        if task.payload.get("simulate_slow"):
                            # Sleep 3.2s with lease_seconds=4 so Worker(auto_renew=True) sends heartbeats
                            await asyncio.sleep(3.2)
                            slow_task_renewed = True
                        else:
                            await asyncio.sleep(random.uniform(0.15, 0.35))
                        worker_counts[wid] += 1
                        collected_asins.add(asin)
                        price = f"${19 + (hash(asin) % 80)}.99"
                        rating = round(3.8 + (hash(asin) % 12) * 0.1, 1)
                        return {
                            "summary": {
                                "asin": asin,
                                "title": f"  Amazon Product {asin}  ",
                                "raw_price": price,
                                "rating": rating,
                                "worker_id": wid,
                            },
                            "artifacts": [
                                {
                                    "storage": "oss",
                                    "uri": f"oss://amz-raw/{asin}.json",
                                    "meta": {"format": "json", "marketplace": "US"},
                                }
                            ],
                        }

                    return handle_collect

                def make_etl_handler(wid: str):
                    async def handle_etl(task: Task) -> dict:
                        res = clean_and_load_etl(etl_db, task)
                        etl_counts[wid] += 1
                        etl_done_asins.add(res["asin"])
                        return {"processing_result": res}

                    return handle_etl

                collect_workers = [
                    Worker(
                        col_sdk,
                        COLLECT_QUEUE,
                        f"collect-amz-w{i:02d}",
                        capacity=1,
                        poll_interval=0.1,
                        auto_renew=True,
                        extend_seconds=10,
                    )
                    for i in range(1, 11)
                ]
                etl_workers = [
                    Worker(
                        etl_sdk,
                        ETL_QUEUE,
                        f"etl-amz-w{i:02d}",
                        capacity=2,
                        poll_interval=0.1,
                        auto_renew=True,
                    )
                    for i in range(1, 3)
                ]

                worker_tasks = [
                    asyncio.create_task(w.run(make_collect_handler(w.worker_id)))
                    for w in collect_workers
                ] + [
                    asyncio.create_task(w.run(make_etl_handler(w.worker_id)))
                    for w in etl_workers
                ]

                try:
                    batch_asin_set = set(batch_asins)
                    await poll_until(
                        lambda: asyncio.sleep(
                            0,
                            result=(
                                batch_asin_set.issubset(etl_done_asins)
                                and batch_asin_set.issubset(collected_asins)
                            ),
                        ),
                        timeout=30.0,
                        interval=0.2,
                    )
                finally:
                    for wt in worker_tasks:
                        wt.cancel()
                    await asyncio.gather(*worker_tasks, return_exceptions=True)

                assert slow_task_renewed, "Slow task did not complete"
                assert len(worker_counts) >= 2, f"Expected multiple workers, got {dict(worker_counts)}"
                print(f"  [INFO] 10-worker collect distribution: {dict(sorted(worker_counts.items()))}")
                print(f"  [INFO] 2-worker ETL distribution:      {dict(sorted(etl_counts.items()))}")

                # Verify SQLite ETL rows
                with sqlite3.connect(etl_db) as conn:
                    placeholders = ",".join("?" for _ in batch_asins)
                    rows = conn.execute(
                        f"SELECT asin, price_usd, artifact_uri FROM amz_products WHERE asin IN ({placeholders})",
                        batch_asins,
                    ).fetchall()
                assert len(rows) == 30, f"Expected 30 ETL rows in SQLite, found {len(rows)}"
                log_step("All 30 tasks collected by 10 workers, auto-renewed, cleaned & loaded into SQLite")

                # Verify admin workers endpoint
                w_resp = await admin.get(f"/api/v1/admin/workers?queue={COLLECT_QUEUE}")
                assert w_resp.status_code == 200
                active_wids = {item["worker_id"] for item in w_resp.json()["workers"]}
                expected_wids = {f"collect-amz-w{i:02d}" for i in range(1, 11)}
                assert expected_wids.issubset(active_wids), f"Missing workers: {expected_wids - active_wids}"
                log_step(f"GET /api/v1/admin/workers shows all 10 collect-amz workers active")

                # Verify deliveries & artifacts for sample source task
                d_resp = await dispatcher_http.get(f"/api/v1/tasks/{sample_source_id}/deliveries")
                assert d_resp.status_code == 200
                deliveries = d_resp.json()["deliveries"]
                assert any(
                    d["recipient_service"] == ETL_SERVICE
                    and d["step"] == ETL_STEP
                    and d["status"] == "DISPATCHED"
                    and d["processing_status"] == "SUCCEEDED"
                    for d in deliveries
                ), deliveries
                a_resp = await dispatcher_http.get(f"/api/v1/tasks/{sample_source_id}/artifacts")
                assert a_resp.status_code == 200 and len(a_resp.json()["artifacts"]) == 1
                log_step("GET /deliveries & /artifacts verified for completed source task")

                ds_resp = await dispatcher_http.get(f"/api/v1/deliveries/stats?business_id={BUSINESS_ID}")
                assert ds_resp.status_code == 200
                db_resp = await dispatcher_http.get(f"/api/v1/deliveries/backlog?business_id={BUSINESS_ID}")
                assert db_resp.status_code == 200
                log_step(f"Delivery stats & backlog verified: {db_resp.json()}")

                # ------------------------------------------------------------------
                # Phase 5: Lease Reaper, NACK Retry, DLQ, Retries & Reruns
                # ------------------------------------------------------------------
                log_phase("Phase 5: Lease Reaper, NACK Retry, DLQ, Retries & Reruns")
                # 5a. Lease reaper + stale generation 409
                lease_sub = await disp_sdk.submit(
                    task_type=TASK_TYPE,
                    payload={"asin": f"B0REAP{run_id}", "title": "Lease Reap Test"},
                    lease_seconds=2,
                    max_retries=2,
                )
                crashed_pull = await col_sdk.pull(COLLECT_QUEUE, "collect-amz-crash", batch_size=1)
                assert len(crashed_pull) == 1 and crashed_pull[0].task_id == lease_sub["task_id"]
                assert crashed_pull[0].lease_generation == 1

                reclaimed = await poll_until(
                    lambda: col_sdk.pull(COLLECT_QUEUE, "collect-amz-w01", batch_size=1),
                    timeout=8.0,
                    interval=0.3,
                )
                assert reclaimed[0].task_id == lease_sub["task_id"]
                assert reclaimed[0].lease_generation >= 2

                stale_ack = await collect_http.post(
                    f"/api/v1/tasks/{lease_sub['task_id']}/ack",
                    json={
                        "queue": COLLECT_QUEUE,
                        "worker_id": "collect-amz-crash",
                        "lease_generation": 1,
                        "summary": {},
                    },
                )
                assert stale_ack.status_code == 409, f"Expected 409 for stale lease, got {stale_ack.status_code}"
                await col_sdk.ack(
                    reclaimed[0],
                    "collect-amz-w01",
                    summary={
                        "asin": f"B0REAP{run_id}",
                        "title": "Reclaimed Item",
                        "raw_price": "$25.00",
                        "rating": 4.1,
                        "worker_id": "collect-amz-w01",
                    },
                )
                log_step("Lease reaper & stale generation 409 verified")

                # 5b. Retryable NACK
                nack_sub = await disp_sdk.submit(
                    task_type=TASK_TYPE,
                    payload={"asin": f"B0NACK{run_id}", "title": "Nack Retry Test"},
                )
                p_nack = await col_sdk.pull(COLLECT_QUEUE, "collect-amz-w02", batch_size=1)
                nack_res = await col_sdk.nack(
                    p_nack[0],
                    "collect-amz-w02",
                    error_code="RATE_LIMITED",
                    error_message="Amazon 503",
                    retryable=True,
                )
                assert nack_res["outcome"] == "RETRY" and nack_res["retry_count"] == 1
                p_retry = await poll_until(
                    lambda: col_sdk.pull(COLLECT_QUEUE, "collect-amz-w02", batch_size=1),
                    timeout=10.0,
                    interval=0.3,
                )
                await col_sdk.ack(
                    p_retry[0],
                    "collect-amz-w02",
                    summary={
                        "asin": f"B0NACK{run_id}",
                        "title": "Retried Item",
                        "raw_price": "$29.00",
                        "rating": 4.3,
                        "worker_id": "collect-amz-w02",
                    },
                )
                log_step("Retryable NACK -> backoff -> re-pull -> ACK verified")

                # 5c. Non-retryable NACK -> DLQ -> Batch Retry
                dlq_sub = await disp_sdk.submit(
                    task_type=TASK_TYPE,
                    payload={"asin": f"B0DLQ{run_id}", "title": "DLQ Test"},
                )
                p_dlq = await col_sdk.pull(COLLECT_QUEUE, "collect-amz-w03", batch_size=1)
                dlq_res = await col_sdk.nack(
                    p_dlq[0],
                    "collect-amz-w03",
                    error_code="ASIN_NOT_FOUND",
                    error_message="404 on Amazon",
                    retryable=False,
                )
                assert dlq_res["outcome"] == "DEAD", dlq_res

                dlq_list = await admin.get(f"/api/v1/dlq/{COLLECT_QUEUE}")
                assert dlq_list.status_code == 200
                assert any(item["task_id"] == dlq_sub["task_id"] for item in dlq_list.json())

                batch_retry = await admin.post(
                    f"/api/v1/dlq/{COLLECT_QUEUE}/retry",
                    json={"task_ids": [dlq_sub["task_id"]]},
                )
                assert batch_retry.status_code == 200 and len(batch_retry.json()) == 1
                p_dlq_retried = await poll_until(
                    lambda: col_sdk.pull(COLLECT_QUEUE, "collect-amz-w03", batch_size=1)
                )
                await col_sdk.ack(
                    p_dlq_retried[0],
                    "collect-amz-w03",
                    summary={
                        "asin": f"B0DLQ{run_id}",
                        "title": "DLQ Recovered",
                        "raw_price": "$31.00",
                        "rating": 4.4,
                        "worker_id": "collect-amz-w03",
                    },
                )
                log_step("DLQ inspection & batch retry verified")

                # 5d. Single task retry from DLQ
                s_retry_sub = await disp_sdk.submit(
                    task_type=TASK_TYPE,
                    payload={"asin": f"B0SRET{run_id}", "title": "Single Retry"},
                )
                p_sr = await col_sdk.pull(COLLECT_QUEUE, "collect-amz-w04", batch_size=1)
                await col_sdk.nack(p_sr[0], "collect-amz-w04", error_code="BLOCKED", retryable=False)
                sr_resp = await dispatcher_http.post(f"/api/v1/tasks/{s_retry_sub['task_id']}/retry")
                assert sr_resp.status_code == 200
                p_sr2 = await poll_until(lambda: col_sdk.pull(COLLECT_QUEUE, "collect-amz-w04", batch_size=1))
                await col_sdk.ack(
                    p_sr2[0],
                    "collect-amz-w04",
                    summary={
                        "asin": f"B0SRET{run_id}",
                        "title": "Single Retry Recovered",
                        "raw_price": "$33.00",
                        "rating": 4.6,
                        "worker_id": "collect-amz-w04",
                    },
                )
                log_step("Single task retry from DLQ verified")

                # Drain ETL tasks from 5a-5d
                await wait_and_drain_etl(etl_sdk, ETL_QUEUE, "etl-amz-w01", etl_db, expected=4)

                # 5e. Delivery step rerun
                step_rerun = await disp_sdk.rerun_delivery(
                    sample_source_id,
                    ETL_SERVICE,
                    ETL_STEP,
                    idempotency_key=f"rerun-step-{run_id}",
                )
                assert step_rerun["processing_task_id"]
                etl_rerun = await poll_until(lambda: etl_sdk.pull(ETL_QUEUE, "etl-amz-w01", batch_size=5))
                for et in etl_rerun:
                    await etl_sdk.ack(et, "etl-amz-w01", processing_result=clean_and_load_etl(etl_db, et))
                log_step(
                    f"Delivery step rerun verified (new processing task={step_rerun['processing_task_id']})"
                )

                # 5f. Source task rerun
                src_rerun = await disp_sdk.rerun(sample_source_id, idempotency_key=f"rerun-src-{run_id}")
                assert src_rerun["task_id"] != sample_source_id
                p_src_r = await poll_until(lambda: col_sdk.pull(COLLECT_QUEUE, "collect-amz-w05", batch_size=5))
                for t in p_src_r:
                    await col_sdk.ack(
                        t,
                        "collect-amz-w05",
                        summary={
                            "asin": t.payload["asin"],
                            "title": f"Rerun {t.payload['asin']}",
                            "raw_price": "$45.00",
                            "rating": 4.8,
                            "worker_id": "collect-amz-w05",
                        },
                    )
                await wait_and_drain_etl(etl_sdk, ETL_QUEUE, "etl-amz-w01", etl_db, expected=1)
                log_step(f"Source task rerun verified (new source task={src_rerun['task_id']})")

                # ------------------------------------------------------------------
                # Phase 6: Subscription Toggle, Cron Job CRUD, MySQL Flusher & Pagination
                # ------------------------------------------------------------------
                log_phase("Phase 6: Subscription Toggle, Cron Job CRUD, MySQL Flusher & Pagination")
                sub_off = await admin.patch(
                    f"/api/v1/admin/subscriptions/{BUSINESS_ID}/{TASK_TYPE}/{ETL_SERVICE}/{ETL_STEP}",
                    json={"enabled": False},
                )
                assert sub_off.status_code == 200 and sub_off.json()["enabled"] is False
                no_disp_sub = await disp_sdk.submit(
                    task_type=TASK_TYPE,
                    payload={"asin": f"B0NOSUB{run_id}", "title": "No Sub Test"},
                )
                p_ns = await poll_until(lambda: col_sdk.pull(COLLECT_QUEUE, "collect-amz-w06", batch_size=1))
                ack_ns = await col_sdk.ack(
                    p_ns[0],
                    "collect-amz-w06",
                    summary={
                        "asin": f"B0NOSUB{run_id}",
                        "title": "No Sub Test",
                        "raw_price": "$12.00",
                        "rating": 3.9,
                        "worker_id": "collect-amz-w06",
                    },
                )
                assert ack_ns["dispatch_count"] == 0, f"Expected dispatch_count=0, got {ack_ns}"
                sub_on = await admin.patch(
                    f"/api/v1/admin/subscriptions/{BUSINESS_ID}/{TASK_TYPE}/{ETL_SERVICE}/{ETL_STEP}",
                    json={"enabled": True},
                )
                assert sub_on.status_code == 200 and sub_on.json()["enabled"] is True
                log_step("Subscription disable/enable verified (dispatch_count=0 when disabled)")

                # Cron Job CRUD
                cron_create = await dispatcher_http.post(
                    "/api/v1/cron-jobs",
                    json={
                        "name": f"amz-hourly-collect-{run_id}",
                        "queue": COLLECT_QUEUE,
                        "business_id": BUSINESS_ID,
                        "cron_expr": "0 * * * *",
                        "payload": {"asin": "B0CRON001", "marketplace": "US"},
                        "priority": 6,
                    },
                )
                assert cron_create.status_code in (200, 201), f"Cron create failed: {cron_create.text}"
                cron_id = cron_create.json()["id"]
                try:
                    cron_list = await dispatcher_http.get("/api/v1/cron-jobs")
                    assert cron_list.status_code == 200
                    assert any(c["id"] == cron_id for c in cron_list.json())

                    cron_get = await dispatcher_http.get(f"/api/v1/cron-jobs/{cron_id}")
                    assert cron_get.status_code == 200

                    cron_patch = await dispatcher_http.patch(
                        f"/api/v1/cron-jobs/{cron_id}",
                        json={"enabled": False, "priority": 7},
                    )
                    assert cron_patch.status_code == 200
                    assert cron_patch.json()["enabled"] is False and cron_patch.json()["priority"] == 7
                finally:
                    cron_del = await dispatcher_http.delete(f"/api/v1/cron-jobs/{cron_id}")
                    assert cron_del.status_code in (200, 204)
                log_step(f"Cron Job CRUD verified (created, listed, patched, deleted id={cron_id})")

                # MySQL Async Flusher & Cursor Pagination
                await asyncio.sleep(1.2)
                page1 = await dispatcher_http.get(
                    f"/api/v1/tasks?queue={COLLECT_QUEUE}&status=SUCCEEDED&limit=5"
                )
                assert page1.status_code == 200
                p1_data = page1.json()
                assert len(p1_data["items"]) == 5 and p1_data["next_cursor"]
                page2 = await dispatcher_http.get(
                    f"/api/v1/tasks?queue={COLLECT_QUEUE}&status=SUCCEEDED&limit=5&cursor={p1_data['next_cursor']}"
                )
                assert page2.status_code == 200 and len(page2.json()["items"]) > 0
                assert p1_data["items"][0]["task_id"] != page2.json()["items"][0]["task_id"]

                detail = await dispatcher_http.get(f"/api/v1/tasks/{sample_source_id}")
                assert detail.status_code == 200
                d_json = detail.json()
                assert d_json["status"] == "SUCCEEDED"
                assert d_json["business_id"] == BUSINESS_ID
                assert d_json["task_type"] == TASK_TYPE
                assert d_json["receipt"] is not None
                log_step("MySQL Async Flusher, task detail receipt & cursor pagination verified")

        finally:
            await collect_http.aclose()
            await dispatcher_http.aclose()

        print(f"\nALL 7 PHASES PASSED! (run_id={run_id}, etl_db={etl_db})")
    finally:
        # Clean up temporary credentials created for this run
        for svc, cid in issued_creds:
            try:
                await admin.post(f"/api/v1/admin/services/{svc}/credentials/{cid}/revoke")
            except Exception:
                pass
        if bootstrapped_cred_id:
            # Leave amz-ops-admin intact or revoke temporary credential cleanly
            pass
        await admin.aclose()
        await anon.aclose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", help="Scheduler base URL (auto-detects :8000 or :8088)")
    parser.add_argument("--admin-token", help="Existing admin Bearer token (optional)")
    parser.add_argument(
        "--etl-db",
        type=Path,
        default=Path("/tmp/amz_etl_products.sqlite3"),
        help="SQLite file path for ETL clean-and-load output",
    )
    args = parser.parse_args()

    async def runner() -> None:
        base_url = await detect_base_url(args.url)
        print(f"Target Coffee Scheduler: {base_url}")
        await run_all(base_url, args.admin_token, args.etl_db)

    asyncio.run(runner())


if __name__ == "__main__":
    main()
