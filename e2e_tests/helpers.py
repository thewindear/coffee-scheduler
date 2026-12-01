import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI

REPO_ROOT: Path = Path(__file__).resolve().parent.parent
APP_DIR: Path = REPO_ROOT / "app"
WEB_DIR: Path = REPO_ROOT / "web"
WEB_SRC_DIR: Path = WEB_DIR / "src"
WEB_DIST_DIR: Path = WEB_DIR / "dist"
OPENSPEC_DIR: Path = REPO_ROOT / "openspec"
DOCKERFILE_PATH: Path = REPO_ROOT / "Dockerfile"


async def submit_task(
    client: httpx.AsyncClient,
    *,
    headers: dict[str, str] | None = None,
    queue: str | None = None,
    task_type: str | None = None,
    payload: dict[str, Any] | None = None,
    **extra: Any,
) -> dict[str, Any]:
    body: dict[str, Any] = {"payload": {} if payload is None else payload, **extra}
    if queue is not None:
        body["queue"] = queue
    if task_type is not None:
        body["task_type"] = task_type
    resp = await client.post("/api/v1/tasks", json=body, headers=headers)
    assert resp.status_code == 200, f"submit_task failed: {resp.status_code} {resp.text}"
    return resp.json()


async def pull_tasks(
    client: httpx.AsyncClient,
    *,
    queue: str,
    worker_id: str,
    batch_size: int = 10,
    headers: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    resp = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": queue, "worker_id": worker_id, "batch_size": batch_size},
        headers=headers,
    )
    assert resp.status_code == 200, f"pull_tasks failed: {resp.status_code} {resp.text}"
    return resp.json()["tasks"]


async def ack_task(
    client: httpx.AsyncClient,
    task_id: str,
    *,
    queue: str,
    worker_id: str,
    lease_generation: int = 1,
    summary: dict[str, Any] | None = None,
    artifacts: list[dict[str, Any]] | None = None,
    extra: dict[str, Any] | None = None,
    processing_result: dict[str, Any] | None = None,
    duration_ms: int | None = None,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "queue": queue,
        "worker_id": worker_id,
        "lease_generation": lease_generation,
    }
    if summary is not None:
        body["summary"] = summary
    if artifacts is not None:
        body["artifacts"] = artifacts
    if extra is not None:
        body["extra"] = extra
    if processing_result is not None:
        body["processing_result"] = processing_result
    if duration_ms is not None:
        body["duration_ms"] = duration_ms
    resp = await client.post(f"/api/v1/tasks/{task_id}/ack", json=body, headers=headers)
    assert resp.status_code == 200, f"ack_task failed: {resp.status_code} {resp.text}"
    return resp.json()


async def nack_task(
    client: httpx.AsyncClient,
    task_id: str,
    *,
    queue: str,
    worker_id: str,
    lease_generation: int = 1,
    error_code: str = "EXECUTION_ERROR",
    error_message: str = "simulated failure",
    retryable: bool = False,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    resp = await client.post(
        f"/api/v1/tasks/{task_id}/nack",
        json={
            "queue": queue,
            "worker_id": worker_id,
            "lease_generation": lease_generation,
            "error_code": error_code,
            "error_message": error_message,
            "retryable": retryable,
        },
        headers=headers,
    )
    assert resp.status_code == 200, f"nack_task failed: {resp.status_code} {resp.text}"
    return resp.json()


async def heartbeat_leased_task(
    client: httpx.AsyncClient,
    task_id: str,
    *,
    queue: str,
    worker_id: str,
    lease_generation: int = 1,
    extend_seconds: int | None = None,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "queue": queue,
        "worker_id": worker_id,
        "lease_generation": lease_generation,
    }
    if extend_seconds is not None:
        body["extend_seconds"] = extend_seconds
    resp = await client.post(f"/api/v1/tasks/{task_id}/heartbeat", json=body, headers=headers)
    assert resp.status_code == 200, (
        f"heartbeat_leased_task failed: {resp.status_code} {resp.text}"
    )
    return resp.json()


async def register_worker_heartbeat(
    client: httpx.AsyncClient,
    *,
    queue: str,
    worker_id: str,
    headers: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    return await pull_tasks(
        client,
        queue=queue,
        worker_id=worker_id,
        batch_size=1,
        headers=headers,
    )


async def _pull_until_task(
    client: httpx.AsyncClient,
    *,
    queue: str,
    task_id: str,
    worker_id: str,
    batch_size: int = 100,
    headers: dict[str, str] | None = None,
    max_pulls: int = 100,
) -> dict[str, Any]:
    """Pull up to ``batch_size`` tasks per iteration until ``task_id`` is leased."""
    for _ in range(max_pulls):
        pulled_list = await pull_tasks(
            client,
            queue=queue,
            worker_id=worker_id,
            batch_size=batch_size,
            headers=headers,
        )
        if not pulled_list:
            break
        match = next((item for item in pulled_list if item["task_id"] == task_id), None)
        if match is not None:
            return match
    raise AssertionError(f"Submitted task {task_id} was not pulled from {queue}")


async def complete_normal_task(
    app: FastAPI,
    client: httpx.AsyncClient,
    *,
    queue: str,
    worker_id: str = "w-1",
    payload: dict[str, Any] | None = None,
    summary: dict[str, Any] | None = None,
    priority: int = 5,
    batch_size: int = 100,
    submit_headers: dict[str, str] | None = None,
    pull_headers: dict[str, str] | None = None,
    drain: bool = True,
    **submit_extra: Any,
) -> dict[str, Any]:
    """Submit a normal task, pull until it is leased, and ack it as SUCCEEDED.

    Note: Pulling from ``queue`` also leases any pre-existing ``READY`` tasks of
    ``>= priority`` on the same queue. Callers wanting an untouched queue should
    use an isolated queue name or pass a strictly higher ``priority``.
    """
    sub = await submit_task(
        client,
        headers=submit_headers,
        queue=queue,
        payload=payload,
        priority=priority,
        **submit_extra,
    )
    pulled = await _pull_until_task(
        client,
        queue=queue,
        task_id=sub["task_id"],
        worker_id=worker_id,
        batch_size=batch_size,
        headers=pull_headers,
    )
    ack = await ack_task(
        client,
        sub["task_id"],
        queue=queue,
        worker_id=worker_id,
        lease_generation=pulled["lease_generation"],
        summary=summary,
        headers=pull_headers,
    )
    if drain:
        await app.state.flusher.drain_once()
    return {"task_id": sub["task_id"], "submit": sub, "pulled": pulled, "ack": ack}


async def send_task_to_dlq(
    app: FastAPI,
    client: httpx.AsyncClient,
    *,
    queue: str,
    worker_id: str = "w-dlq",
    payload: dict[str, Any] | None = None,
    priority: int = 5,
    batch_size: int = 100,
    error_code: str = "FATAL_ERROR",
    error_message: str = "dead letter test",
    submit_headers: dict[str, str] | None = None,
    pull_headers: dict[str, str] | None = None,
    drain: bool = True,
    **submit_extra: Any,
) -> dict[str, Any]:
    """Submit a normal task, pull until it is leased, and nack it as DEAD (DLQ).

    Note: Pulling from ``queue`` also leases any pre-existing ``READY`` tasks of
    ``>= priority`` on the same queue. Callers wanting an untouched queue should
    use an isolated queue name or pass a strictly higher ``priority``.
    """
    sub = await submit_task(
        client,
        headers=submit_headers,
        queue=queue,
        payload=payload,
        priority=priority,
        **submit_extra,
    )
    pulled = await _pull_until_task(
        client,
        queue=queue,
        task_id=sub["task_id"],
        worker_id=worker_id,
        batch_size=batch_size,
        headers=pull_headers,
    )
    nack = await nack_task(
        client,
        sub["task_id"],
        queue=queue,
        worker_id=worker_id,
        lease_generation=pulled["lease_generation"],
        error_code=error_code,
        error_message=error_message,
        retryable=False,
        headers=pull_headers,
    )
    assert nack["outcome"] == "DEAD", f"Expected DEAD outcome, got {nack}"
    if drain:
        await app.state.flusher.drain_once()
    return {"task_id": sub["task_id"], "submit": sub, "pulled": pulled, "nack": nack}


async def seed_source_and_dispatch(
    app: FastAPI,
    client: httpx.AsyncClient,
    *,
    task_type: str,
    business_id: str | None = None,
    payload: dict[str, Any] | None = None,
    summary: dict[str, Any] | None = None,
    artifacts: list[dict[str, Any]] | None = None,
    recipient_services: list[str] | None = None,
    worker_id: str = "src-w1",
    priority: int = 5,
    batch_size: int = 100,
    submit_headers: dict[str, str] | None = None,
    pull_headers: dict[str, str] | None = None,
    dispatch: bool = True,
    **submit_extra: Any,
) -> dict[str, Any]:
    """Submit a source task, pull until it is leased, ack it, and optionally dispatch.

    Note: Pulling from the task type's source queue also leases any pre-existing
    ``READY`` tasks of ``>= priority`` on the same queue. Callers wanting an
    untouched queue should use an isolated queue or pass a strictly higher
    ``priority``.
    """
    extra = dict(submit_extra)
    if business_id is not None:
        extra["business_id"] = business_id
    if recipient_services is not None:
        extra["recipient_services"] = recipient_services
    sub = await submit_task(
        client,
        headers=submit_headers,
        task_type=task_type,
        payload=payload,
        priority=priority,
        **extra,
    )
    source_queue = sub["queue"]
    pulled = await _pull_until_task(
        client,
        queue=source_queue,
        task_id=sub["task_id"],
        worker_id=worker_id,
        batch_size=batch_size,
        headers=pull_headers,
    )
    ack = await ack_task(
        client,
        sub["task_id"],
        queue=source_queue,
        worker_id=worker_id,
        lease_generation=pulled["lease_generation"],
        summary=summary,
        artifacts=artifacts,
        headers=pull_headers,
    )
    dispatched_count = 0
    if dispatch:
        dispatched_count = await app.state.delivery_dispatcher.dispatch_once()
    return {
        "task_id": sub["task_id"],
        "queue": source_queue,
        "submit": sub,
        "pulled": pulled,
        "ack": ack,
        "dispatched_count": dispatched_count,
    }


async def upsert_task_type(
    client: httpx.AsyncClient,
    business_id: str,
    task_type: str,
    *,
    queue: str,
    delivery_enabled: bool = True,
    default_services: list[dict[str, Any]] | None = None,
    shared_grants: list[dict[str, Any]] | None = None,
    artifact_retention_seconds: int | None = None,
    e2e_timeout_seconds: int | None = None,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "queue": queue,
        "delivery_enabled": delivery_enabled,
        "default_services": [] if default_services is None else default_services,
        "shared_grants": [] if shared_grants is None else shared_grants,
    }
    if artifact_retention_seconds is not None:
        body["artifact_retention_seconds"] = artifact_retention_seconds
    if e2e_timeout_seconds is not None:
        body["e2e_timeout_seconds"] = e2e_timeout_seconds
    resp = await client.put(
        f"/api/v1/admin/task-types/{business_id}/{task_type}",
        json=body,
        headers=headers,
    )
    assert resp.status_code == 200, f"upsert_task_type failed: {resp.status_code} {resp.text}"
    return resp.json()


async def create_subscription(
    client: httpx.AsyncClient,
    *,
    business_id: str,
    task_type: str,
    recipient_service: str,
    step: str,
    queue: str,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    resp = await client.post(
        "/api/v1/admin/subscriptions",
        json={
            "business_id": business_id,
            "task_type": task_type,
            "recipient_service": recipient_service,
            "step": step,
            "queue": queue,
        },
        headers=headers,
    )
    assert resp.status_code == 201, f"create_subscription failed: {resp.status_code} {resp.text}"
    return resp.json()


async def create_cron_job(
    client: httpx.AsyncClient,
    *,
    name: str,
    queue: str,
    cron_expr: str = "0 2 * * *",
    payload: dict[str, Any] | None = None,
    priority: int = 5,
    enabled: bool = True,
    business_id: str | None = None,
    max_retries: int = 3,
    lease_seconds: int = 60,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "name": name,
        "queue": queue,
        "cron_expr": cron_expr,
        "payload": {} if payload is None else payload,
        "priority": priority,
        "enabled": enabled,
        "max_retries": max_retries,
        "lease_seconds": lease_seconds,
    }
    if business_id is not None:
        body["business_id"] = business_id
    resp = await client.post("/api/v1/cron-jobs", json=body, headers=headers)
    assert resp.status_code == 201, f"create_cron_job failed: {resp.status_code} {resp.text}"
    return resp.json()


def run_node_script(js_code: str, *, timeout: float = 15.0) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "NODE_PATH": str(WEB_DIR / "node_modules")}
    return subprocess.run(
        ["node", "-e", js_code],
        cwd=WEB_DIR,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def run_node_json(js_code: str, *, timeout: float = 15.0) -> Any:
    proc = run_node_script(js_code, timeout=timeout)
    assert proc.returncode == 0, f"Node script failed ({proc.returncode}): {proc.stderr}"
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise AssertionError(
            f"Node script did not emit valid JSON: {proc.stdout!r}\nstderr: {proc.stderr}"
        ) from exc


_TS_COMMENT_OR_STRING_RE = re.compile(
    r"""
    (?P<string>'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|`(?:\\.|[^`\\])*`)
    | (?P<comment>//[^\n]*|/\*[\s\S]*?\*/)
    """,
    re.VERBOSE,
)


def strip_ts_comments(source: str) -> str:
    """Strip TypeScript ``//`` and ``/* ... */`` comments while preserving string literals."""
    return _TS_COMMENT_OR_STRING_RE.sub(
        lambda m: m.group("string") if m.group("string") is not None else " ",
        source,
    )


def _extract_create_route_blocks(router_text: str) -> list[str]:
    stripped = strip_ts_comments(router_text)
    blocks: list[str] = []
    for match in re.finditer(r"\bcreateRoute\s*\(\s*\{", stripped):
        start = match.end() - 1
        depth = 0
        in_quote: str | None = None
        escaped = False
        for idx in range(start, len(stripped)):
            ch = stripped[idx]
            if in_quote is not None:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == in_quote:
                    in_quote = None
                continue
            if ch in ("'", '"', "`"):
                in_quote = ch
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    blocks.append(stripped[start : idx + 1])
                    break
    return blocks


def assert_route_wired(router_text: str, route_path: str, component_name: str) -> None:
    """Assert that a ``createRoute({ ... })`` block wires ``route_path`` to ``component_name``."""
    path_pattern = re.compile(rf"""\bpath\s*:\s*(['"]){re.escape(route_path)}\1""")
    comp_pattern = re.compile(
        rf"\bcomponent\s*:\s*(?:{re.escape(component_name)}\b"
        rf"|\(\s*\)\s*=>[\s\S]{{0,80}}?<{re.escape(component_name)}\b)"
    )
    matching_blocks = [b for b in _extract_create_route_blocks(router_text) if path_pattern.search(b)]
    assert matching_blocks, f"No createRoute({{ path: {route_path!r} }}) block found in router.tsx"
    assert any(comp_pattern.search(b) for b in matching_blocks), (
        f"{route_path!r} route in router.tsx must be wired to {component_name}"
    )


def read_frontend_file(rel_path: str | Path) -> str:
    path = WEB_DIR / rel_path
    assert path.is_file(), f"Missing frontend deliverable: {path}"
    return path.read_text(encoding="utf-8")


def read_feature_sources(feature_dir: str) -> dict[str, str]:
    base = WEB_SRC_DIR / "features" / feature_dir
    assert base.is_dir(), f"Missing frontend feature directory: {base}"
    files = sorted(
        [*base.rglob("*.ts"), *base.rglob("*.tsx")],
        key=lambda p: str(p),
    )
    assert files, f"No TypeScript source files found in {base}"
    return {str(p.relative_to(WEB_DIR)): p.read_text(encoding="utf-8") for p in files}


def load_i18n_dict(locale: str) -> dict[str, Any]:
    path = WEB_SRC_DIR / "i18n" / f"{locale}.json"
    assert path.is_file(), f"Missing i18n dictionary: {path}"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise AssertionError(f"Invalid JSON in {path}: {exc}") from exc
    assert isinstance(data, dict), f"Expected JSON object in {path}"
    return data


def flatten_i18n_keys(data: dict[str, Any], prefix: str = "") -> dict[str, str]:
    flat: dict[str, str] = {}
    for key, value in data.items():
        full_key = f"{prefix}.{key}" if prefix else key
        if isinstance(value, dict):
            flat.update(flatten_i18n_keys(value, full_key))
        elif isinstance(value, str):
            flat[full_key] = value
        else:
            raise AssertionError(
                f"Unexpected non-string i18n value at {full_key!r}: {type(value).__name__}"
            )
    return flat


def frontend_bundle_check(dist_dir: Path | None = None) -> dict[str, Any]:
    target = dist_dir or WEB_DIST_DIR
    index_path = target / "index.html"
    assert index_path.is_file(), f"Missing built index.html: {index_path}"
    html = index_path.read_text(encoding="utf-8")
    js_assets = re.findall(r"""src=["'](/assets/[^"']+\.js)["']""", html)
    css_assets = re.findall(r"""href=["'](/assets/[^"']+\.css)["']""", html)
    assert js_assets, f"No /assets/*.js reference found in {index_path}"
    for rel in [*js_assets, *css_assets]:
        asset_file = target / rel.lstrip("/")
        assert asset_file.is_file(), f"Referenced asset missing: {asset_file}"
        assert asset_file.stat().st_size > 0, f"Referenced asset is empty: {asset_file}"
    return {
        "index_html": html,
        "js_assets": js_assets,
        "css_assets": css_assets,
        "dist_dir": target,
    }


def run_frontend_typecheck(timeout: float = 60.0) -> list[subprocess.CompletedProcess[str]]:
    tsc_bin = WEB_DIR / "node_modules" / ".bin" / "tsc"
    assert tsc_bin.exists(), f"Missing tsc binary: {tsc_bin}"
    results: list[subprocess.CompletedProcess[str]] = []
    for tsconfig in ("tsconfig.app.json", "tsconfig.node.json"):
        proc = subprocess.run(
            [str(tsc_bin), "-p", tsconfig, "--noEmit"],
            cwd=WEB_DIR,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        results.append(proc)
    return results


def run_vite_build(out_dir: Path, timeout: float = 60.0) -> subprocess.CompletedProcess[str]:
    vite_bin = WEB_DIR / "node_modules" / ".bin" / "vite"
    assert vite_bin.exists(), f"Missing vite binary: {vite_bin}"
    return subprocess.run(
        [str(vite_bin), "build", "--outDir", str(out_dir)],
        cwd=WEB_DIR,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
