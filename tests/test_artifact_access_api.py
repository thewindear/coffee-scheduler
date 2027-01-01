import asyncio
from pathlib import PurePosixPath

import pytest

from app.schemas.artifacts import ArtifactDownloadUrlResponse, ArtifactPreviewResponse
from app.schemas.tasks import ArtifactRef
from app.services.artifact_storage import ArtifactStorageService
from tests.conftest import seed_service


class _FakeCosProvider:
    def __init__(self, *, configured: bool = True) -> None:
        self.configured = configured
        self.presign_calls: list[ArtifactRef] = []
        self.preview_calls: list[ArtifactRef] = []

    def is_configured(self) -> bool:
        return self.configured

    def presign_download_url(self, artifact: ArtifactRef) -> ArtifactDownloadUrlResponse:
        from fastapi import HTTPException

        if not self.configured:
            raise HTTPException(status_code=503, detail="COS artifact storage is not configured")
        self.presign_calls.append(artifact)
        filename = PurePosixPath(artifact.uri.lstrip("/")).name or artifact.uri
        return ArtifactDownloadUrlResponse(
            url=f"https://signed.example.com/{artifact.uri.lstrip('/')}",
            expires_in_seconds=300,
            filename=filename,
        )

    async def fetch_preview(
        self, artifact: ArtifactRef, max_bytes: int | None = None
    ) -> ArtifactPreviewResponse:
        from fastapi import HTTPException

        if not self.configured:
            raise HTTPException(status_code=503, detail="COS artifact storage is not configured")
        self.preview_calls.append(artifact)
        filename = PurePosixPath(artifact.uri.lstrip("/")).name or artifact.uri
        if artifact.uri.endswith(".bin"):
            return ArtifactPreviewResponse(
                kind="unsupported",
                filename=filename,
                size_bytes=16,
                message="Binary artifact cannot be previewed",
            )
        if artifact.uri.endswith(".big.txt"):
            return ArtifactPreviewResponse(
                kind="text",
                filename=filename,
                truncated=True,
                size_bytes=1024,
                text_value="A" * 64,
                message="Truncated",
            )
        return ArtifactPreviewResponse(
            kind="json",
            filename=filename,
            decompressed=artifact.uri.endswith(".gz"),
            truncated=False,
            size_bytes=42,
            json_value={"ok": True, "uri": artifact.uri, "meta": artifact.meta},
        )


@pytest.mark.asyncio
async def test_openapi_registers_artifact_routes(app_bundle):
    _app, client, _redis, _engine = app_bundle
    resp = await client.get("/openapi.json")
    assert resp.status_code == 200
    paths = resp.json()["paths"]
    assert "/api/v1/tasks/{task_id}/artifacts/download-url" in paths
    assert "/api/v1/tasks/{task_id}/artifacts/preview" in paths
    assert "/api/v1/events/{event_id}/artifacts/download-url" in paths
    assert "/api/v1/events/{event_id}/artifacts/preview" in paths


@pytest.mark.asyncio
async def test_task_artifacts_download_and_preview_all_locations(app_bundle):
    app, client, _redis, _engine = app_bundle
    fake_cos = _FakeCosProvider(configured=True)
    app.state.artifact_storage = ArtifactStorageService(
        app.state.settings, providers={"cos": fake_cos}
    )

    payload_artifact = {
        "storage": "cos",
        "uri": "2027-01-01/payload/input.json.gz",
        "meta": {"region": "ap-singapore"},
    }
    receipt_artifact = {
        "storage": "cos",
        "uri": "2027-01-01/receipt/output.json.gz",
        "meta": {"bucket": "receipt-bucket", "region": "ap-guangzhou"},
    }
    emit_event_artifact = {
        "storage": "cos",
        "uri": "2027-01-01/emit/event_out.big.txt",
        "meta": {"region": "ap-shanghai"},
    }
    unsupported_artifact = {
        "storage": "s3",
        "uri": "s3://other-bucket/data.json",
        "meta": {},
    }

    evt_type_resp = await client.put(
        "/api/v1/admin/event-types/biz-a/artifact.ready",
        json={"enabled": True},
    )
    assert evt_type_resp.status_code == 200

    submit_resp = await client.post(
        "/api/v1/tasks",
        json={
            "queue": "artifact-test-q",
            "payload": {"artifacts": [payload_artifact, unsupported_artifact]},
            "business_id": "biz-a",
        },
    )
    assert submit_resp.status_code == 200
    task_id = submit_resp.json()["task_id"]

    pull_resp = await client.post(
        "/api/v1/tasks/pull",
        json={"queue": "artifact-test-q", "worker_id": "w-1", "batch_size": 1},
    )
    assert pull_resp.status_code == 200
    pulled = pull_resp.json()["tasks"][0]

    ack_resp = await client.post(
        f"/api/v1/tasks/{task_id}/ack",
        json={
            "queue": "artifact-test-q",
            "worker_id": "w-1",
            "lease_generation": pulled["lease_generation"],
            "artifacts": [receipt_artifact],
            "emit_event": {
                "event_type": "artifact.ready",
                "artifacts": [emit_event_artifact],
            },
        },
    )
    assert ack_resp.status_code == 200
    event_id = ack_resp.json()["event_id"]
    await asyncio.sleep(0.1)

    # 1. payload.artifacts download-url & preview (case-insensitive storage)
    dl_payload = await client.post(
        f"/api/v1/tasks/{task_id}/artifacts/download-url",
        json={"storage": "COS", "uri": payload_artifact["uri"]},
    )
    assert dl_payload.status_code == 200
    assert dl_payload.json()["filename"] == "input.json.gz"
    assert dl_payload.json()["expires_in_seconds"] == 300
    assert fake_cos.presign_calls[-1].meta == {"region": "ap-singapore"}

    pv_payload = await client.post(
        f"/api/v1/tasks/{task_id}/artifacts/preview",
        json={"storage": "cos", "uri": payload_artifact["uri"]},
    )
    assert pv_payload.status_code == 200
    assert pv_payload.json()["kind"] == "json"
    assert pv_payload.json()["decompressed"] is True

    # 2. receipt.artifacts download-url
    dl_receipt = await client.post(
        f"/api/v1/tasks/{task_id}/artifacts/download-url",
        json={"storage": "cos", "uri": receipt_artifact["uri"]},
    )
    assert dl_receipt.status_code == 200
    assert dl_receipt.json()["filename"] == "output.json.gz"
    assert fake_cos.presign_calls[-1].meta == {
        "bucket": "receipt-bucket",
        "region": "ap-guangzhou",
    }

    # 3. receipt.emit_event.artifacts preview (truncated text)
    pv_emit = await client.post(
        f"/api/v1/tasks/{task_id}/artifacts/preview",
        json={"storage": "cos", "uri": emit_event_artifact["uri"]},
    )
    assert pv_emit.status_code == 200
    assert pv_emit.json()["kind"] == "text"
    assert pv_emit.json()["truncated"] is True

    # 4. Unsupported storage returns 400
    bad_storage = await client.post(
        f"/api/v1/tasks/{task_id}/artifacts/download-url",
        json={"storage": "s3", "uri": unsupported_artifact["uri"]},
    )
    assert bad_storage.status_code == 400

    # 5. Cross-task / forged URI returns 404 without calling provider
    calls_before = len(fake_cos.presign_calls)
    forged = await client.post(
        f"/api/v1/tasks/{task_id}/artifacts/download-url",
        json={"storage": "cos", "uri": "2027-01-01/forged/secret.json"},
    )
    assert forged.status_code == 404
    assert len(fake_cos.presign_calls) == calls_before

    # 6. Event artifacts endpoints work for emitted event
    ev_dl = await client.post(
        f"/api/v1/events/{event_id}/artifacts/download-url",
        json={"storage": "cos", "uri": emit_event_artifact["uri"]},
    )
    assert ev_dl.status_code == 200
    assert ev_dl.json()["filename"] == "event_out.big.txt"

    ev_forged = await client.post(
        f"/api/v1/events/{event_id}/artifacts/preview",
        json={"storage": "cos", "uri": "2027-01-01/other/secret.json"},
    )
    assert ev_forged.status_code == 404

    # 7. Unconfigured COS returns 503
    fake_cos.configured = False
    unconf = await client.post(
        f"/api/v1/tasks/{task_id}/artifacts/download-url",
        json={"storage": "cos", "uri": payload_artifact["uri"]},
    )
    assert unconf.status_code == 503

    unconf_ev = await client.post(
        f"/api/v1/events/{event_id}/artifacts/preview",
        json={"storage": "cos", "uri": emit_event_artifact["uri"]},
    )
    assert unconf_ev.status_code == 503

    # 8. Unauthorized service (missing task_read) gets 403
    fake_cos.configured = True
    _, no_perm_headers = await seed_service(app, "no-read-svc", business="biz-a", grants=())
    resp_403 = await client.post(
        f"/api/v1/tasks/{task_id}/artifacts/download-url",
        json={"storage": "cos", "uri": payload_artifact["uri"]},
        headers=no_perm_headers,
    )
    assert resp_403.status_code == 403

    # 9. Missing task / event gets 404
    missing_task = await client.post(
        "/api/v1/tasks/non-existent-task/artifacts/download-url",
        json={"storage": "cos", "uri": payload_artifact["uri"]},
    )
    assert missing_task.status_code == 404

    missing_event = await client.post(
        "/api/v1/events/non-existent-event/artifacts/preview",
        json={"storage": "cos", "uri": emit_event_artifact["uri"]},
    )
    assert missing_event.status_code == 404
