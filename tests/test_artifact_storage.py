import gzip
import io
import json
from urllib.parse import parse_qs, urlparse

import pytest
from fastapi import HTTPException
from qcloud_cos import CosClientError, CosServiceError

from app.core.config import Settings
from app.schemas.tasks import ArtifactRef
from app.services.artifact_storage import (
    ArtifactStorageService,
    CosArtifactStorage,
)


def _make_settings(**overrides) -> Settings:
    defaults = {
        "_env_file": None,
        "cos_secret_id": "test-secret-id",
        "cos_secret_key": "test-secret-key",
        "cos_bucket": "default-bucket",
        "cos_region": "ap-guangzhou",
        "cos_domain": "",
        "cos_scheme": "https",
        "cos_presign_expires_seconds": 300,
        "cos_preview_max_bytes": 2097152,
    }
    defaults.update(overrides)
    return Settings(**defaults)


class _FakeBody:
    def __init__(self, data: bytes) -> None:
        self._stream = io.BytesIO(data)
        self.closed = False

    def get_raw_stream(self):
        body = self

        class _StreamWrapper:
            def read(self, size=-1):
                return body._stream.read(size)

            def close(self):
                body.closed = True
                body._stream.close()

        return _StreamWrapper()


def _make_service_error(status_code: int, code: str, message: str) -> CosServiceError:
    return CosServiceError(
        "GET",
        {"status_code": status_code, "message": f"<Error><Code>{code}</Code><Message>{message}</Message></Error>"},
        status_code,
    )


def test_resolve_location_plain_path_prefers_meta_region():
    storage = CosArtifactStorage(_make_settings())
    artifact = ArtifactRef(
        storage="cos",
        uri="2027-01-01/ad/item.json.gz",
        meta={"region": "ap-singapore"},
    )
    loc = storage.resolve_location(artifact)
    assert loc.bucket == "default-bucket"
    assert loc.region == "ap-singapore"
    assert loc.key == "2027-01-01/ad/item.json.gz"
    assert loc.filename == "item.json.gz"


def test_resolve_location_cos_scheme_prefers_uri_bucket():
    storage = CosArtifactStorage(_make_settings())
    artifact = ArtifactRef(
        storage="COS",
        uri="cos://override-bucket/path/my%20data.json",
        meta={"bucket": "meta-bucket", "region": "ap-shanghai"},
    )
    loc = storage.resolve_location(artifact)
    assert loc.bucket == "override-bucket"
    assert loc.region == "ap-shanghai"
    assert loc.key == "path/my data.json"
    assert loc.filename == "my data.json"


def test_resolve_location_https_url_extracts_bucket_region_and_key():
    storage = CosArtifactStorage(_make_settings())
    artifact = ArtifactRef(
        storage="cos",
        uri="https://url-bucket-123.cos.ap-beijing.myqcloud.com/reports/2027/summary%201.json.gz",
        meta={"bucket": "meta-bucket", "region": "ap-shanghai"},
    )
    loc = storage.resolve_location(artifact)
    assert loc.bucket == "url-bucket-123"
    assert loc.region == "ap-beijing"
    assert loc.key == "reports/2027/summary 1.json.gz"
    assert loc.filename == "summary 1.json.gz"


def test_resolve_location_missing_bucket_or_region_raises_400():
    storage = CosArtifactStorage(_make_settings(cos_bucket="", cos_region=""))
    with pytest.raises(HTTPException) as exc:
        storage.resolve_location(ArtifactRef(storage="cos", uri="a/b/c.json"))
    assert exc.value.status_code == 400
    assert "bucket" in str(exc.value.detail)
    assert "region" in str(exc.value.detail)

    storage_no_region = CosArtifactStorage(_make_settings(cos_bucket="my-bucket", cos_region=""))
    with pytest.raises(HTTPException) as exc2:
        storage_no_region.resolve_location(ArtifactRef(storage="cos", uri="a/b/c.json"))
    assert exc2.value.status_code == 400
    assert "region" in str(exc2.value.detail)


def test_client_cache_reuses_client_per_region_scheme_domain():
    storage = CosArtifactStorage(_make_settings(cos_domain="cdn.example.com"))
    c1 = storage._get_client("ap-singapore")
    c2 = storage._get_client("ap-singapore")
    c3 = storage._get_client("ap-guangzhou")
    assert c1 is c2
    assert c1 is not c3


def test_presign_download_url_uses_custom_domain_and_no_attachment_override():
    storage = CosArtifactStorage(_make_settings(cos_domain="cdn.example.com"))
    artifact = ArtifactRef(
        storage="cos",
        uri="2027-01-01/advertiser_ad_detail/file.json.gz",
        meta={"region": "ap-singapore"},
    )
    res = storage.presign_download_url(artifact)
    assert res.expires_in_seconds == 300
    assert res.filename == "file.json.gz"
    parsed = urlparse(res.url)
    assert parsed.scheme == "https"
    assert parsed.hostname == "cdn.example.com"
    qs = parse_qs(parsed.query)
    assert "response-content-disposition" not in qs


def test_unconfigured_cos_returns_503():
    storage = CosArtifactStorage(_make_settings(cos_secret_id="", cos_secret_key=""))
    artifact = ArtifactRef(storage="cos", uri="a/b.json")
    with pytest.raises(HTTPException) as exc:
        storage.presign_download_url(artifact)
    assert exc.value.status_code == 503


@pytest.mark.asyncio
async def test_unconfigured_cos_preview_returns_503():
    storage = CosArtifactStorage(_make_settings(cos_secret_id="", cos_secret_key=""))
    artifact = ArtifactRef(storage="cos", uri="a/b.json")
    with pytest.raises(HTTPException) as exc:
        await storage.fetch_preview(artifact)
    assert exc.value.status_code == 503


@pytest.mark.asyncio
async def test_unsupported_storage_returns_400():
    service = ArtifactStorageService(_make_settings())
    artifact = ArtifactRef(storage="s3", uri="s3://bucket/key.json")
    with pytest.raises(HTTPException) as exc1:
        service.presign_download_url(artifact)
    assert exc1.value.status_code == 400
    assert "s3" in str(exc1.value.detail)

    with pytest.raises(HTTPException) as exc2:
        await service.fetch_preview(artifact)
    assert exc2.value.status_code == 400


@pytest.mark.asyncio
async def test_fetch_preview_decompresses_json_gz(monkeypatch):
    storage = CosArtifactStorage(_make_settings())
    payload = {"ok": True, "items": [1, 2, 3]}
    compressed = gzip.compress(json.dumps(payload).encode("utf-8"))
    body = _FakeBody(compressed)

    class _FakeClient:
        def get_object(self, Bucket, Key):
            return {"Content-Type": "application/gzip", "Body": body}

    monkeypatch.setattr(storage, "_get_client", lambda region: _FakeClient())

    res = await storage.fetch_preview(
        ArtifactRef(storage="cos", uri="2027-01-01/report.json.gz", meta={"region": "ap-singapore"})
    )
    assert res.kind == "json"
    assert res.decompressed is True
    assert res.truncated is False
    assert res.json_value == payload
    assert res.filename == "report.json.gz"
    assert body.closed is True


@pytest.mark.asyncio
async def test_fetch_preview_gz_extension_with_plain_json_falls_back(monkeypatch):
    storage = CosArtifactStorage(_make_settings())
    payload = {"plain": "yes"}
    body = _FakeBody(json.dumps(payload).encode("utf-8"))

    class _FakeClient:
        def get_object(self, Bucket, Key):
            return {"Content-Type": "application/json", "Body": body}

    monkeypatch.setattr(storage, "_get_client", lambda region: _FakeClient())

    res = await storage.fetch_preview(ArtifactRef(storage="cos", uri="data/plain.json.gz"))
    assert res.kind == "json"
    assert res.decompressed is False
    assert res.truncated is False
    assert res.json_value == payload
    assert body.closed is True


@pytest.mark.asyncio
async def test_fetch_preview_truncates_oversized_content_and_gzip_bomb(monkeypatch):
    storage = CosArtifactStorage(_make_settings(cos_preview_max_bytes=1024))
    huge_text = "A" * 50000
    compressed = gzip.compress(huge_text.encode("utf-8"))
    body = _FakeBody(compressed)

    class _FakeClient:
        def get_object(self, Bucket, Key):
            return {"Content-Type": "application/gzip", "Body": body}

    monkeypatch.setattr(storage, "_get_client", lambda region: _FakeClient())

    res = await storage.fetch_preview(
        ArtifactRef(storage="cos", uri="logs/big.txt.gz"), max_bytes=1024
    )
    assert res.kind == "text"
    assert res.decompressed is True
    assert res.truncated is True
    assert res.size_bytes == 1024
    assert res.text_value == "A" * 1024
    assert res.message
    assert body.closed is True


@pytest.mark.asyncio
async def test_fetch_preview_non_utf8_returns_unsupported(monkeypatch):
    storage = CosArtifactStorage(_make_settings())
    body = _FakeBody(b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\xff\xfe\xfd")

    class _FakeClient:
        def get_object(self, Bucket, Key):
            return {"Content-Type": "image/png", "Body": body}

    monkeypatch.setattr(storage, "_get_client", lambda region: _FakeClient())

    res = await storage.fetch_preview(ArtifactRef(storage="cos", uri="img/shot.png"))
    assert res.kind == "unsupported"
    assert res.message
    assert body.closed is True


@pytest.mark.asyncio
async def test_fetch_preview_cos_errors_mapped(monkeypatch):
    storage = CosArtifactStorage(_make_settings())

    class _NotFoundClient:
        def get_object(self, Bucket, Key):
            raise _make_service_error(404, "NoSuchKey", "The specified key does not exist.")

    monkeypatch.setattr(storage, "_get_client", lambda region: _NotFoundClient())
    with pytest.raises(HTTPException) as exc404:
        await storage.fetch_preview(ArtifactRef(storage="cos", uri="missing.json"))
    assert exc404.value.status_code == 404

    class _ServerErrorClient:
        def get_object(self, Bucket, Key):
            raise CosClientError("network timeout")

    monkeypatch.setattr(storage, "_get_client", lambda region: _ServerErrorClient())
    with pytest.raises(HTTPException) as exc502:
        await storage.fetch_preview(ArtifactRef(storage="cos", uri="error.json"))
    assert exc502.value.status_code == 502
