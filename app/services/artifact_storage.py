import asyncio
import codecs
import json
import re
import threading
import zlib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, Protocol
from urllib.parse import unquote, urlparse

from fastapi import HTTPException
from pydantic import ValidationError
from qcloud_cos import CosClientError, CosConfig, CosS3Client, CosServiceError

from app.core.config import Settings
from app.schemas.artifacts import ArtifactDownloadUrlResponse, ArtifactPreviewResponse
from app.schemas.tasks import ArtifactRef, TaskDetailResponse

_COS_HOST_RE = re.compile(
    r"^(?P<bucket>.+)\.cos\.(?P<region>[^.]+)\.myqcloud\.com$",
    re.IGNORECASE,
)
_CHUNK_SIZE = 64 * 1024
_GZIP_MAGIC = b"\x1f\x8b"


@dataclass(frozen=True)
class CosObjectLocation:
    bucket: str
    region: str
    key: str
    filename: str


class ArtifactStorageProvider(Protocol):
    def is_configured(self) -> bool: ...

    def presign_download_url(self, artifact: ArtifactRef) -> ArtifactDownloadUrlResponse: ...

    async def fetch_preview(
        self, artifact: ArtifactRef, max_bytes: int | None = None
    ) -> ArtifactPreviewResponse: ...


def _parse_artifact_list(raw: Any) -> list[ArtifactRef]:
    if not isinstance(raw, list):
        return []
    items: list[ArtifactRef] = []
    for entry in raw:
        if isinstance(entry, ArtifactRef):
            items.append(entry)
        elif isinstance(entry, dict):
            try:
                items.append(ArtifactRef.model_validate(entry))
            except ValidationError:
                continue
    return items


def extract_task_artifacts(task: TaskDetailResponse) -> list[ArtifactRef]:
    """Safely extract artifact references from a task's payload and receipt."""
    items: list[ArtifactRef] = []
    if isinstance(task.payload, dict):
        items.extend(_parse_artifact_list(task.payload.get("artifacts")))
    if isinstance(task.receipt, dict):
        items.extend(_parse_artifact_list(task.receipt.get("artifacts")))
        emit_event = task.receipt.get("emit_event")
        if isinstance(emit_event, dict):
            items.extend(_parse_artifact_list(emit_event.get("artifacts")))
    return items


def find_owned_artifact(
    candidates: Sequence[ArtifactRef], storage: str, uri: str
) -> ArtifactRef:
    """Match (storage, uri) against server-stored artifacts and return the owned ArtifactRef."""
    target_storage = storage.strip().lower()
    for candidate in candidates:
        if candidate.storage.strip().lower() == target_storage and candidate.uri == uri:
            return candidate
    raise HTTPException(
        status_code=404,
        detail="Artifact not found on target resource",
    )


def _decode_truncated_utf8(data: bytes) -> str | None:
    decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")
    try:
        return decoder.decode(data, final=False)
    except UnicodeDecodeError:
        return None


def _build_preview_response(
    *,
    data: bytes,
    filename: str,
    content_type: str | None,
    decompressed: bool,
    truncated: bool,
) -> ArtifactPreviewResponse:
    if truncated:
        decoded = _decode_truncated_utf8(data)
        if decoded is None:
            return ArtifactPreviewResponse(
                kind="unsupported",
                filename=filename,
                content_type=content_type,
                decompressed=decompressed,
                truncated=True,
                size_bytes=len(data),
                message="Binary or non-UTF-8 artifact cannot be previewed inline. Please download the original file.",
            )
        return ArtifactPreviewResponse(
            kind="text",
            filename=filename,
            content_type=content_type,
            decompressed=decompressed,
            truncated=True,
            size_bytes=len(data),
            text_value=decoded,
            message="Content exceeds preview size limit and has been truncated. Please download the original file to view all content.",
        )

    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return ArtifactPreviewResponse(
            kind="unsupported",
            filename=filename,
            content_type=content_type,
            decompressed=decompressed,
            truncated=False,
            size_bytes=len(data),
            message="Binary or non-UTF-8 artifact cannot be previewed inline. Please download the original file.",
        )

    try:
        parsed = json.loads(text)
    except ValueError:
        return ArtifactPreviewResponse(
            kind="text",
            filename=filename,
            content_type=content_type,
            decompressed=decompressed,
            truncated=False,
            size_bytes=len(data),
            text_value=text,
        )

    return ArtifactPreviewResponse(
        kind="json",
        filename=filename,
        content_type=content_type,
        decompressed=decompressed,
        truncated=False,
        size_bytes=len(data),
        json_value=parsed,
    )


def _read_stream_with_limits(
    raw_stream: Any,
    *,
    filename: str,
    limit: int,
    raw_limit: int,
) -> tuple[bytes, bool, bool]:
    """Read stream with automatic gzip detection/decompression and output/raw byte caps.

    Returns (data_bytes, decompressed, truncated).
    """
    out = bytearray()
    raw_read = 0
    decompressed = False
    truncated = False

    first_chunk = raw_stream.read(_CHUNK_SIZE)
    if not first_chunk:
        return b"", False, False

    raw_read += len(first_chunk)
    is_gz_magic = first_chunk.startswith(_GZIP_MAGIC)
    is_gz_ext = filename.lower().endswith(".gz")
    use_gzip = is_gz_magic or is_gz_ext

    if use_gzip:
        decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        try:
            produced = decompressor.decompress(first_chunk, max_length=limit + 1)
            out.extend(produced)
            decompressed = True
            if len(out) > limit or decompressor.unconsumed_tail:
                truncated = True
        except zlib.error:
            if not is_gz_magic:
                # Declared .gz filename but content is not valid gzip: fall back to raw stream.
                use_gzip = False
                decompressed = False
                out.clear()
                if len(first_chunk) > limit:
                    out.extend(first_chunk[:limit])
                    truncated = True
                else:
                    out.extend(first_chunk)
            else:
                raise HTTPException(
                    status_code=502,
                    detail="Failed to decompress gzip artifact stream",
                ) from None

        if use_gzip and not truncated:
            while not truncated:
                if raw_read >= raw_limit:
                    truncated = True
                    break
                to_read = min(_CHUNK_SIZE, raw_limit - raw_read)
                chunk = raw_stream.read(to_read)
                if not chunk:
                    try:
                        remaining = limit + 1 - len(out)
                        tail = decompressor.flush(max(remaining, 0))
                        out.extend(tail)
                        if len(out) > limit:
                            truncated = True
                    except zlib.error:
                        raise HTTPException(
                            status_code=502,
                            detail="Failed to decompress gzip artifact stream",
                        ) from None
                    break
                raw_read += len(chunk)
                try:
                    remaining = limit + 1 - len(out)
                    produced = decompressor.decompress(chunk, max_length=max(remaining, 0))
                    out.extend(produced)
                    if len(out) > limit or decompressor.unconsumed_tail:
                        truncated = True
                        break
                except zlib.error:
                    raise HTTPException(
                        status_code=502,
                        detail="Failed to decompress gzip artifact stream",
                    ) from None
    else:
        if len(first_chunk) > limit:
            out.extend(first_chunk[:limit])
            truncated = True
        else:
            out.extend(first_chunk)

        while not truncated:
            if raw_read >= raw_limit:
                truncated = True
                break
            remaining = limit + 1 - len(out)
            to_read = min(_CHUNK_SIZE, remaining, raw_limit - raw_read)
            chunk = raw_stream.read(to_read)
            if not chunk:
                break
            raw_read += len(chunk)
            out.extend(chunk)
            if len(out) > limit:
                truncated = True
                break

    if truncated and len(out) > limit:
        data = bytes(out[:limit])
    else:
        data = bytes(out)
    return data, decompressed, truncated


class CosArtifactStorage:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._clients: dict[tuple[str, str, str], CosS3Client] = {}
        self._clients_lock = threading.Lock()

    def is_configured(self) -> bool:
        return bool(self.settings.cos_secret_id.strip() and self.settings.cos_secret_key.strip())

    def resolve_location(self, artifact: ArtifactRef) -> CosObjectLocation:
        uri = artifact.uri.strip()
        if not uri:
            raise HTTPException(status_code=400, detail="Invalid COS artifact URI: empty value")

        uri_bucket: str | None = None
        uri_region: str | None = None

        if uri.startswith("cos://"):
            parsed = urlparse(uri)
            uri_bucket = parsed.netloc.strip() or None
            key = unquote(parsed.path.lstrip("/"))
        elif uri.startswith(("http://", "https://")):
            parsed = urlparse(uri)
            hostname = parsed.hostname or ""
            match = _COS_HOST_RE.match(hostname)
            if not match:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid COS artifact URI host: {hostname or uri}",
                )
            uri_bucket = match.group("bucket")
            uri_region = match.group("region")
            key = unquote(parsed.path.lstrip("/"))
        else:
            key = uri.lstrip("/")

        if not key:
            raise HTTPException(
                status_code=400,
                detail="Invalid COS artifact URI: empty object key",
            )

        meta = artifact.meta if isinstance(artifact.meta, dict) else {}
        meta_bucket = str(meta.get("bucket")).strip() if meta.get("bucket") else None
        meta_region = str(meta.get("region")).strip() if meta.get("region") else None
        default_bucket = self.settings.cos_bucket.strip() or None
        default_region = self.settings.cos_region.strip() or None

        bucket = uri_bucket or meta_bucket or default_bucket
        region = uri_region or meta_region or default_region

        missing: list[str] = []
        if not bucket:
            missing.append("bucket")
        if not region:
            missing.append("region")
        if missing:
            raise HTTPException(
                status_code=400,
                detail=f"Missing COS {' and '.join(missing)} configuration for artifact",
            )

        filename = PurePosixPath(key).name or key
        return CosObjectLocation(
            bucket=bucket,
            region=region,
            key=key,
            filename=filename,
        )

    def _get_client(self, region: str) -> CosS3Client:
        scheme = self.settings.cos_scheme
        domain = self.settings.cos_domain.strip()
        cache_key = (region, scheme, domain)
        with self._clients_lock:
            client = self._clients.get(cache_key)
            if client is None:
                config = CosConfig(
                    Region=region,
                    SecretId=self.settings.cos_secret_id.strip(),
                    SecretKey=self.settings.cos_secret_key.strip(),
                    Scheme=scheme,
                    Domain=domain or None,
                )
                client = CosS3Client(config)
                self._clients[cache_key] = client
            return client

    def presign_download_url(self, artifact: ArtifactRef) -> ArtifactDownloadUrlResponse:
        if not self.is_configured():
            raise HTTPException(status_code=503, detail="COS artifact storage is not configured")

        loc = self.resolve_location(artifact)
        client = self._get_client(loc.region)
        expires = self.settings.cos_presign_expires_seconds
        url = client.get_presigned_download_url(
            Bucket=loc.bucket,
            Key=loc.key,
            Expired=expires,
        )
        return ArtifactDownloadUrlResponse(
            url=url,
            expires_in_seconds=expires,
            filename=loc.filename,
        )

    def _fetch_preview_sync(
        self,
        loc: CosObjectLocation,
        limit: int,
        raw_limit: int,
    ) -> ArtifactPreviewResponse:
        client = self._get_client(loc.region)
        try:
            response = client.get_object(Bucket=loc.bucket, Key=loc.key)
        except CosServiceError as err:
            if err.get_status_code() == 404 or err.get_error_code() == "NoSuchKey":
                raise HTTPException(
                    status_code=404,
                    detail="Artifact object not found in COS",
                ) from err
            raise HTTPException(
                status_code=502,
                detail=f"COS service error: {err.get_error_msg() or err}",
            ) from err
        except CosClientError as err:
            raise HTTPException(
                status_code=502,
                detail=f"Failed to fetch artifact from COS: {err}",
            ) from err
        except Exception as err:
            raise HTTPException(
                status_code=502,
                detail=f"Failed to fetch artifact from COS: {err}",
            ) from err

        content_type = response.get("Content-Type") if isinstance(response, dict) else None
        raw_stream = response["Body"].get_raw_stream()
        try:
            data, decompressed, truncated = _read_stream_with_limits(
                raw_stream,
                filename=loc.filename,
                limit=limit,
                raw_limit=raw_limit,
            )
        finally:
            close = getattr(raw_stream, "close", None)
            if callable(close):
                close()

        return _build_preview_response(
            data=data,
            filename=loc.filename,
            content_type=content_type,
            decompressed=decompressed,
            truncated=truncated,
        )

    async def fetch_preview(
        self, artifact: ArtifactRef, max_bytes: int | None = None
    ) -> ArtifactPreviewResponse:
        if not self.is_configured():
            raise HTTPException(status_code=503, detail="COS artifact storage is not configured")

        loc = self.resolve_location(artifact)
        limit = max_bytes if max_bytes is not None else self.settings.cos_preview_max_bytes
        raw_limit = max(limit * 4, 8 * 1024 * 1024)
        return await asyncio.to_thread(self._fetch_preview_sync, loc, limit, raw_limit)


class ArtifactStorageService:
    def __init__(
        self,
        settings: Settings,
        providers: dict[str, ArtifactStorageProvider] | None = None,
    ) -> None:
        self.settings = settings
        self.providers: dict[str, ArtifactStorageProvider] = (
            providers if providers is not None else {"cos": CosArtifactStorage(settings)}
        )

    def _get_provider(self, storage: str) -> ArtifactStorageProvider:
        key = storage.strip().lower()
        provider = self.providers.get(key)
        if provider is None:
            raise HTTPException(
                status_code=400,
                detail=f"Unsupported artifact storage: {storage}",
            )
        return provider

    def presign_download_url(self, artifact: ArtifactRef) -> ArtifactDownloadUrlResponse:
        return self._get_provider(artifact.storage).presign_download_url(artifact)

    async def fetch_preview(
        self, artifact: ArtifactRef, max_bytes: int | None = None
    ) -> ArtifactPreviewResponse:
        return await self._get_provider(artifact.storage).fetch_preview(
            artifact, max_bytes=max_bytes
        )
