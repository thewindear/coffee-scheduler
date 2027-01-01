from typing import Any, Literal

from pydantic import BaseModel, Field


class ArtifactAccessRequest(BaseModel):
    storage: str = Field(..., min_length=1, max_length=32)
    uri: str = Field(..., min_length=1, max_length=1024)


class ArtifactDownloadUrlResponse(BaseModel):
    url: str
    expires_in_seconds: int
    filename: str


class ArtifactPreviewResponse(BaseModel):
    kind: Literal["json", "text", "unsupported"]
    filename: str
    content_type: str | None = None
    decompressed: bool = False
    truncated: bool = False
    size_bytes: int
    json_value: Any | None = None
    text_value: str | None = None
    message: str | None = None
