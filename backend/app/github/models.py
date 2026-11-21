import json
import math
import re
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


_MAX_PROFILE_BYTES = 1024 * 1024
_MAX_PAYLOAD_BYTES = 64 * 1024
_SENSITIVE = {"authorization", "apikey", "credential", "password", "secret", "token"}
_SLUG = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_OWNER = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,37}[a-z0-9])?$")
_REPO = re.compile(r"^[a-z0-9_.-]+$")


def _validate_json(value: Any, *, max_bytes: int, field: str) -> Any:
    def check(item: Any) -> None:
        if isinstance(item, dict):
            for key, child in item.items():
                normalized = re.sub(r"[^a-z0-9]", "", str(key).lower())
                if any(sensitive in normalized for sensitive in _SENSITIVE):
                    raise ValueError(f"{field} contains a credential-shaped key")
                check(child)
        elif isinstance(item, list):
            for child in item:
                check(child)
        elif isinstance(item, float) and not math.isfinite(item):
            raise ValueError(f"{field} must contain finite JSON numbers")
        elif item is not None and not isinstance(item, (str, int, float, bool)):
            raise ValueError(f"{field} must contain JSON values")

    check(value)
    try:
        encoded = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} must contain JSON values") from exc
    if len(encoded.encode("utf-8")) > max_bytes:
        raise ValueError(f"{field} exceeds {max_bytes} bytes")
    return value


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, allow_inf_nan=False)

    @field_validator("*", mode="after")
    @classmethod
    def utc_datetime(cls, value):
        if isinstance(value, datetime):
            if value.tzinfo is None or value.utcoffset() is None:
                raise ValueError("timestamps must be timezone-aware")
            return value.astimezone(timezone.utc)
        return value


class RepositoryBinding(_StrictModel):
    repo_id: str = Field(min_length=1, max_length=64)
    repository: str = Field(min_length=3, max_length=200)
    project_id: str = Field(min_length=1, max_length=200)
    workspace_id: str = Field(min_length=1, max_length=200)

    @field_validator("repo_id", "project_id", "workspace_id")
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("repository")
    @classmethod
    def canonical_repository(cls, value: str) -> str:
        if value != value.strip() or value.lower() != value:
            raise ValueError("repository must use canonical lowercase owner/repo")
        parts = value.split("/")
        if (len(parts) != 2 or not _OWNER.fullmatch(parts[0]) or
                not _REPO.fullmatch(parts[1]) or parts[1] in {".", ".."}):
            raise ValueError("repository must be owner/repo")
        return value


class RepoSnapshot(_StrictModel):
    snapshot_id: str = Field(min_length=1, max_length=64)
    repo_id: str = Field(min_length=1, max_length=64)
    commit_sha: str = Field(min_length=40, max_length=64, pattern=r"^[0-9a-f]{40,64}$")
    tree_sha: str = Field(min_length=40, max_length=64, pattern=r"^[0-9a-f]{40,64}$")
    profile_schema_version: Literal[1]
    profile: dict[str, Any]
    profile_digest: str = Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    created_at: datetime

    @field_validator("snapshot_id", "repo_id")
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("profile")
    @classmethod
    def bounded_profile(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_json(value, max_bytes=_MAX_PROFILE_BYTES, field="profile")


class WorkItem(_StrictModel):
    work_item_id: str = Field(min_length=1, max_length=64)
    repo_id: str = Field(min_length=1, max_length=64)
    thread_key: str = Field(min_length=1, max_length=300)
    kind: Literal["finding", "pull_request", "issue"]
    title: str = Field(min_length=1, max_length=500)
    status: Literal[
        "open", "suggested", "accepted", "in_progress", "running", "waiting",
        "review_ready", "draft_ready", "completed", "rejected", "stale", "failed", "closed",
    ]
    session_id: str | None = Field(default=None, min_length=1, max_length=64)
    run_id: str | None = Field(default=None, min_length=1, max_length=64)
    version: int = Field(default=0, ge=0)
    snapshot_id: str | None = Field(default=None, min_length=1, max_length=64)
    commit_sha: str | None = Field(default=None, min_length=40, max_length=64, pattern=r"^[0-9a-f]{40,64}$")
    profile_digest: str | None = Field(default=None, min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    binding_state: Literal["ready", "session_binding_pending", "bound"] = "ready"
    pending_session_id: str | None = Field(default=None, min_length=1, max_length=64)
    created_at: datetime
    updated_at: datetime

    @field_validator("work_item_id", "repo_id", "thread_key", "title")
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value


class Trigger(_StrictModel):
    trigger_id: str = Field(min_length=1, max_length=64)
    source: str = Field(min_length=1, max_length=64)
    external_event_id: str | None = Field(default=None, min_length=1, max_length=300)
    client_request_id: str | None = Field(default=None, min_length=1, max_length=300)
    repo_id: str = Field(min_length=1, max_length=64)
    thread_key: str = Field(min_length=1, max_length=300)
    event_type: str = Field(min_length=1, max_length=64)
    occurred_at: datetime
    received_at: datetime
    payload: dict[str, Any]
    schema_version: Literal[1]

    @field_validator("trigger_id", "repo_id", "thread_key")
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("source", "event_type")
    @classmethod
    def valid_slug(cls, value: str) -> str:
        if not _SLUG.fullmatch(value):
            raise ValueError("must be a bounded lowercase slug")
        return value

    @field_validator("payload")
    @classmethod
    def bounded_payload(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_json(value, max_bytes=_MAX_PAYLOAD_BYTES, field="payload")

    @model_validator(mode="after")
    def one_stable_identity(self):
        if (self.external_event_id is None) == (self.client_request_id is None):
            raise ValueError("exactly one stable trigger identity is required")
        for value in (self.external_event_id, self.client_request_id):
            if value is not None and not value.strip():
                raise ValueError("trigger identity must not be blank")
        return self

    @property
    def dedupe_key(self) -> str:
        return self.external_event_id or self.client_request_id or ""


class TriggerReceipt(_StrictModel):
    trigger_id: str
    work_item_id: str
    status: Literal["pending", "claimed", "processed", "retryable", "dead_letter"]
    created_at: datetime
