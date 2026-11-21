"""Bounded, read-only repository context extraction for GitHub bindings."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any
from uuid import uuid4

import aiosqlite

from .models import RepoSnapshot, RepositoryBinding


PROFILE_SCHEMA_VERSION = 1
MAX_FILES = 500
MAX_FILE_BYTES = 128 * 1024
MAX_PROFILE_BYTES = 1024 * 1024

_IGNORED_PARTS = {
    ".git", ".hg", ".svn", "node_modules", "dist", "build", "target", "out", "coverage",
    ".cache", "__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache", ".tox", ".venv",
    "vendor", "tmp", "temp", "logs",
}
_SENSITIVE_PARTS = {".env", ".env.local", ".env.production", "credentials", "secrets", ".ssh", ".aws", ".azure"}
_SENSITIVE_WORDS = ("password", "passwd", "secret", "token", "credential", "private_key", "apikey", "api_key")
_ALLOWED_DOCUMENTS = {
    "readme", "readme.md", "readme.rst", "readme.txt", "agents.md", "contributing.md",
    "code_of_conduct.md", "security.md", "pyproject.toml", "package.json", "package-lock.json",
    "pnpm-lock.yaml", "yarn.lock", "cargo.toml", "cargo.lock", "go.mod", "requirements.txt",
}


class RepoContextError(RuntimeError):
    """A repository context request failed closed."""


@dataclass(frozen=True)
class RepoSnapshotInput:
    repo_id: str
    commit_sha: str
    tree_sha: str
    profile_schema_version: int
    profile: dict[str, Any]
    profile_digest: str
    changed_paths: tuple[str, ...] = ()
    removed_paths: tuple[str, ...] = ()
    is_ancestor: bool | None = None
    history_shas: tuple[str, ...] = ()
    coverage_complete: bool = True


@dataclass(frozen=True)
class _StoredSnapshot:
    snapshot_id: str
    repo_id: str
    commit_sha: str
    tree_sha: str
    profile_schema_version: int
    profile: dict[str, Any]
    profile_digest: str
    created_at: datetime | None = None


def _sha(value: Any, *, field: str) -> str:
    if not isinstance(value, str) or len(value) not in (40, 64) or any(c not in "0123456789abcdef" for c in value):
        raise RepoContextError(f"invalid_{field}")
    return value


def _safe_path(value: Any) -> str | None:
    if not isinstance(value, str) or not value or len(value) > 4096 or "\\" in value:
        return None
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts):
        return None
    parts = tuple(path.parts)
    lower = tuple(part.casefold() for part in parts)
    if any(part in _IGNORED_PARTS or part in _SENSITIVE_PARTS for part in lower):
        return None
    filename = lower[-1]
    if (filename.startswith(".env") or any(word in filename for word in _SENSITIVE_WORDS)
            or filename.endswith((".pem", ".key", ".p12", ".pfx"))):
        return None
    return "/".join(parts)


def _allow_document(path: str) -> bool:
    lower = path.casefold()
    name = lower.rsplit("/", 1)[-1]
    return name in _ALLOWED_DOCUMENTS or (lower.startswith(".github/") and name in {"pull_request_template.md", "issue_template.md"})


def _digest(profile: dict[str, Any]) -> str:
    encoded = json.dumps(profile, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


class RepoContextProvider:
    """Resolve a registered binding and ask the desktop host for typed Git metadata."""

    def __init__(self, bridge, repository_store, *, grant: str, session_id: str, run_id: str,
                 max_files: int = MAX_FILES, max_file_bytes: int = MAX_FILE_BYTES,
                 max_profile_bytes: int = MAX_PROFILE_BYTES):
        if not grant or not session_id or not run_id:
            raise ValueError("bridge_identity_required")
        self.bridge = bridge
        self.repository_store = repository_store
        self.grant = grant
        self.session_id = session_id
        self.run_id = run_id
        self.max_files = min(max_files, MAX_FILES)
        self.max_file_bytes = min(max_file_bytes, MAX_FILE_BYTES)
        self.max_profile_bytes = min(max_profile_bytes, MAX_PROFILE_BYTES)

    async def inspect(self, repo_id: str, *, expected_project_id: str) -> RepoSnapshotInput:
        binding = await self.repository_store.get_repository(repo_id)
        if binding is None:
            raise RepoContextError("repository_not_registered")
        if not isinstance(binding, RepositoryBinding) or binding.project_id != expected_project_id:
            raise RepoContextError("project_scope_mismatch")
        await self._validate_registered_scope(binding)
        try:
            result = await self.bridge.call(
                "inspect_repository", {"workspace_id": binding.workspace_id},
                grant=self.grant, session_id=self.session_id, run_id=self.run_id,
                project_id=binding.project_id,
            )
        except Exception as exc:
            raise RepoContextError("repository_inspection_failed") from exc
        if not isinstance(result, dict):
            raise RepoContextError("invalid_repository_inspection")
        if result.get("dirty") is True:
            raise RepoContextError("repository_dirty")
        if result.get("workspace_id") != binding.workspace_id:
            raise RepoContextError("workspace_scope_mismatch")
        coverage_complete = result.get("coverage_complete", True)
        if type(coverage_complete) is not bool:
            raise RepoContextError("invalid_coverage_status")
        commit_sha = _sha(result.get("commit_sha"), field="commit_sha")
        tree_sha = _sha(result.get("tree_sha"), field="tree_sha")
        raw_files = result.get("files", [])
        if not isinstance(raw_files, list):
            raise RepoContextError("invalid_repository_files")
        files: list[dict[str, Any]] = []
        omitted_files = False
        total_bytes = 0
        seen: set[str] = set()
        for raw in raw_files:
            if not isinstance(raw, dict):
                omitted_files = True
                continue
            path = _safe_path(raw.get("path"))
            if path is None or raw.get("symlink") is True or raw.get("ignored") is True or path in seen:
                omitted_files = True
                continue
            size = raw.get("size", 0)
            if type(size) is not int or size < 0 or size > self.max_file_bytes:
                omitted_files = True
                continue
            if len(files) >= self.max_files or total_bytes + size > self.max_profile_bytes:
                omitted_files = True
                break
            sha256 = raw.get("sha256")
            if not isinstance(sha256, str) or len(sha256) != 64 or any(c not in "0123456789abcdef" for c in sha256):
                content = raw.get("content")
                if not isinstance(content, str) or len(content.encode()) != size:
                    omitted_files = True
                    continue
                sha256 = hashlib.sha256(content.encode()).hexdigest()
            mode = raw.get("mode")
            if type(mode) is not int or mode < 0:
                mode = None
            entry = {"path": path, "size": size, "sha256": sha256}
            if mode is not None:
                entry["mode"] = mode
            files.append(entry)
            seen.add(path)
            total_bytes += size
        files.sort(key=lambda item: item["path"])
        if result.get("truncated") is True or result.get("omitted_large_files") is True:
            omitted_files = True
        coverage_complete = coverage_complete and not omitted_files
        documents: dict[str, str] = {}
        raw_documents = result.get("documents", {})
        if isinstance(raw_documents, dict):
            for raw_path, content in raw_documents.items():
                path = _safe_path(raw_path)
                if path is None or not _allow_document(path) or not isinstance(content, str):
                    continue
                if len(content.encode()) <= self.max_file_bytes:
                    documents[path] = content
        profile = {
            "commit_sha": commit_sha,
            "tree_sha": tree_sha,
            "files": files,
            "file_count": len(files),
            "total_bytes": total_bytes,
            "documents": dict(sorted(documents.items())),
            "coverage_complete": coverage_complete,
        }
        history = result.get("history_shas", [])
        if isinstance(history, list):
            profile["history_shas"] = [item for item in history if isinstance(item, str) and len(item) == 40 and all(c in "0123456789abcdef" for c in item)]
        if len(json.dumps(profile, ensure_ascii=False, separators=(",", ":")).encode()) > self.max_profile_bytes:
            raise RepoContextError("profile_too_large")
        changed = tuple(self._paths(result.get("changed_paths", [])))
        removed = tuple(self._paths(result.get("removed_paths", [])))
        return RepoSnapshotInput(repo_id=repo_id, commit_sha=commit_sha, tree_sha=tree_sha,
                                 profile_schema_version=PROFILE_SCHEMA_VERSION, profile=profile,
                                 profile_digest=_digest(profile), changed_paths=changed,
                                 removed_paths=removed, is_ancestor=result.get("is_ancestor"),
                                 history_shas=tuple(profile.get("history_shas", [])),
                                 coverage_complete=coverage_complete)

    @staticmethod
    def _paths(value: Any) -> list[str]:
        if not isinstance(value, list):
            return []
        return sorted({path for item in value if (path := _safe_path(item)) is not None})

    async def _validate_registered_scope(self, binding: RepositoryBinding) -> None:
        validator = getattr(self.repository_store, "validate_repository_scope", None)
        if validator is not None:
            valid = await validator(binding)
            if valid is not True:
                raise RepoContextError("workspace_scope_mismatch")
            return
        database_path = getattr(self.repository_store, "database_path", None)
        if database_path is None:
            return
        try:
            async with aiosqlite.connect(database_path) as db:
                row = await (await db.execute(
                    "SELECT 1 FROM github_repositories r "
                    "JOIN desktop_project_metadata p ON p.project_id=r.project_id "
                    "JOIN project_directories d ON d.project_id=r.project_id AND d.workspace_id=r.workspace_id "
                    "WHERE r.repo_id=? AND r.project_id=? AND r.workspace_id=?",
                    (binding.repo_id, binding.project_id, binding.workspace_id),
                )).fetchone()
        except aiosqlite.Error as exc:
            raise RepoContextError("workspace_scope_unavailable") from exc
        if row is None:
            raise RepoContextError("workspace_scope_mismatch")


class RepoContextService:
    def __init__(self, provider: RepoContextProvider, repository_store):
        self.provider = provider
        self.repository_store = repository_store
        self.last_attempt: dict[str, Any] = {"status": "none"}

    async def _latest(self, repo_id: str):
        for name in ("get_latest_snapshot", "latest_snapshot"):
            method = getattr(self.repository_store, name, None)
            if method is not None:
                return await method(repo_id)
        database_path = getattr(self.repository_store, "database_path", None)
        if database_path is not None:
            async with aiosqlite.connect(database_path) as db:
                row = await (await db.execute(
                    "SELECT snapshot_id,repo_id,commit_sha,tree_sha,profile_schema_version,"
                    "profile_json,profile_digest,created_at FROM github_repo_snapshots "
                    "WHERE repo_id=? ORDER BY created_at DESC LIMIT 1", (repo_id,)
                )).fetchone()
            if row:
                try:
                    profile = json.loads(row[5])
                    created_at = datetime.fromisoformat(row[7])
                except (TypeError, ValueError, json.JSONDecodeError):
                    raise RepoContextError("snapshot_corrupt")
                if row[4] == PROFILE_SCHEMA_VERSION:
                    return RepoSnapshot(snapshot_id=row[0], repo_id=row[1], commit_sha=row[2], tree_sha=row[3],
                                        profile_schema_version=row[4], profile=profile,
                                        profile_digest=row[6], created_at=created_at)
                return _StoredSnapshot(snapshot_id=row[0], repo_id=row[1], commit_sha=row[2], tree_sha=row[3],
                                       profile_schema_version=row[4], profile=profile,
                                       profile_digest=row[6], created_at=created_at)
        return None

    async def refresh(self, repo_id: str) -> RepoSnapshot:
        previous = await self._latest(repo_id)
        self.last_attempt = {"status": "running", "repo_id": repo_id}
        try:
            current = await self.provider.inspect(repo_id, expected_project_id=(await self._binding_project(repo_id)))
            unchanged = (previous is not None and previous.commit_sha == current.commit_sha
                         and previous.tree_sha == current.tree_sha
                         and previous.profile_schema_version == PROFILE_SCHEMA_VERSION)
            if unchanged:
                self.last_attempt = {"status": "complete", "repo_id": repo_id, "unchanged": True}
                return previous
            history = set(current.history_shas)
            history_lost = previous is not None and previous.commit_sha != current.commit_sha and (
                current.is_ancestor is False or (history and previous.commit_sha not in history) or
                (current.is_ancestor is None and not history)
            )
            full_rebuild = (not current.coverage_complete) or (
                previous is not None and (
                    previous.profile_schema_version != PROFILE_SCHEMA_VERSION
                    or history_lost
                    or not previous.profile.get("coverage_complete", True)
                )
            )
            changed_paths = list(current.changed_paths)
            removed_paths = list(current.removed_paths)
            if previous is not None and not changed_paths and not removed_paths:
                old_files = {
                    item.get("path"): (item.get("sha256"), item.get("size"), item.get("mode"))
                    for item in previous.profile.get("files", [])
                }
                new_files = {
                    item.get("path"): (item.get("sha256"), item.get("size"), item.get("mode"))
                    for item in current.profile.get("files", [])
                }
                changed_paths = sorted(path for path in new_files.keys() & old_files.keys() if new_files[path] != old_files[path])
                changed_paths += sorted(new_files.keys() - old_files.keys())
                removed_paths = sorted(old_files.keys() - new_files.keys())
            profile = dict(current.profile)
            profile.update({
                "changed_paths": changed_paths,
                "removed_paths": removed_paths,
                "full_rebuild": full_rebuild,
                "snapshot_version": (previous.profile.get("snapshot_version", 0) + 1) if previous else 1,
            })
            profile_digest = _digest(profile)
            snapshot = RepoSnapshot(snapshot_id=str(uuid4()), repo_id=repo_id,
                                    commit_sha=current.commit_sha, tree_sha=current.tree_sha,
                                    profile_schema_version=PROFILE_SCHEMA_VERSION, profile=profile,
                                    profile_digest=profile_digest, created_at=datetime.now(timezone.utc))
            persisted = await self.repository_store.upsert_snapshot(snapshot)
            self.last_attempt = {"status": "complete", "repo_id": repo_id, "unchanged": False}
            return persisted
        except RepoContextError as exc:
            self.last_attempt = {"status": "incomplete", "repo_id": repo_id}
            if exc.args and exc.args[0] == "repository_inspection_failed":
                raise RepoContextError("refresh_incomplete") from exc
            raise
        except Exception as exc:
            self.last_attempt = {"status": "incomplete", "repo_id": repo_id}
            raise RepoContextError("refresh_incomplete") from exc

    async def _binding_project(self, repo_id: str) -> str:
        binding = await self.repository_store.get_repository(repo_id)
        if binding is None:
            raise RepoContextError("repository_not_registered")
        return binding.project_id


__all__ = ["PROFILE_SCHEMA_VERSION", "RepoContextError", "RepoContextProvider", "RepoContextService", "RepoSnapshotInput"]
