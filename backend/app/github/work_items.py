"""Durable GitHub Work Item bindings to Runtime Sessions and Runs."""

from __future__ import annotations

import asyncio
import aiosqlite
from dataclasses import dataclass
from uuid import UUID, uuid4

from app.runs.models import RunRepositoryConflict

from .models import WorkItem
from .repository import GitHubRepositoryConflict


@dataclass(frozen=True)
class RecoveryObservation:
    work_item_id: str
    run_id: str
    status: str
    action: str
    reason_code: str


class WorkItemService:
    """Coordinates GitHub identity with existing Session/Run authorities.

    GitHub and Runtime records may live in different stores. The binding is
    therefore optimistic and recoverable: a failed second step can be retried,
    and no method claims cross-store atomicity.
    """

    _RUN_STATUS = {
        "queued": "accepted",
        "running": "running",
        "waiting": "waiting",
        "completed": "completed",
        "failed": "failed",
        "cancelled": "rejected",
        "timed_out": "stale",
    }
    def __init__(self, repository_store, sessions, *, runs=None, execution_worker=None, workspaces=None,
                 git_workspace_provider=None):
        self.repository = repository_store
        self.sessions = sessions
        self.runs = runs
        self.execution_worker = execution_worker
        self.workspaces = workspaces
        self.git_workspace_provider = git_workspace_provider
        self._session_locks: dict[str, asyncio.Lock] = {}
        self._lock_guard = asyncio.Lock()

    async def _lock_for(self, work_item_id: str) -> asyncio.Lock:
        async with self._lock_guard:
            return self._session_locks.setdefault(work_item_id, asyncio.Lock())

    async def open(self, repo_id: str, thread_key: str, kind: str, title: str, *, snapshot_id: str | None = None) -> WorkItem:
        if await self.repository.get_repository(repo_id) is None:
            raise KeyError("repository_not_found")
        if snapshot_id is None:
            snapshot = await self.repository.get_latest_snapshot(repo_id) if hasattr(self.repository, "get_latest_snapshot") else None
            snapshot_id = snapshot.snapshot_id if snapshot is not None else None
        return await self.repository.create_or_get_work_item(repo_id, thread_key, kind, title, snapshot_id=snapshot_id)

    async def ensure_session(self, work_item_id: str):
        lock = await self._lock_for(work_item_id)
        async with lock:
            item = await self.repository.get_work_item(work_item_id)
            if item is None:
                raise KeyError("work_item_not_found")
            if item.kind == "pull_request" and item.snapshot_id is None:
                raise ValueError("work_item_context_not_pinned")
            if item.snapshot_id is not None:
                snapshot = await self.repository.get_snapshot(item.snapshot_id)
                if snapshot is None or snapshot.repo_id != item.repo_id:
                    await self.repository.update_work_item_status(item.work_item_id, "stale", expected_version=item.version)
                    raise ValueError("work_item_snapshot_missing")
            if item.session_id:
                session = await self.sessions.get_session(UUID(item.session_id))
                if session is not None and session.status != "deleted":
                    return session
            # Only stable references are stored in session metadata; repository
            # context is fetched separately by the scoped context provider.
            metadata = {
                "github_work_item_id": item.work_item_id,
                "github_repo_id": item.repo_id,
                "github_thread_key": item.thread_key,
            }
            if item.snapshot_id:
                metadata.update({
                    "github_snapshot_id": item.snapshot_id,
                    "github_commit_sha": item.commit_sha,
                    "github_profile_digest": item.profile_digest,
                })
            session_id = UUID(item.pending_session_id) if item.binding_state == "session_binding_pending" and item.pending_session_id else uuid4()
            pending_existing = await self.sessions.get_session(session_id) if item.binding_state == "session_binding_pending" else None
            if pending_existing is not None and pending_existing.status == "deleted":
                session_id = uuid4()
                try:
                    item = await self.repository.prepare_session_binding(item.work_item_id, str(session_id), expected_version=item.version)
                except GitHubRepositoryConflict as exc:
                    if str(exc) not in {"work_item_version_conflict", "work_item_session_conflict"}:
                        raise
                    item = await self.repository.get_work_item(work_item_id)
                    if item is None:
                        raise KeyError("work_item_not_found")
                    if item.session_id:
                        existing = await self.sessions.get_session(UUID(item.session_id))
                        if existing is not None and existing.status != "deleted":
                            return existing
                    if item.binding_state != "session_binding_pending" or not item.pending_session_id:
                        raise
                    session_id = UUID(item.pending_session_id)
            elif item.binding_state != "session_binding_pending":
                try:
                    item = await self.repository.prepare_session_binding(item.work_item_id, str(session_id), expected_version=item.version)
                except GitHubRepositoryConflict as exc:
                    if str(exc) not in {"work_item_version_conflict", "work_item_session_conflict"}:
                        raise
                    item = await self.repository.get_work_item(work_item_id)
                    if item is None:
                        raise KeyError("work_item_not_found")
                    if item.session_id:
                        existing = await self.sessions.get_session(UUID(item.session_id))
                        if existing is not None and existing.status != "deleted":
                            return existing
                    if item.binding_state != "session_binding_pending" or not item.pending_session_id:
                        raise
                    session_id = UUID(item.pending_session_id)
            existing_pending = await self.sessions.get_session(session_id)
            if existing_pending is None:
                try:
                    await self.sessions.create_session(metadata, session_id=session_id)
                except aiosqlite.IntegrityError:
                    existing_pending = await self.sessions.get_session(session_id)
                    if existing_pending is None or existing_pending.status == "deleted":
                        raise
            try:
                bound = await self.repository.bind_work_item_session(
                    item.work_item_id, str(session_id), expected_version=item.version
                )
            except GitHubRepositoryConflict:
                # Another coordinator may have won the optimistic bind. Reuse
                # its active Session rather than surfacing a duplicate race.
                winner = await self.repository.get_work_item(item.work_item_id)
                if winner is not None and winner.session_id:
                    existing = await self.sessions.get_session(UUID(winner.session_id))
                    if existing is not None and existing.status != "deleted":
                        await self.sessions.delete_session(session_id)
                        return existing
                try:
                    await self.sessions.delete_session(session_id)
                except Exception:
                    pass
                raise
            except Exception:
                # A cross-store failure is recoverable. Marking the newly made
                # session deleted prevents an unbound runtime session from
                # becoming visible while a later retry completes the binding.
                try:
                    await self.sessions.delete_session(session_id)
                except Exception:
                    pass
                raise
            if bound.session_id != str(session_id):
                try:
                    await self.sessions.delete_session(session_id)
                except Exception:
                    pass
                session = await self.sessions.get_session(UUID(bound.session_id))
                if session is None:
                    raise RuntimeError("work_item_session_unavailable")
                return session
            session = await self.sessions.get_session(session_id)
            if session is None:
                raise RuntimeError("work_item_session_unavailable")
            return session

    async def prepare_workspace(self, work_item_id: str):
        if self.git_workspace_provider is None:
            raise RuntimeError("pinned_git_workspace_provider_unavailable")
        item = await self.repository.get_work_item(work_item_id)
        if item is None:
            raise KeyError("work_item_not_found")
        return await self.git_workspace_provider.prepare(item)

    async def attach_run(self, work_item_id: str, run_id: str, expected_version: int) -> WorkItem:
        if self.runs is None:
            raise RuntimeError("authoritative_run_repository_required")
        item = await self.repository.get_work_item(work_item_id)
        if item is None:
            raise KeyError("work_item_not_found")
        run = await self.runs.get_run(run_id)
        if run is None:
            raise KeyError("run_not_found")
        if item.session_id is None:
            raise ValueError("work_item_session_required")
        if run.session_id is None or str(run.session_id) != item.session_id:
            raise ValueError("run_session_mismatch")
        binding = await self.repository.get_repository(item.repo_id)
        if run.workspace_id and binding and run.workspace_id == binding.workspace_id:
            raise ValueError("original_workspace_forbidden")
        if run.workspace_id:
            if self.workspaces is None:
                raise RuntimeError("workspace_authority_required")
            try:
                record = await self.workspaces.get(run.workspace_id)
            except (KeyError, ValueError, OSError) as exc:
                raise ValueError("workspace_not_found") from exc
            if record.mode != "managed":
                raise ValueError("original_workspace_forbidden")
            try:
                metadata_path, metadata = self.workspaces.repository.load(run.workspace_id)
                try:
                    original = await self.workspaces.get(binding.workspace_id) if binding else None
                except (KeyError, ValueError, OSError):
                    original = None
                source_path = metadata.get("source_repo_path")
                if original is None or not source_path or str(original.repo_path) != source_path:
                    raise ValueError("workspace_repository_mismatch")
                if item.snapshot_id and (
                    metadata.get("github_work_item_id") != item.work_item_id
                    or metadata.get("github_repo_id") != item.repo_id
                    or metadata.get("github_snapshot_id") != item.snapshot_id
                    or metadata.get("pinned_commit_sha") != item.commit_sha
                    or metadata.get("github_profile_digest") != item.profile_digest
                ):
                    raise ValueError("workspace_snapshot_mismatch")
                if item.snapshot_id:
                    pinned_snapshot = await self.repository.get_snapshot(item.snapshot_id)
                    if (pinned_snapshot is None or metadata.get("pinned_tree_sha") != pinned_snapshot.tree_sha
                            or metadata.get("source_workspace_id") != binding.workspace_id):
                        raise ValueError("workspace_snapshot_mismatch")
            except ValueError:
                raise
            except (KeyError, OSError) as exc:
                raise ValueError("workspace_not_found") from exc
        else:
            raise ValueError("managed_workspace_required")
        try:
            return await self.repository.attach_work_item_run(
                work_item_id, str(run_id), expected_version=expected_version
            )
        except GitHubRepositoryConflict as exc:
            if str(exc) == "work_item_version_conflict":
                raise RunRepositoryConflict("version_conflict") from exc
            raise

    @classmethod
    def map_run_status(cls, status: str) -> str:
        return cls._RUN_STATUS.get(status, "waiting")

    async def set_status(self, work_item_id: str, status: str, *, expected_version: int | None = None) -> WorkItem:
        return await self.repository.update_work_item_status(
            work_item_id, status, expected_version=expected_version
        )

    async def sync_status(self, work_item_id: str) -> WorkItem:
        item = await self.repository.get_work_item(work_item_id)
        if item is None:
            raise KeyError("work_item_not_found")
        if item.run_id is None or self.runs is None:
            return item
        run = await self.runs.get_run(item.run_id)
        if run is None:
            return await self.set_status(item.work_item_id, "stale", expected_version=item.version)
        status = self.map_run_status(run.status)
        if run.pending_action is not None:
            action_type = run.pending_action.action_type
            if action_type == "changeset_approval":
                status = "review_ready"
            elif action_type in {"clarification", "workspace_binding", "project_read", "recovery"}:
                status = "waiting"
        elif run.stage in {"draft", "draft_ready"}:
            status = "draft_ready"
        return await self.set_status(item.work_item_id, status, expected_version=item.version)

    async def recover_incomplete(self) -> list[RecoveryObservation]:
        """Delegate execution recovery and expose only durable observations.

        The execution worker decides whether a side effect is safely reusable.
        Unknown filesystem outcomes remain ``manual_review``/``waiting`` and
        are never replayed by this coordinator.
        """
        if self.execution_worker is None:
            return []
        results = await self.execution_worker.recover_on_startup()
        observations: list[RecoveryObservation] = []
        for result in results:
            items = await self.repository.list_work_items()
            for item in items:
                if item.run_id != str(result.run_id):
                    continue
                updated = await self.sync_status(item.work_item_id)
                observations.append(RecoveryObservation(
                    work_item_id=item.work_item_id,
                    run_id=str(result.run_id),
                    status=updated.status,
                    action=result.action,
                    reason_code=result.reason_code,
                ))
                break
        return observations

__all__ = ["RecoveryObservation", "WorkItemService"]
