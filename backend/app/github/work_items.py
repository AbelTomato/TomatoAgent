"""Durable GitHub Work Item bindings to Runtime Sessions and Runs."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from uuid import UUID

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
    def __init__(self, repository_store, sessions, *, runs=None, execution_worker=None):
        self.repository = repository_store
        self.sessions = sessions
        self.runs = runs
        self.execution_worker = execution_worker
        self._session_locks: dict[str, asyncio.Lock] = {}
        self._lock_guard = asyncio.Lock()

    async def _lock_for(self, work_item_id: str) -> asyncio.Lock:
        async with self._lock_guard:
            return self._session_locks.setdefault(work_item_id, asyncio.Lock())

    async def open(self, repo_id: str, thread_key: str, kind: str, title: str) -> WorkItem:
        if await self.repository.get_repository(repo_id) is None:
            raise KeyError("repository_not_found")
        return await self.repository.create_or_get_work_item(repo_id, thread_key, kind, title)

    async def ensure_session(self, work_item_id: str):
        lock = await self._lock_for(work_item_id)
        async with lock:
            item = await self.repository.get_work_item(work_item_id)
            if item is None:
                raise KeyError("work_item_not_found")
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
            session_id = await self.sessions.create_session(metadata)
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

    async def attach_run(self, work_item_id: str, run_id: str, expected_version: int) -> WorkItem:
        item = await self.repository.get_work_item(work_item_id)
        if item is None:
            raise KeyError("work_item_not_found")
        if self.runs is not None:
            run = await self.runs.get_run(run_id)
            if run is None:
                raise KeyError("run_not_found")
            if item.session_id is None:
                raise ValueError("work_item_session_required")
            if run.session_id is None or str(run.session_id) != item.session_id:
                raise ValueError("run_session_mismatch")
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
