import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import aiosqlite

from .models import RepositoryBinding, RepoSnapshot, Trigger, TriggerReceipt, WorkItem


class GitHubRepositoryConflict(RuntimeError):
    """A stable GitHub identity was reused with incompatible data."""


class GitHubRepositoryStore:
    def __init__(self, database_path: str | Path):
        self.database_path = Path(database_path)

    async def init(self) -> None:
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        async with aiosqlite.connect(self.database_path) as db:
            await db.execute("PRAGMA foreign_keys=ON")
            await db.execute("PRAGMA busy_timeout=5000")
            await db.execute("BEGIN IMMEDIATE")
            for statement in (
                "CREATE TABLE IF NOT EXISTS github_schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)",
                """CREATE TABLE IF NOT EXISTS github_repositories (
                    repo_id TEXT PRIMARY KEY,
                    repository TEXT NOT NULL UNIQUE,
                    project_id TEXT NOT NULL REFERENCES desktop_project_metadata(project_id) ON DELETE RESTRICT,
                    workspace_id TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )""",
                """CREATE TABLE IF NOT EXISTS github_repo_snapshots (
                    snapshot_id TEXT PRIMARY KEY,
                    repo_id TEXT NOT NULL REFERENCES github_repositories(repo_id) ON DELETE RESTRICT,
                    commit_sha TEXT NOT NULL,
                    tree_sha TEXT NOT NULL,
                    profile_schema_version INTEGER NOT NULL,
                    profile_json TEXT NOT NULL,
                    profile_digest TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(repo_id, commit_sha, tree_sha, profile_schema_version)
                )""",
                """CREATE TABLE IF NOT EXISTS github_work_items (
                    work_item_id TEXT PRIMARY KEY,
                    repo_id TEXT NOT NULL REFERENCES github_repositories(repo_id) ON DELETE RESTRICT,
                    thread_key TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    title TEXT NOT NULL,
                    status TEXT NOT NULL,
                    session_id TEXT REFERENCES sessions(id) ON DELETE RESTRICT,
                    run_id TEXT,
                    version INTEGER NOT NULL DEFAULT 0,
                    snapshot_id TEXT,
                    commit_sha TEXT,
                    profile_digest TEXT,
                    binding_state TEXT NOT NULL DEFAULT 'ready',
                    pending_session_id TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    UNIQUE(repo_id, thread_key)
                )""",
                """CREATE TABLE IF NOT EXISTS github_triggers (
                    trigger_id TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    dedupe_key TEXT NOT NULL,
                    external_event_id TEXT,
                    client_request_id TEXT,
                    repo_id TEXT NOT NULL REFERENCES github_repositories(repo_id) ON DELETE RESTRICT,
                    thread_key TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    schema_version INTEGER NOT NULL,
                    work_item_id TEXT NOT NULL REFERENCES github_work_items(work_item_id) ON DELETE RESTRICT,
                    status TEXT NOT NULL DEFAULT 'pending',
                    UNIQUE(source, dedupe_key)
                )""",
            ):
                await db.execute(statement)
            await db.execute(
                "INSERT OR IGNORE INTO github_schema_migrations(version, applied_at) "
                "VALUES (1, strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now'))")
            columns = {row[1] for row in await (await db.execute("PRAGMA table_info(github_work_items)")).fetchall()}
            migrations = {row[0] for row in await (await db.execute("SELECT version FROM github_schema_migrations")).fetchall()}
            if 2 not in migrations:
                for name, definition in (
                    ("run_id", "TEXT"), ("version", "INTEGER NOT NULL DEFAULT 0"),
                    ("snapshot_id", "TEXT"), ("commit_sha", "TEXT"),
                    ("profile_digest", "TEXT"), ("binding_state", "TEXT NOT NULL DEFAULT 'ready'"),
                    ("pending_session_id", "TEXT"),
                ):
                    if name not in columns:
                        await db.execute(f"ALTER TABLE github_work_items ADD COLUMN {name} {definition}")
                await db.execute("INSERT INTO github_schema_migrations(version, applied_at) VALUES(2, ?)", (_now(),))
            await db.commit()

    async def bind_repository(self, record: RepositoryBinding) -> RepositoryBinding:
        now = _now()
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            row = await (await db.execute(
                "SELECT repo_id,repository,project_id,workspace_id FROM github_repositories WHERE repo_id=? OR repository=?",
                (record.repo_id, record.repository),
            )).fetchone()
            if row:
                existing = RepositoryBinding(repo_id=row[0], repository=row[1], project_id=row[2], workspace_id=row[3])
                if existing != record:
                    raise GitHubRepositoryConflict("repository_binding_conflict")
                return existing
            if not await (await db.execute(
                "SELECT 1 FROM desktop_project_metadata WHERE project_id=?", (record.project_id,)
            )).fetchone():
                raise KeyError(f"Project not found: {record.project_id}")
            if not await (await db.execute(
                "SELECT 1 FROM project_directories WHERE project_id=? AND workspace_id=?",
                (record.project_id, record.workspace_id),
            )).fetchone():
                raise KeyError(f"Workspace not registered for project: {record.workspace_id}")
            await db.execute(
                "INSERT INTO github_repositories(repo_id,repository,project_id,workspace_id,created_at) VALUES(?,?,?,?,?)",
                (record.repo_id, record.repository, record.project_id, record.workspace_id, now),
            )
        return record

    async def get_repository(self, repo_id: str) -> RepositoryBinding | None:
        async with self._connect() as db:
            row = await (await db.execute(
                "SELECT repo_id,repository,project_id,workspace_id FROM github_repositories WHERE repo_id=?",
                (repo_id,),
            )).fetchone()
        return RepositoryBinding(repo_id=row[0], repository=row[1], project_id=row[2], workspace_id=row[3]) if row else None

    async def upsert_snapshot(self, snapshot: RepoSnapshot) -> RepoSnapshot:
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            row = await (await db.execute(
                "SELECT snapshot_id,profile_json,profile_digest,created_at FROM github_repo_snapshots "
                "WHERE repo_id=? AND commit_sha=? AND tree_sha=? AND profile_schema_version=?",
                (snapshot.repo_id, snapshot.commit_sha, snapshot.tree_sha, snapshot.profile_schema_version),
            )).fetchone()
            if row:
                if json.loads(row[1]) != snapshot.profile or row[2] != snapshot.profile_digest:
                    raise GitHubRepositoryConflict("snapshot_identity_conflict")
                return RepoSnapshot(**(snapshot.model_dump() | {"snapshot_id": row[0], "profile": json.loads(row[1]),
                                                        "profile_digest": row[2], "created_at": _parse_datetime(row[3])}))
            await db.execute(
                "INSERT INTO github_repo_snapshots VALUES(?,?,?,?,?,?,?,?)",
                (snapshot.snapshot_id, snapshot.repo_id, snapshot.commit_sha, snapshot.tree_sha,
                 snapshot.profile_schema_version, _json(snapshot.profile), snapshot.profile_digest,
                 _datetime(snapshot.created_at)),
            )
        return snapshot

    async def create_or_get_work_item(self, repo_id: str, thread_key: str, kind: str, title: str,
                                      *, snapshot_id: str | None = None) -> WorkItem:
        now = _now()
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            row = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE repo_id=? AND thread_key=?", (repo_id, thread_key),
            )).fetchone()
            if row:
                if row[3] != kind:
                    raise GitHubRepositoryConflict("work_item_kind_conflict")
                if snapshot_id is not None and row[9] != snapshot_id:
                    if row[9] is not None:
                        raise GitHubRepositoryConflict("work_item_snapshot_conflict")
                    if row[6] is not None:
                        raise GitHubRepositoryConflict("work_item_snapshot_conflict")
                    snapshot = await (await db.execute(
                        "SELECT repo_id,commit_sha,profile_digest FROM github_repo_snapshots WHERE snapshot_id=?",
                        (snapshot_id,))).fetchone()
                    if snapshot is None or snapshot[0] != repo_id:
                        raise GitHubRepositoryConflict("snapshot_not_found")
                    await db.execute(
                        "UPDATE github_work_items SET snapshot_id=?,commit_sha=?,profile_digest=?,version=version+1,updated_at=? WHERE work_item_id=?",
                        (snapshot_id, snapshot[1], snapshot[2], now, row[0]))
                    row = await (await db.execute(
                        "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at FROM github_work_items WHERE work_item_id=?",
                        (row[0],))).fetchone()
                return _work_item(row)
            snapshot = None
            if snapshot_id is not None:
                snapshot = await (await db.execute(
                    "SELECT repo_id,commit_sha,profile_digest FROM github_repo_snapshots WHERE snapshot_id=?",
                    (snapshot_id,))).fetchone()
                if snapshot is None or snapshot[0] != repo_id:
                    raise GitHubRepositoryConflict("snapshot_not_found")
            item = WorkItem(work_item_id=str(uuid4()), repo_id=repo_id, thread_key=thread_key,
                            kind=kind, title=title, status="open", session_id=None,
                            snapshot_id=snapshot_id,
                            commit_sha=snapshot[1] if snapshot else None,
                            profile_digest=snapshot[2] if snapshot else None,
                            created_at=_parse_datetime(now), updated_at=_parse_datetime(now))
            await db.execute(
                "INSERT INTO github_work_items(work_item_id,repo_id,thread_key,kind,title,status,snapshot_id,commit_sha,profile_digest,created_at,updated_at) "
                "VALUES(?,?,?,?,?,'open',?,?,?,?,?)",
                (item.work_item_id, repo_id, thread_key, kind, title, snapshot_id,
                 item.commit_sha, item.profile_digest, now, now),
            )
        return item

    async def get_snapshot(self, snapshot_id: str):
        async with self._connect() as db:
            row = await (await db.execute(
                "SELECT snapshot_id,repo_id,commit_sha,tree_sha,profile_schema_version,profile_json,profile_digest,created_at "
                "FROM github_repo_snapshots WHERE snapshot_id=?", (snapshot_id,))).fetchone()
        if row is None:
            return None
        return RepoSnapshot(snapshot_id=row[0], repo_id=row[1], commit_sha=row[2], tree_sha=row[3],
                            profile_schema_version=row[4], profile=json.loads(row[5]), profile_digest=row[6],
                            created_at=_parse_datetime(row[7]))

    async def get_latest_snapshot(self, repo_id: str):
        async with self._connect() as db:
            row = await (await db.execute(
                "SELECT snapshot_id FROM github_repo_snapshots WHERE repo_id=? ORDER BY created_at DESC LIMIT 1",
                (repo_id,))).fetchone()
        return await self.get_snapshot(row[0]) if row else None

    async def get_work_item(self, work_item_id: str) -> WorkItem | None:
        async with self._connect() as db:
            row = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE work_item_id=?", (work_item_id,)
            )).fetchone()
        return _work_item(row) if row else None

    async def bind_work_item_session(self, work_item_id: str, session_id: str, *, expected_version: int) -> WorkItem:
        now = _now()
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            row = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE work_item_id=?", (work_item_id,)
            )).fetchone()
            if row is None:
                raise KeyError("work_item_not_found")
            if row[6] is not None:
                prior = await (await db.execute("SELECT status FROM sessions WHERE id=?", (row[6],))).fetchone()
                if row[6] != session_id and (prior is None or prior[0] != "deleted"):
                    raise GitHubRepositoryConflict("work_item_session_conflict")
                if row[6] == session_id:
                    return _work_item(row)
            if row[8] != expected_version:
                raise GitHubRepositoryConflict("work_item_version_conflict")
            if row[6] is None:
                cursor = await db.execute(
                    "UPDATE github_work_items SET session_id=?,version=version+1,updated_at=? "
                    "WHERE work_item_id=? AND session_id IS NULL AND version=?",
                    (session_id, now, work_item_id, expected_version),
                )
            else:
                cursor = await db.execute(
                    "UPDATE github_work_items SET session_id=?,version=version+1,updated_at=? "
                    "WHERE work_item_id=? AND session_id=? AND version=?",
                    (session_id, now, work_item_id, row[6], expected_version),
                )
            if cursor.rowcount != 1:
                raise GitHubRepositoryConflict("work_item_version_conflict")
            await db.execute("UPDATE github_work_items SET binding_state='bound',pending_session_id=NULL WHERE work_item_id=?", (work_item_id,))
            updated = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE work_item_id=?", (work_item_id,)
            )).fetchone()
        return _work_item(updated)

    async def prepare_session_binding(self, work_item_id: str, session_id: str, *, expected_version: int) -> WorkItem:
        now = _now()
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            row = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at FROM github_work_items WHERE work_item_id=?",
                (work_item_id,))).fetchone()
            if row is None:
                raise KeyError("work_item_not_found")
            if row[6] is not None and row[6] != session_id and row[12] == "bound":
                prior = await (await db.execute("SELECT status FROM sessions WHERE id=?", (row[6],))).fetchone()
                if prior is None or prior[0] != "deleted":
                    raise GitHubRepositoryConflict("work_item_session_conflict")
            if row[8] != expected_version and not (row[12] == "session_binding_pending" and row[13] == session_id):
                raise GitHubRepositoryConflict("work_item_version_conflict")
            if row[12] == "session_binding_pending" and row[13] == session_id:
                return _work_item(row)
            await db.execute(
                "UPDATE github_work_items SET binding_state='session_binding_pending',pending_session_id=?,version=version+1,updated_at=? WHERE work_item_id=? AND version=?",
                (session_id, now, work_item_id, expected_version))
            updated = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at FROM github_work_items WHERE work_item_id=?",
                (work_item_id,))).fetchone()
        return _work_item(updated)

    async def attach_work_item_run(self, work_item_id: str, run_id: str, *, expected_version: int) -> WorkItem:
        now = _now()
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            row = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE work_item_id=?", (work_item_id,)
            )).fetchone()
            if row is None:
                raise KeyError("work_item_not_found")
            if row[8] != expected_version:
                raise GitHubRepositoryConflict("work_item_version_conflict")
            if row[7] is not None:
                if row[7] != run_id:
                    raise GitHubRepositoryConflict("work_item_run_conflict")
                return _work_item(row)
            cursor = await db.execute(
                "UPDATE github_work_items SET run_id=?,version=version+1,updated_at=? "
                "WHERE work_item_id=? AND run_id IS NULL AND version=?",
                (run_id, now, work_item_id, expected_version),
            )
            if cursor.rowcount != 1:
                raise GitHubRepositoryConflict("work_item_version_conflict")
            updated = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE work_item_id=?", (work_item_id,)
            )).fetchone()
        return _work_item(updated)

    async def update_work_item_status(self, work_item_id: str, status: str, *, expected_version: int | None = None) -> WorkItem:
        if status not in {"open", "suggested", "accepted", "in_progress", "running", "waiting",
                          "review_ready", "draft_ready", "completed", "rejected", "stale", "failed", "closed"}:
            raise ValueError("invalid_work_item_status")
        now = _now()
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            row = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE work_item_id=?", (work_item_id,)
            )).fetchone()
            if row is None:
                raise KeyError("work_item_not_found")
            if expected_version is not None and row[8] != expected_version:
                raise GitHubRepositoryConflict("work_item_version_conflict")
            if row[5] == status:
                return _work_item(row)
            predicate = "work_item_id=? AND version=?" if expected_version is not None else "work_item_id=?"
            params = (status, now, work_item_id, expected_version) if expected_version is not None else (status, now, work_item_id)
            cursor = await db.execute(
                f"UPDATE github_work_items SET status=?,version=version+1,updated_at=? WHERE {predicate}", params
            )
            if cursor.rowcount != 1:
                raise GitHubRepositoryConflict("work_item_version_conflict")
            updated = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE work_item_id=?", (work_item_id,)
            )).fetchone()
        return _work_item(updated)

    async def list_work_items(self, *, statuses: tuple[str, ...] | None = None) -> list[WorkItem]:
        async with self._connect() as db:
            query = "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at FROM github_work_items"
            params: tuple[str, ...] = ()
            if statuses:
                query += " WHERE status IN (" + ",".join("?" for _ in statuses) + ")"
                params = statuses
            query += " ORDER BY created_at,work_item_id"
            rows = await db.execute_fetchall(query, params)
        return [_work_item(row) for row in rows]

    async def enqueue_trigger(self, trigger: Trigger) -> TriggerReceipt:
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            same_id = await (await db.execute(
                "SELECT source,dedupe_key,repo_id,thread_key,event_type,payload_json FROM github_triggers WHERE trigger_id=?",
                (trigger.trigger_id,),
            )).fetchone()
            if same_id and same_id != (trigger.source, trigger.dedupe_key, trigger.repo_id, trigger.thread_key,
                                       trigger.event_type, _json(trigger.payload)):
                raise GitHubRepositoryConflict("trigger_id_conflict")
            prior = await (await db.execute(
                "SELECT trigger_id,work_item_id,status,received_at FROM github_triggers WHERE source=? AND dedupe_key=?",
                (trigger.source, trigger.dedupe_key),
            )).fetchone()
            if prior:
                return TriggerReceipt(trigger_id=prior[0], work_item_id=prior[1], status=prior[2],
                                      created_at=_parse_datetime(prior[3]))
            if same_id:
                row = await (await db.execute(
                    "SELECT trigger_id,work_item_id,status,received_at FROM github_triggers WHERE trigger_id=?",
                    (trigger.trigger_id,),
                )).fetchone()
                return TriggerReceipt(trigger_id=row[0], work_item_id=row[1], status=row[2],
                                      created_at=_parse_datetime(row[3]))
            if not await (await db.execute("SELECT 1 FROM github_repositories WHERE repo_id=?", (trigger.repo_id,))).fetchone():
                raise KeyError(f"Repository not found: {trigger.repo_id}")
            item_row = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE repo_id=? AND thread_key=?",
                (trigger.repo_id, trigger.thread_key),
            )).fetchone()
            if item_row is None:
                now = _now()
                item = WorkItem(work_item_id=str(uuid4()), repo_id=trigger.repo_id,
                                thread_key=trigger.thread_key, kind=_kind_for_thread(trigger.thread_key),
                                title=trigger.event_type, status="open", session_id=None,
                                created_at=_parse_datetime(now), updated_at=_parse_datetime(now))
                await db.execute(
                    "INSERT INTO github_work_items(work_item_id,repo_id,thread_key,kind,title,status,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,'open',?,?)",
                    (item.work_item_id, item.repo_id, item.thread_key, item.kind, item.title, now, now),
                )
                item_row = (item.work_item_id, item.repo_id, item.thread_key, item.kind, item.title,
                            item.status, None, None, 0, None, None, None, "ready", None, now, now)
            item = _work_item(item_row)
            await db.execute(
                "INSERT INTO github_triggers(trigger_id,source,dedupe_key,external_event_id,client_request_id,repo_id,"
                "thread_key,event_type,occurred_at,received_at,payload_json,schema_version,work_item_id) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (trigger.trigger_id, trigger.source, trigger.dedupe_key, trigger.external_event_id,
                 trigger.client_request_id, trigger.repo_id, trigger.thread_key, trigger.event_type,
                 _datetime(trigger.occurred_at), _datetime(trigger.received_at), _json(trigger.payload),
                 trigger.schema_version, item.work_item_id),
            )
        return TriggerReceipt(trigger_id=trigger.trigger_id, work_item_id=item.work_item_id,
                              status="pending", created_at=trigger.received_at)

    def _connect(self):
        return _Connection(self.database_path)


class _Connection:
    def __init__(self, path):
        self.path = path
        self.db = None

    async def __aenter__(self):
        self.db = await aiosqlite.connect(self.path)
        await self.db.execute("PRAGMA foreign_keys=ON")
        await self.db.execute("PRAGMA busy_timeout=5000")
        return self.db

    async def __aexit__(self, exc_type, exc, tb):
        if exc_type is None:
            await self.db.commit()
        else:
            await self.db.rollback()
        await self.db.close()


def _kind_for_thread(thread_key):
    if thread_key.startswith("github-pr:"):
        return "pull_request"
    if thread_key.startswith("github-issue:"):
        return "issue"
    return "finding"


def _work_item(row):
    return WorkItem(work_item_id=row[0], repo_id=row[1], thread_key=row[2], kind=row[3], title=row[4],
                    status=row[5], session_id=row[6], run_id=row[7], version=row[8],
                    snapshot_id=row[9], commit_sha=row[10], profile_digest=row[11],
                    binding_state=row[12], pending_session_id=row[13],
                    created_at=_parse_datetime(row[14]), updated_at=_parse_datetime(row[15]))


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _now():
    return datetime.now(timezone.utc).isoformat()


def _datetime(value):
    return value.astimezone(timezone.utc).isoformat()

def _parse_datetime(value):
    return datetime.fromisoformat(value)
