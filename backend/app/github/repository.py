import json
import hashlib
import re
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
                """CREATE TABLE IF NOT EXISTS github_remote_repository_observations (
                    repo_id TEXT PRIMARY KEY REFERENCES github_repositories(repo_id) ON DELETE RESTRICT,
                    etag TEXT,
                    observation_json TEXT NOT NULL,
                    observed_at TEXT NOT NULL
                )""",
                """CREATE TABLE IF NOT EXISTS github_pull_request_observations (
                    repo_id TEXT NOT NULL REFERENCES github_repositories(repo_id) ON DELETE RESTRICT,
                    number INTEGER NOT NULL,
                    version INTEGER NOT NULL,
                    observation_json TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    PRIMARY KEY(repo_id, number)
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
            migrations = {row[0] for row in await (await db.execute("SELECT version FROM github_schema_migrations")).fetchall()}
            if 3 not in migrations:
                await db.execute("INSERT INTO github_schema_migrations(version, applied_at) VALUES(3, ?)", (_now(),))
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

    async def get_repository_by_name(self, repository: str) -> RepositoryBinding | None:
        async with self._connect() as db:
            row = await (await db.execute(
                "SELECT repo_id,repository,project_id,workspace_id FROM github_repositories WHERE repository=?",
                (repository,),
            )).fetchone()
        return RepositoryBinding(repo_id=row[0], repository=row[1], project_id=row[2], workspace_id=row[3]) if row else None

    async def list_repositories(self) -> list[RepositoryBinding]:
        async with self._connect() as db:
            rows = await db.execute_fetchall(
                "SELECT repo_id,repository,project_id,workspace_id FROM github_repositories ORDER BY created_at,repo_id"
            )
        return [RepositoryBinding(repo_id=row[0], repository=row[1], project_id=row[2], workspace_id=row[3])
                for row in rows]

    async def upsert_remote_repository(self, repo_id: str, observation: dict, etag: str | None) -> dict:
        if etag is not None and (not isinstance(etag, str) or len(etag) > 512 or "\r" in etag or "\n" in etag):
            raise ValueError("invalid_etag")
        payload_json = _bounded_public_json(observation)
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            binding = await (await db.execute(
                "SELECT repository FROM github_repositories WHERE repo_id=?", (repo_id,)
            )).fetchone()
            if binding is None:
                raise KeyError("repository_not_found")
            if observation.get("repository", "").casefold() != binding[0].casefold():
                raise GitHubRepositoryConflict("remote_repository_identity_conflict")
            await db.execute(
                "INSERT INTO github_remote_repository_observations(repo_id,etag,observation_json,observed_at) "
                "VALUES(?,?,?,?) ON CONFLICT(repo_id) DO UPDATE SET etag=excluded.etag, "
                "observation_json=excluded.observation_json,observed_at=excluded.observed_at",
                (repo_id, etag, payload_json, _now()),
            )
        return observation

    async def get_remote_repository_observation(self, repo_id: str) -> dict | None:
        async with self._connect() as db:
            row = await (await db.execute(
                "SELECT etag,observation_json FROM github_remote_repository_observations WHERE repo_id=?",
                (repo_id,),
            )).fetchone()
        return {"etag": row[0], "observation": json.loads(row[1])} if row else None

    async def upsert_pull_request_observation(self, repo_id: str, observation: dict) -> tuple[dict, bool]:
        payload_json = _validate_pull_request_observation(observation)
        number = observation["number"]
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            binding = await (await db.execute(
                "SELECT repository FROM github_repositories WHERE repo_id=?", (repo_id,)
            )).fetchone()
            if binding is None:
                raise KeyError("repository_not_found")
            expected_url = f"https://github.com/{binding[0]}/pull/{number}"
            if observation["html_url"].casefold() != expected_url.casefold():
                raise GitHubRepositoryConflict("pull_request_repository_mismatch")
            row = await (await db.execute(
                "SELECT version,observation_json FROM github_pull_request_observations WHERE repo_id=? AND number=?",
                (repo_id, number),
            )).fetchone()
            if row and row[1] == payload_json:
                return observation | {"version": row[0]}, False
            version = row[0] + 1 if row else 1
            await db.execute(
                "INSERT INTO github_pull_request_observations(repo_id,number,version,observation_json,observed_at) "
                "VALUES(?,?,?,?,?) ON CONFLICT(repo_id,number) DO UPDATE SET version=excluded.version, "
                "observation_json=excluded.observation_json,observed_at=excluded.observed_at",
                (repo_id, number, version, payload_json, _now()),
            )
        return observation | {"version": version}, True

    async def observe_pull_request_and_enqueue_trigger(self, repo_id: str, observation: dict, *,
                                                        occurred_at: datetime, observed_at: datetime | None = None):
        observed_at = observed_at or datetime.now(timezone.utc)
        if (observed_at.tzinfo is None or observed_at.utcoffset() is None
                or occurred_at.tzinfo is None or occurred_at.utcoffset() is None):
            raise ValueError("pull_request_timestamps_must_be_timezone_aware")
        payload_json = _validate_pull_request_observation(observation)
        requested_updated_at = observation["updated_at"]
        number = observation["number"]
        now = _now()
        thread_key = f"github-pr:{number}"
        async with self._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            binding = await (await db.execute(
                "SELECT repository FROM github_repositories WHERE repo_id=?", (repo_id,)
            )).fetchone()
            if binding is None:
                raise KeyError("repository_not_found")
            expected_url = f"https://github.com/{binding[0]}/pull/{number}"
            if observation["html_url"].casefold() != expected_url.casefold():
                raise GitHubRepositoryConflict("pull_request_repository_mismatch")

            current = await (await db.execute(
                "SELECT version,observation_json,observed_at FROM github_pull_request_observations "
                "WHERE repo_id=? AND number=?",
                (repo_id, number),
            )).fetchone()
            if current is not None:
                prior_observation = json.loads(current[1])
                prior_observed_at = _parse_datetime(current[2])
                prior_updated_at = _parse_datetime(prior_observation["updated_at"])
                incoming_updated_at = _parse_datetime(observation["updated_at"])
                if observed_at < prior_observed_at or incoming_updated_at < prior_updated_at:
                    observation = prior_observation
                    payload_json = current[1]
            changed = current is None or current[1] != payload_json
            version = (current[0] + 1) if current and changed else (current[0] if current else 1)
            digest = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
            dedupe_key = f"pr:{number}:{digest}"
            if changed:
                await db.execute(
                    "INSERT INTO github_pull_request_observations(repo_id,number,version,observation_json,observed_at) "
                    "VALUES(?,?,?,?,?) ON CONFLICT(repo_id,number) DO UPDATE SET version=excluded.version, "
                    "observation_json=excluded.observation_json,observed_at=excluded.observed_at",
                    (repo_id, number, version, payload_json, _datetime(observed_at)),
                )

            item_row = await (await db.execute(
                "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,"
                "commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                "FROM github_work_items WHERE repo_id=? AND thread_key=?", (repo_id, thread_key),
            )).fetchone()
            snapshot_row = await (await db.execute(
                "SELECT snapshot_id,commit_sha,profile_digest FROM github_repo_snapshots "
                "WHERE repo_id=? ORDER BY created_at DESC,snapshot_id DESC LIMIT 1", (repo_id,),
            )).fetchone()
            if item_row is None:
                item = WorkItem(
                    work_item_id=str(uuid4()), repo_id=repo_id, thread_key=thread_key,
                    kind="pull_request", title=observation["title"], status="open", session_id=None,
                    snapshot_id=snapshot_row[0] if snapshot_row else None,
                    commit_sha=snapshot_row[1] if snapshot_row else None,
                    profile_digest=snapshot_row[2] if snapshot_row else None,
                    created_at=_parse_datetime(now), updated_at=_parse_datetime(now),
                )
                await db.execute(
                    "INSERT INTO github_work_items(work_item_id,repo_id,thread_key,kind,title,status,snapshot_id,"
                    "commit_sha,profile_digest,created_at,updated_at) VALUES(?,?,?,'pull_request',?,'open',?,?,?,?,?)",
                    (item.work_item_id, repo_id, thread_key, observation["title"],
                     item.snapshot_id, item.commit_sha, item.profile_digest, now, now),
                )
                item_row = (item.work_item_id, repo_id, thread_key, "pull_request", observation["title"],
                            "open", None, None, 0, item.snapshot_id, item.commit_sha, item.profile_digest,
                            "ready", None, now, now)
            elif item_row[3] != "pull_request":
                raise GitHubRepositoryConflict("work_item_kind_conflict")
            elif (item_row[9] is None and snapshot_row is not None and item_row[6] is None
                  and item_row[7] is None and item_row[12] == "ready" and item_row[13] is None):
                await db.execute(
                    "UPDATE github_work_items SET snapshot_id=?,commit_sha=?,profile_digest=?,version=version+1,updated_at=? "
                    "WHERE work_item_id=?",
                    (snapshot_row[0], snapshot_row[1], snapshot_row[2], now, item_row[0]),
                )
                item_row = await (await db.execute(
                    "SELECT work_item_id,repo_id,thread_key,kind,title,status,session_id,run_id,version,snapshot_id,"
                    "commit_sha,profile_digest,binding_state,pending_session_id,created_at,updated_at "
                    "FROM github_work_items WHERE work_item_id=?", (item_row[0],),
                )).fetchone()
            item = _work_item(item_row)

            prior = await (await db.execute(
                "SELECT trigger_id,work_item_id,status,received_at FROM github_triggers "
                "WHERE source='github' AND dedupe_key=?", (dedupe_key,),
            )).fetchone()
            if prior is None:
                trigger_id = str(uuid4())
                received_at = datetime.now(timezone.utc)
                event_type = "pull_request.closed" if observation["state"] == "closed" else "pull_request.updated"
                payload = {
                    "number": number,
                    "observation_version": version,
                    "state": observation["state"],
                    "draft": observation["draft"],
                    "base_sha": observation["base_sha"],
                    "head_sha": observation["head_sha"],
                }
                trigger = Trigger(
                    trigger_id=trigger_id, source="github", external_event_id=dedupe_key,
                    client_request_id=None, repo_id=repo_id, thread_key=thread_key,
                    event_type=event_type,
                    occurred_at=(occurred_at if observation["updated_at"] == requested_updated_at
                                 else _parse_datetime(observation["updated_at"].replace("Z", "+00:00"))),
                    received_at=received_at,
                    payload=payload, schema_version=1,
                )
                await db.execute(
                    "INSERT INTO github_triggers(trigger_id,source,dedupe_key,external_event_id,client_request_id,"
                    "repo_id,thread_key,event_type,occurred_at,received_at,payload_json,schema_version,work_item_id) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (trigger.trigger_id, trigger.source, trigger.dedupe_key, trigger.external_event_id,
                     trigger.client_request_id, trigger.repo_id, trigger.thread_key, trigger.event_type,
                     _datetime(trigger.occurred_at), _datetime(trigger.received_at), _json(trigger.payload),
                     trigger.schema_version, item.work_item_id),
                )
                receipt = TriggerReceipt(trigger_id=trigger.trigger_id, work_item_id=item.work_item_id,
                    status="pending", created_at=trigger.received_at)
            else:
                receipt = TriggerReceipt(trigger_id=prior[0], work_item_id=prior[1], status=prior[2],
                    created_at=_parse_datetime(prior[3]))
        return observation | {"version": version}, changed, receipt

    async def get_pull_request_observation(self, repo_id: str, number: int) -> dict | None:
        async with self._connect() as db:
            row = await (await db.execute(
                "SELECT version,observation_json FROM github_pull_request_observations WHERE repo_id=? AND number=?",
                (repo_id, number),
            )).fetchone()
        return json.loads(row[1]) | {"version": row[0]} if row else None

    async def list_pull_request_observations(self, repo_id: str, *, limit: int = 100,
                                             before_number: int | None = None) -> list[dict]:
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("invalid_pull_request_observation_limit")
        if before_number is not None and (type(before_number) is not int or before_number < 1):
            raise ValueError("invalid_pull_request_observation_cursor")
        async with self._connect() as db:
            predicate = "repo_id=?"
            parameters: tuple = (repo_id,)
            if before_number is not None:
                predicate += " AND number<?"
                parameters += (before_number,)
            rows = await db.execute_fetchall(
                "SELECT version,observation_json FROM github_pull_request_observations "
                f"WHERE {predicate} ORDER BY number DESC LIMIT ?", parameters + (limit,)
            )
        return [json.loads(row[1]) | {"version": row[0]} for row in rows]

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


def _bounded_public_json(value: dict) -> str:
    if not isinstance(value, dict):
        raise ValueError("invalid_remote_observation")

    sensitive = {"authorization", "apikey", "credential", "password", "secret", "token"}

    def check(item):
        if isinstance(item, dict):
            for key, child in item.items():
                normalized = "".join(character for character in str(key).lower() if character.isalnum())
                if any(marker in normalized for marker in sensitive):
                    raise ValueError("remote_observation_contains_sensitive_field")
                check(child)
        elif isinstance(item, list):
            for child in item:
                check(child)

    check(value)
    encoded = _json(value)
    if len(encoded.encode("utf-8")) > 64 * 1024:
        raise ValueError("remote_observation_too_large")
    return encoded


def _validate_pull_request_observation(value: dict) -> str:
    required = {"number", "title", "state", "draft", "html_url", "updated_at", "base_sha", "head_sha"}
    if (not isinstance(value, dict) or set(value) != required
            or type(value["number"]) is not int or value["number"] < 1
            or not isinstance(value["title"], str) or not value["title"] or len(value["title"]) > 1000
            or not isinstance(value["state"], str) or value["state"] not in {"open", "closed"}
            or type(value["draft"]) is not bool
            or not isinstance(value["html_url"], str) or len(value["html_url"]) > 2048
            or not isinstance(value["updated_at"], str) or len(value["updated_at"]) > 100
            or not isinstance(value["base_sha"], str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", value["base_sha"])
            or not isinstance(value["head_sha"], str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", value["head_sha"])):
        raise ValueError("invalid_pull_request_observation")
    try:
        updated_at = datetime.fromisoformat(value["updated_at"].replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("invalid_pull_request_observation") from exc
    if updated_at.tzinfo is None or updated_at.utcoffset() is None:
        raise ValueError("invalid_pull_request_observation")
    return _bounded_public_json(value)


def _now():
    return datetime.now(timezone.utc).isoformat()


def _datetime(value):
    return value.astimezone(timezone.utc).isoformat()

def _parse_datetime(value):
    return datetime.fromisoformat(value)
