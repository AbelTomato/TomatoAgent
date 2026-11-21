import asyncio
from datetime import datetime, timezone
from uuid import uuid4

import aiosqlite
import pytest

from app.github.models import RepositoryBinding, RepoSnapshot, Trigger
from app.github.repository import GitHubRepositoryStore, GitHubRepositoryConflict


@pytest.fixture
async def store(tmp_path):
    path = tmp_path / "github.sqlite3"
    async with aiosqlite.connect(path) as db:
        await db.execute("CREATE TABLE desktop_project_metadata(project_id TEXT PRIMARY KEY)")
        await db.execute("CREATE TABLE project_directories(project_id TEXT, workspace_id TEXT)")
        await db.execute("CREATE TABLE sessions(id TEXT PRIMARY KEY)")
        await db.execute("INSERT INTO desktop_project_metadata VALUES ('project-1')")
        await db.execute("INSERT INTO project_directories VALUES ('project-1', 'workspace-1')")
        await db.commit()
    result = GitHubRepositoryStore(path)
    await result.init()
    return result


def binding(repo_id=None, **kwargs):
    return RepositoryBinding(**({
        "repo_id": repo_id or str(uuid4()), "repository": "owner/repo",
        "project_id": "project-1", "workspace_id": "workspace-1",
    } | kwargs))


def trigger(repo_id, external_event_id="delivery-1"):
    now = datetime.now(timezone.utc)
    return Trigger(
        trigger_id=str(uuid4()), source="github", external_event_id=external_event_id,
        client_request_id=None, repo_id=repo_id, thread_key="github-pr:17",
        event_type="pull_request_review", occurred_at=now, received_at=now,
        payload={"action": "submitted"}, schema_version=1,
    )


@pytest.mark.asyncio
async def test_binding_is_immutable_idempotent_and_requires_existing_project(store):
    record = binding()
    assert await store.bind_repository(record) == record
    assert await store.bind_repository(record) == record
    with pytest.raises(GitHubRepositoryConflict):
        await store.bind_repository(record.model_copy(update={"workspace_id": "other"}))
    with pytest.raises(KeyError):
        await store.bind_repository(binding(project_id="missing", repository="other/repo"))
    with pytest.raises(KeyError):
        await store.bind_repository(binding(repository="third/repo", workspace_id="unregistered-workspace"))
    assert await store.get_repository(record.repo_id) == record


@pytest.mark.asyncio
async def test_snapshots_are_immutable_and_work_item_create_or_get_is_transactional(store):
    repo = binding()
    await store.bind_repository(repo)
    now = datetime.now(timezone.utc)
    snapshot = RepoSnapshot(
        snapshot_id=str(uuid4()), repo_id=repo.repo_id, commit_sha="a" * 40,
        tree_sha="b" * 40, profile_schema_version=1, profile={"languages": ["Python"]},
        profile_digest="c" * 64, created_at=now,
    )
    assert await store.upsert_snapshot(snapshot) == snapshot
    assert await store.upsert_snapshot(snapshot) == snapshot
    with pytest.raises(GitHubRepositoryConflict):
        await store.upsert_snapshot(snapshot.model_copy(update={"profile_digest": "d" * 64}))

    first = await store.create_or_get_work_item(repo.repo_id, "github-pr:17", "pull_request", "First")
    second = await store.create_or_get_work_item(repo.repo_id, "github-pr:17", "pull_request", "Changed")
    assert first.work_item_id == second.work_item_id
    assert second.title == "First"
    with pytest.raises(GitHubRepositoryConflict):
        await store.create_or_get_work_item(repo.repo_id, "github-pr:17", "finding", "Conflict")


@pytest.mark.asyncio
async def test_trigger_delivery_is_deduplicated_across_concurrent_calls_and_reopen(store, tmp_path):
    repo = binding()
    await store.bind_repository(repo)
    receipts = await asyncio.gather(*(store.enqueue_trigger(trigger(repo.repo_id)) for _ in range(8)))
    assert len({receipt.trigger_id for receipt in receipts}) == 1
    assert len({receipt.work_item_id for receipt in receipts}) == 1
    item = await store.create_or_get_work_item(repo.repo_id, "github-pr:17", "pull_request", "Changed")
    assert receipts[0].work_item_id == item.work_item_id

    reopened = GitHubRepositoryStore(tmp_path / "github.sqlite3")
    await reopened.init()
    assert await reopened.get_repository(repo.repo_id) == repo
    assert (await reopened.enqueue_trigger(trigger(repo.repo_id))).trigger_id == receipts[0].trigger_id


@pytest.mark.asyncio
async def test_reused_trigger_id_with_different_identity_conflicts(store):
    repo = binding()
    await store.bind_repository(repo)
    first = trigger(repo.repo_id)
    await store.enqueue_trigger(first)
    with pytest.raises(GitHubRepositoryConflict):
        await store.enqueue_trigger(first.model_copy(update={"external_event_id": "delivery-2"}))


@pytest.mark.asyncio
async def test_child_foreign_keys_restrict_repository_deletion(store):
    repo = binding()
    await store.bind_repository(repo)
    await store.create_or_get_work_item(repo.repo_id, "github-pr:17", "pull_request", "PR")
    with pytest.raises(aiosqlite.IntegrityError):
        async with aiosqlite.connect(store.database_path) as db:
            await db.execute("PRAGMA foreign_keys=ON")
            await db.execute("DELETE FROM github_repositories WHERE repo_id=?", (repo.repo_id,))
            await db.commit()

