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
async def test_remote_repository_and_pull_request_observations_are_versioned(store):
    repo = binding()
    await store.bind_repository(repo)
    observation = {
        "repository": repo.repository,
        "default_branch": "main",
        "private": False,
        "html_url": "https://github.com/owner/repo",
    }
    assert await store.upsert_remote_repository(repo.repo_id, observation, '"repo-v1"') == observation
    assert await store.get_remote_repository_observation(repo.repo_id) == {
        "etag": '"repo-v1"', "observation": observation,
    }
    assert await store.list_repositories() == [repo]

    pull_request = {
        "number": 17, "title": "Update parser", "state": "open", "draft": False,
        "html_url": "https://github.com/owner/repo/pull/17", "updated_at": "2026-11-21T12:00:00Z",
        "base_sha": "a" * 40, "head_sha": "b" * 40,
    }
    stored, changed = await store.upsert_pull_request_observation(repo.repo_id, pull_request)
    assert changed is True
    assert stored == pull_request | {"version": 1}
    stored, changed = await store.upsert_pull_request_observation(repo.repo_id, pull_request)
    assert changed is False
    updated = pull_request | {"head_sha": "c" * 40, "updated_at": "2026-11-21T13:00:00Z"}
    stored, changed = await store.upsert_pull_request_observation(repo.repo_id, updated)
    assert changed is True
    assert stored == updated | {"version": 2}
    assert await store.list_pull_request_observations(repo.repo_id) == [updated | {"version": 2}]


@pytest.mark.asyncio
async def test_pull_request_observation_listing_is_bounded_and_cursorable(store):
    repo = binding()
    await store.bind_repository(repo)
    for number in (11, 12, 13):
        await store.upsert_pull_request_observation(repo.repo_id, {
            "number": number, "title": f"PR {number}", "state": "open", "draft": False,
            "html_url": f"https://github.com/owner/repo/pull/{number}",
            "updated_at": "2026-11-21T12:00:00Z", "base_sha": "a" * 40,
            "head_sha": hex(number)[2:].rjust(40, "0"),
        })
    first = await store.list_pull_request_observations(repo.repo_id, limit=2)
    second = await store.list_pull_request_observations(repo.repo_id, limit=2, before_number=first[-1]["number"])
    assert [item["number"] for item in first] == [13, 12]
    assert [item["number"] for item in second] == [11]


@pytest.mark.asyncio
async def test_pull_request_observation_and_trigger_commit_atomically(store):
    repo = binding()
    await store.bind_repository(repo)
    await store.upsert_snapshot(RepoSnapshot(
        snapshot_id="pin-pr-observation", repo_id=repo.repo_id, commit_sha="1" * 40,
        tree_sha="2" * 40, profile_schema_version=1, profile={"files": []},
        profile_digest="3" * 64, created_at=datetime(2026, 11, 21, 11, tzinfo=timezone.utc),
    ))
    observation = {
        "number": 17, "title": "Update parser", "state": "open", "draft": False,
        "html_url": "https://github.com/owner/repo/pull/17", "updated_at": "2026-11-21T12:00:00Z",
        "base_sha": "a" * 40, "head_sha": "b" * 40,
    }
    async with aiosqlite.connect(store.database_path) as db:
        await db.execute("""CREATE TRIGGER reject_github_trigger BEFORE INSERT ON github_triggers
            BEGIN SELECT RAISE(ABORT, 'injected trigger failure'); END""")
        await db.commit()

    with pytest.raises(aiosqlite.IntegrityError, match="injected trigger failure"):
        await store.observe_pull_request_and_enqueue_trigger(repo.repo_id, observation,
            occurred_at=datetime(2026, 11, 21, 12, tzinfo=timezone.utc))
    assert await store.get_pull_request_observation(repo.repo_id, 17) is None
    assert await store.list_work_items() == []

    async with aiosqlite.connect(store.database_path) as db:
        await db.execute("DROP TRIGGER reject_github_trigger")
        await db.commit()
    first_observation, first_changed, first_receipt = await store.observe_pull_request_and_enqueue_trigger(repo.repo_id, observation,
        occurred_at=datetime(2026, 11, 21, 12, tzinfo=timezone.utc))
    changed = observation | {"head_sha": "c" * 40, "updated_at": "2026-11-21T13:00:00Z"}
    second_observation, second_changed, second_receipt = await store.observe_pull_request_and_enqueue_trigger(repo.repo_id, changed,
        occurred_at=datetime(2026, 11, 21, 13, tzinfo=timezone.utc))
    assert first_changed is True and second_changed is True
    assert first_observation["version"] == 1 and second_observation["version"] == 2
    assert first_receipt.trigger_id != second_receipt.trigger_id
    item = (await store.list_work_items())[0]
    assert item.snapshot_id == "pin-pr-observation"
    assert item.commit_sha == "1" * 40


@pytest.mark.asyncio
async def test_existing_pr_work_item_pins_snapshot_after_repository_refresh(store):
    repo = binding()
    await store.bind_repository(repo)
    observation = {
        "number": 17, "title": "Update parser", "state": "open", "draft": False,
        "html_url": "https://github.com/owner/repo/pull/17", "updated_at": "2026-11-21T12:00:00Z",
        "base_sha": "a" * 40, "head_sha": "b" * 40,
    }
    await store.observe_pull_request_and_enqueue_trigger(repo.repo_id, observation,
        occurred_at=datetime(2026, 11, 21, 12, tzinfo=timezone.utc))
    await store.upsert_snapshot(RepoSnapshot(
        snapshot_id="pin-pr-late", repo_id=repo.repo_id, commit_sha="4" * 40,
        tree_sha="5" * 40, profile_schema_version=1, profile={"files": []},
        profile_digest="6" * 64, created_at=datetime(2026, 11, 21, 13, tzinfo=timezone.utc),
    ))
    changed = observation | {"head_sha": "c" * 40, "updated_at": "2026-11-21T13:00:00Z"}
    await store.observe_pull_request_and_enqueue_trigger(repo.repo_id, changed,
        occurred_at=datetime(2026, 11, 21, 13, tzinfo=timezone.utc))
    item = (await store.list_work_items())[0]
    assert item.snapshot_id == "pin-pr-late"
    assert item.commit_sha == "4" * 40


@pytest.mark.asyncio
async def test_stale_concurrent_pull_request_response_cannot_replace_new_observation(store):
    repo = binding()
    await store.bind_repository(repo)
    old = {
        "number": 17, "title": "Old", "state": "open", "draft": False,
        "html_url": "https://github.com/owner/repo/pull/17", "updated_at": "2026-11-21T12:00:00Z",
        "base_sha": "a" * 40, "head_sha": "b" * 40,
    }
    new = old | {"title": "New", "updated_at": "2026-11-21T13:00:00Z", "head_sha": "c" * 40}
    observed_early = datetime(2026, 11, 21, 12, 1, tzinfo=timezone.utc)
    observed_late = datetime(2026, 11, 21, 13, 1, tzinfo=timezone.utc)
    await store.observe_pull_request_and_enqueue_trigger(repo.repo_id, new,
        occurred_at=datetime(2026, 11, 21, 13, tzinfo=timezone.utc), observed_at=observed_late)
    stale, changed, _ = await store.observe_pull_request_and_enqueue_trigger(repo.repo_id, old,
        occurred_at=datetime(2026, 11, 21, 12, tzinfo=timezone.utc), observed_at=observed_early)
    assert changed is False
    assert stale["head_sha"] == "c" * 40
    async with aiosqlite.connect(store.database_path) as db:
        triggers = await db.execute_fetchall("SELECT payload_json FROM github_triggers")
    assert len(triggers) == 1
    assert '"head_sha":"' + "c" * 40 + '"' in triggers[0][0]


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

