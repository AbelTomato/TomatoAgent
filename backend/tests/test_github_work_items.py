import asyncio
import subprocess
from uuid import UUID, uuid4

import aiosqlite
import pytest

from app.github.models import RepositoryBinding, RepoSnapshot
from datetime import datetime, timezone
from app.github.repository import GitHubRepositoryConflict, GitHubRepositoryStore
from app.github.work_items import WorkItemService
from app.runs.models import RunRepositoryConflict
from app.runs.repository import RunRepository
from app.sessions.repository import SessionRepository
from app.workspaces.service import WorkspaceService


@pytest.fixture
async def services(tmp_path):
    database = tmp_path / "runtime.sqlite3"
    async with aiosqlite.connect(database) as db:
        await db.executescript(
            """
            CREATE TABLE desktop_project_metadata(project_id TEXT PRIMARY KEY);
            CREATE TABLE project_directories(project_id TEXT, workspace_id TEXT);
            INSERT INTO desktop_project_metadata VALUES ('project-1'), ('project-2');
            INSERT INTO project_directories VALUES ('project-1', 'workspace-1'), ('project-2', 'workspace-2');
            """
        )
        await db.commit()
    workspaces = WorkspaceService(tmp_path / "managed", allowed_roots=[tmp_path])
    source_one, source_two = tmp_path / "original-repo-1", tmp_path / "original-repo-2"
    source_one.mkdir()
    source_two.mkdir()
    original_one = await workspaces.register_original(source_one, selected_by_desktop=True)
    original_two = await workspaces.register_original(source_two, selected_by_desktop=True)
    async with aiosqlite.connect(database) as db:
        await db.execute("DELETE FROM project_directories")
        await db.execute("INSERT INTO project_directories VALUES ('project-1', ?)", (original_one.workspace_id,))
        await db.execute("INSERT INTO project_directories VALUES ('project-2', ?)", (original_two.workspace_id,))
        await db.commit()
    sessions = SessionRepository(database)
    runs = RunRepository(database)
    await sessions.init()
    await runs.init()
    github = GitHubRepositoryStore(database)
    await github.init()
    first = RepositoryBinding(repo_id="repo-1", repository="owner/one", project_id="project-1", workspace_id=original_one.workspace_id)
    second = RepositoryBinding(repo_id="repo-2", repository="owner/two", project_id="project-2", workspace_id=original_two.workspace_id)
    await github.bind_repository(first)
    await github.bind_repository(second)
    managed = await workspaces.create()
    managed_repo_1 = await workspaces.create(source_one)
    managed_repo_2 = await workspaces.create(source_two)
    service = WorkItemService(github, sessions, runs=runs, workspaces=workspaces)
    service.managed_workspace_id = managed.workspace_id
    service.managed_repo_1 = managed_repo_1.workspace_id
    service.managed_repo_2 = managed_repo_2.workspace_id
    return service, github, sessions, runs


@pytest.mark.asyncio
async def test_open_reuses_identity_and_conflicting_kind_is_rejected(services):
    service, _, _, _ = services
    first = await service.open("repo-1", "github-pr:7", "pull_request", "Fix")
    again = await service.open("repo-1", "github-pr:7", "pull_request", "Changed")
    assert again.work_item_id == first.work_item_id
    assert again.title == "Fix"
    with pytest.raises(GitHubRepositoryConflict, match="work_item_kind_conflict"):
        await service.open("repo-1", "github-pr:7", "finding", "Conflict")


@pytest.mark.asyncio
async def test_open_pins_immutable_snapshot_provenance_and_rejects_missing(services):
    service, github, _, _ = services
    snapshot = RepoSnapshot(snapshot_id="snap-1", repo_id="repo-1", commit_sha="a" * 40,
                            tree_sha="b" * 40, profile_schema_version=1, profile={"files": []},
                            profile_digest="c" * 64, created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-pr:provenance", "pull_request", "PR", snapshot_id="snap-1")
    assert item.snapshot_id == "snap-1"
    assert item.commit_sha == "a" * 40
    assert item.profile_digest == "c" * 64
    with pytest.raises(GitHubRepositoryConflict, match="snapshot_not_found"):
        await service.open("repo-1", "github-pr:missing", "pull_request", "PR", snapshot_id="missing")


@pytest.mark.asyncio
async def test_ensure_session_is_one_per_work_item_and_repo_scoped(services):
    service, _, _, _ = services
    one = await service.open("repo-1", "github-pr:1", "pull_request", "One")
    two = await service.open("repo-1", "github-pr:2", "pull_request", "Two")
    other_repo = await service.open("repo-2", "github-pr:1", "pull_request", "Other")
    sessions = await asyncio.gather(
        *(service.ensure_session(one.work_item_id) for _ in range(8))
    )
    assert len({session.id for session in sessions}) == 1
    assert (await service.ensure_session(two.work_item_id)).id != sessions[0].id
    assert (await service.ensure_session(other_repo.work_item_id)).id not in {session.id for session in sessions}


@pytest.mark.asyncio
async def test_separate_service_instances_concurrently_ensure_one_session(services):
    service, github, sessions, runs = services
    item = await service.open("repo-1", "github-pr:cross-instance", "pull_request", "Cross instance")
    other = WorkItemService(github, sessions, runs=runs, workspaces=service.workspaces)
    results = await asyncio.gather(service.ensure_session(item.work_item_id), other.ensure_session(item.work_item_id))
    assert results[0].id == results[1].id


@pytest.mark.asyncio
async def test_ensure_session_replaces_deleted_runtime_session(services):
    service, github, sessions, _ = services
    item = await service.open("repo-1", "github-issue:deleted", "issue", "Deleted")
    first = await service.ensure_session(item.work_item_id)
    await sessions.delete_session(first.id)
    second = await service.ensure_session(item.work_item_id)
    assert second.id != first.id
    refreshed = await github.get_work_item(item.work_item_id)
    assert refreshed.session_id == str(second.id)


@pytest.mark.asyncio
async def test_pending_session_binding_reconciles_after_service_restart(services):
    service, github, sessions, _ = services
    item = await service.open("repo-1", "github-issue:pending", "issue", "Pending")
    pending_id = str(uuid4())
    await github.prepare_session_binding(item.work_item_id, pending_id, expected_version=item.version)
    restarted = WorkItemService(github, sessions, runs=services[3])
    session = await restarted.ensure_session(item.work_item_id)
    assert str(session.id) == pending_id
    assert (await github.get_work_item(item.work_item_id)).binding_state == "bound"


@pytest.mark.asyncio
async def test_separate_service_instances_reconcile_same_pending_session(services):
    service, github, sessions, runs = services
    item = await service.open("repo-1", "github-issue:pending-race", "issue", "Pending")
    pending = await github.prepare_session_binding(item.work_item_id, str(uuid4()), expected_version=item.version)
    second = WorkItemService(github, sessions, runs=runs, workspaces=service.workspaces)
    results = await asyncio.gather(service.ensure_session(item.work_item_id), second.ensure_session(item.work_item_id))
    assert results[0].id == results[1].id == UUID(pending.pending_session_id)


@pytest.mark.asyncio
async def test_deleted_pending_session_gets_fresh_uuid_after_restart(services):
    service, github, sessions, runs = services
    item = await service.open("repo-1", "github-issue:pending-deleted", "issue", "Pending")
    pending_id = str(uuid4())
    await github.prepare_session_binding(item.work_item_id, pending_id, expected_version=item.version)
    await sessions.create_session({}, session_id=UUID(pending_id))
    await sessions.delete_session(UUID(pending_id))
    restarted = WorkItemService(github, sessions, runs=runs)
    session = await restarted.ensure_session(item.work_item_id)
    assert str(session.id) != pending_id
    assert session.status != "deleted"


@pytest.mark.asyncio
async def test_separate_service_instances_race_recovering_deleted_pending_session(services):
    service, github, sessions, runs = services
    item = await service.open("repo-1", "github-issue:pending-deleted-race", "issue", "Pending")
    old_id = UUID(str(uuid4()))
    await github.prepare_session_binding(item.work_item_id, str(old_id), expected_version=item.version)
    await sessions.create_session({}, session_id=old_id)
    await sessions.delete_session(old_id)
    other = WorkItemService(github, sessions, runs=runs, workspaces=service.workspaces)
    first, second = await asyncio.gather(
        service.ensure_session(item.work_item_id), other.ensure_session(item.work_item_id)
    )
    assert first.id == second.id
    assert first.id != old_id
    assert first.status != "deleted"


@pytest.mark.asyncio
async def test_concurrent_store_initialization_is_migration_safe(tmp_path):
    path = tmp_path / "concurrent.sqlite3"
    async with aiosqlite.connect(path) as db:
        await db.executescript("CREATE TABLE desktop_project_metadata(project_id TEXT PRIMARY KEY); CREATE TABLE sessions(id TEXT PRIMARY KEY);")
        await db.commit()
    await asyncio.gather(*(GitHubRepositoryStore(path).init() for _ in range(8)))
    async with aiosqlite.connect(path) as db:
        rows = await db.execute_fetchall("SELECT version FROM github_schema_migrations ORDER BY version")
    assert [row[0] for row in rows] == [1, 2]


@pytest.mark.asyncio
async def test_attach_run_is_versioned_and_validates_authoritative_run(services):
    service, _, _, runs = services
    item = await service.open("repo-1", "github-issue:9", "issue", "Issue")
    session = await service.ensure_session(item.work_item_id)
    item = await services[1].get_work_item(item.work_item_id)
    run = await runs.create_session_run(session.id, "assistant", {"message": "x"}, service.managed_repo_1, "request-1")
    attached = await service.attach_run(item.work_item_id, str(run.id), expected_version=item.version)
    assert attached.run_id == str(run.id)
    assert attached.version == item.version + 1
    repeated = await service.attach_run(attached.work_item_id, str(run.id), expected_version=attached.version)
    assert repeated.version == attached.version
    with pytest.raises(RunRepositoryConflict, match="version_conflict"):
        await service.attach_run(item.work_item_id, str(run.id), expected_version=item.version - 1)
    with pytest.raises(ValueError, match="run_session_mismatch"):
        other_item = await service.open("repo-1", "github-issue:10", "issue", "Other")
        other_session = await service.ensure_session(other_item.work_item_id)
        other = await runs.create_session_run(other_session.id, "assistant", {"message": "y"}, None, "request-2")
        await service.attach_run(item.work_item_id, str(other.id), expected_version=attached.version)


@pytest.mark.asyncio
async def test_attach_run_requires_authority_and_rejects_original_workspace(services):
    service, _, _, runs = services
    item = await service.open("repo-1", "github-issue:authority", "issue", "Issue")
    session = await service.ensure_session(item.work_item_id)
    current = await services[1].get_work_item(item.work_item_id)
    with pytest.raises(RuntimeError, match="authoritative_run_repository_required"):
        await WorkItemService(services[1], services[2]).attach_run(item.work_item_id, "run", current.version)
    binding = await services[1].get_repository(item.repo_id)
    run = await runs.create_session_run(session.id, "assistant", {"message": "x"}, binding.workspace_id, "request-authority")
    with pytest.raises(ValueError, match="original_workspace_forbidden"):
        await service.attach_run(item.work_item_id, str(run.id), expected_version=current.version)
    other_item = await service.open("repo-1", "github-issue:no-workspace", "issue", "No workspace")
    other_session = await service.ensure_session(other_item.work_item_id)
    other_current = await services[1].get_work_item(other_item.work_item_id)
    no_workspace_run = await runs.create_session_run(other_session.id, "assistant", {"message": "z"}, None, "request-no-workspace")
    with pytest.raises(ValueError, match="managed_workspace_required"):
        await service.attach_run(other_item.work_item_id, str(no_workspace_run.id), expected_version=other_current.version)


@pytest.mark.asyncio
async def test_attach_run_rejects_managed_workspace_from_other_repository(services):
    service, _, _, runs = services
    item = await service.open("repo-1", "github-issue:wrong-workspace", "issue", "Issue")
    session = await service.ensure_session(item.work_item_id)
    current = await services[1].get_work_item(item.work_item_id)
    run = await runs.create_session_run(session.id, "assistant", {"message": "x"}, service.managed_repo_2, "request-wrong-workspace")
    with pytest.raises(ValueError, match="workspace_repository_mismatch"):
        await service.attach_run(item.work_item_id, str(run.id), expected_version=current.version)


@pytest.mark.asyncio
async def test_lifecycle_mapping_preserves_run_authority_and_unknown_side_effect_waits(services):
    service, _, _, runs = services
    item = await service.open("repo-1", "github-pr:11", "pull_request", "Lifecycle")
    session = await service.ensure_session(item.work_item_id)
    item = await services[1].get_work_item(item.work_item_id)
    run = await runs.create_session_run(session.id, "assistant", {"message": "x"}, service.managed_repo_1, "request-11")
    item = await service.attach_run(item.work_item_id, str(run.id), expected_version=item.version)
    for run_status, item_status in {
        "queued": "accepted", "running": "running", "waiting": "waiting",
        "completed": "completed",
    }.items():
        await runs.update_status(run.id, run_status, expected_version=(await runs.get_run(run.id)).version)
        item = await service.sync_status(item.work_item_id)
        assert item.status == item_status
    assert service.map_run_status("queued") == "accepted"
    assert service.map_run_status("waiting") == "waiting"
    assert service.map_run_status("failed") == "failed"
    assert service.map_run_status("cancelled") == "rejected"


@pytest.mark.asyncio
async def test_recover_incomplete_delegates_worker_without_replaying_unknown_side_effects(services):
    service, _, _, _ = services
    observations = await service.recover_incomplete()
    assert observations == []


@pytest.mark.asyncio
async def test_real_git_managed_workspace_isolated_diffable_and_cleanable(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "README.md").write_text("before\n")
    for args in (
        ("git", "init", "-q", str(source)),
        ("git", "-C", str(source), "config", "user.email", "test@example.com"),
        ("git", "-C", str(source), "config", "user.name", "Test"),
        ("git", "-C", str(source), "add", "."),
        ("git", "-C", str(source), "commit", "-qm", "initial"),
    ):
        subprocess.run(args, check=True)
    original = (source / "README.md").read_text()
    service = WorkspaceService(tmp_path / "managed", allowed_roots=[tmp_path])
    workspace = await service.create(source)
    (workspace.repo_path / "README.md").write_text("after\n")
    diff = await service.diff(workspace.workspace_id)
    assert (source / "README.md").read_text() == original
    assert "before" in diff and "after" in diff
    await service.cleanup(workspace.workspace_id)
    assert not workspace.repo_path.exists()

