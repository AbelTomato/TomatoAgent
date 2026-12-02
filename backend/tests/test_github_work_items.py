import asyncio
import json
import os
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path
from uuid import UUID, uuid4

import aiosqlite
import pytest

from app.github.models import RepositoryBinding, RepoSnapshot
from datetime import datetime, timezone
from app.github.repository import GitHubRepositoryConflict, GitHubRepositoryStore
from app.github.work_items import WorkItemService
from app.github.git_workspace import GitWorkspaceSnapshotProvider, GitWorkspaceError
from app.runs.models import RunRepositoryConflict
from app.runs.repository import RunRepository
from app.sessions.repository import SessionRepository
from app.workspaces.service import WorkspaceService


async def pin_repository_context(github, repo_id, snapshot_id="test-snapshot"):
    snapshot = RepoSnapshot(
        snapshot_id=snapshot_id, repo_id=repo_id, commit_sha="a" * 40, tree_sha="b" * 40,
        profile_schema_version=1, profile={"files": []}, profile_digest="c" * 64,
        created_at=datetime.now(timezone.utc),
    )
    await github.upsert_snapshot(snapshot)


@pytest.mark.asyncio
async def test_git_runner_cancellation_terminates_child_process(tmp_path):
    if os.name == "nt":
        pytest.skip("process existence checks are platform-specific")
    pid_file = tmp_path / "child.pid"
    code = "import os, pathlib, sys, time; pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(30)"
    task = asyncio.create_task(GitWorkspaceSnapshotProvider._run(
        (sys.executable, "-c", code, str(pid_file)), timeout=60
    ))
    deadline = time.monotonic() + 3
    while not pid_file.exists() and time.monotonic() < deadline:
        await asyncio.sleep(0.01)
    assert pid_file.exists()
    child_pid = int(pid_file.read_text())
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    with pytest.raises(ProcessLookupError):
        os.kill(child_pid, 0)


@pytest.mark.asyncio
async def test_git_runner_disables_hooks_lazy_fetch_and_external_helpers(monkeypatch):
    captured = {}
    captured_argv = []

    class EmptyStream:
        async def read(self, _size):
            return b""

    class CompletedProcess:
        returncode = 0
        stdout = EmptyStream()
        stderr = EmptyStream()
        stdin = None

        async def wait(self):
            return 0

    async def fake_create_subprocess_exec(*argv, **kwargs):
        captured_argv.append(argv)
        captured.update(kwargs["env"])
        return CompletedProcess()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_create_subprocess_exec)
    monkeypatch.setattr("app.github.git_workspace.shutil.which", lambda _name: "/opt/git/bin/git")
    await GitWorkspaceSnapshotProvider._run(("git", "--version"), timeout=1)
    assert captured_argv[0][0] == "/opt/git/bin/git"
    assert "/opt/git/bin" in captured["PATH"].split(os.pathsep)
    assert captured["GIT_NO_LAZY_FETCH"] == "1"
    assert captured["GIT_CONFIG_KEY_0"] == "uploadpack.packObjectsHook"
    assert captured["GIT_CONFIG_KEY_1"] == "uploadpack.advertiseRefsHook"
    assert captured["GIT_CONFIG_KEY_5"] == "credential.helper"
    assert captured["GIT_CONFIG_KEY_6"] == "protocol.ext.allow"
    assert captured["GIT_CONFIG_VALUE_6"] == "never"


@pytest.mark.asyncio
@pytest.mark.parametrize(("version", "error"), [
    (b"git version 2.31.0\n", None),
    (b"git version 2.53.0.windows.1\n", None),
    (b"git version 2.30.9\n", "git_version_unsupported"),
    (b"unknown\n", "git_version_unrecognized"),
])
async def test_git_runner_requires_supported_git_version(monkeypatch, version, error):
    provider = GitWorkspaceSnapshotProvider(None, None)

    async def fake_run(*_args, **_kwargs):
        return version

    monkeypatch.setattr(provider, "_run", fake_run)
    if error:
        with pytest.raises(GitWorkspaceError, match=error):
            await provider._require_supported_git()
    else:
        await provider._require_supported_git()


@pytest.mark.asyncio
async def test_git_directory_scan_bounds_empty_directory_count(tmp_path, monkeypatch):
    root = tmp_path / "git-dir"
    root.mkdir()
    for name in ("one", "two", "three"):
        (root / name).mkdir()
    monkeypatch.setattr(GitWorkspaceSnapshotProvider, "MAX_GIT_DIRS", 2)
    provider = GitWorkspaceSnapshotProvider(None, None)
    with pytest.raises(GitWorkspaceError, match="too_large"):
        await provider._check_git_dir(root, "unsafe", "too_large")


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
async def test_pull_request_session_waits_until_repository_snapshot_is_pinned(services):
    service, github, _, _ = services
    item = await service.open("repo-1", "github-pr:await-snapshot", "pull_request", "PR")
    with pytest.raises(ValueError, match="work_item_context_not_pinned"):
        await service.ensure_session(item.work_item_id)
    assert (await github.get_work_item(item.work_item_id)).session_id is None

    snapshot = RepoSnapshot(snapshot_id="late-repo-snapshot", repo_id="repo-1", commit_sha="a" * 40,
        tree_sha="b" * 40, profile_schema_version=1, profile={"files": []}, profile_digest="c" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    pinned = await service.open("repo-1", item.thread_key, "pull_request", "PR")
    assert pinned.snapshot_id == snapshot.snapshot_id
    session = await service.ensure_session(item.work_item_id)
    assert session is not None


@pytest.mark.asyncio
async def test_ensure_session_is_one_per_work_item_and_repo_scoped(services):
    service, github, _, _ = services
    await pin_repository_context(github, "repo-1")
    await pin_repository_context(github, "repo-2", "other-repo-snapshot")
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
    await pin_repository_context(github, "repo-1")
    item = await service.open("repo-1", "github-pr:cross-instance", "pull_request", "Cross instance")
    other = WorkItemService(github, sessions, runs=runs, workspaces=service.workspaces)
    results = await asyncio.gather(service.ensure_session(item.work_item_id), other.ensure_session(item.work_item_id))
    assert results[0].id == results[1].id


@pytest.mark.asyncio
async def test_stale_coordinator_reuses_session_bound_before_its_first_transaction(services):
    service, github, sessions, runs = services
    await pin_repository_context(github, "repo-1")
    item = await service.open("repo-1", "github-pr:stale-coordinator", "pull_request", "Stale coordinator")
    stale_item = await github.get_work_item(item.work_item_id)
    winner = await service.ensure_session(item.work_item_id)

    class StaleFirstRead:
        def __init__(self, store):
            self.store = store
            self.first = True

        async def get_work_item(self, work_item_id):
            if self.first:
                self.first = False
                return stale_item
            return await self.store.get_work_item(work_item_id)

        def __getattr__(self, name):
            return getattr(self.store, name)

    stale_service = WorkItemService(StaleFirstRead(github), sessions, runs=runs, workspaces=service.workspaces)
    result = await stale_service.ensure_session(item.work_item_id)
    assert result.id == winner.id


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
    assert [row[0] for row in rows] == [1, 2, 3]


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
async def test_pinned_git_workspace_uses_exact_commit_and_excludes_dirty_and_untracked(services, tmp_path):
    service, github, _, _ = services
    original = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(original), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(original), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(original), "config", "user.name", "Test"), check=True)
    (original / "app.py").write_text("first\n")
    subprocess.run(("git", "-C", str(original), "add", "app.py"), check=True)
    subprocess.run(("git", "-C", str(original), "commit", "-qm", "first"), check=True)
    pinned_commit = subprocess.check_output(("git", "-C", str(original), "rev-parse", "HEAD")).decode().strip()
    pinned_tree = subprocess.check_output(("git", "-C", str(original), "rev-parse", "HEAD^{tree}")).decode().strip()
    snapshot = RepoSnapshot(snapshot_id="pin-first", repo_id="repo-1", commit_sha=pinned_commit,
        tree_sha=pinned_tree, profile_schema_version=1, profile={"files": []},
        profile_digest="d" * 64, created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-issue:pinned", "issue", "Pinned", snapshot_id=snapshot.snapshot_id)
    (original / "app.py").write_text("second commit\n")
    subprocess.run(("git", "-C", str(original), "add", "app.py"), check=True)
    subprocess.run(("git", "-C", str(original), "commit", "-qm", "second"), check=True)
    (original / "app.py").write_text("dirty working tree\n")
    (original / "untracked-secret.txt").write_text("untracked secret\n")
    provider = GitWorkspaceSnapshotProvider(github, service.workspaces)
    workspace = await provider.prepare(item)
    assert (workspace.repo_path / "app.py").read_text() == "first\n"
    assert not (workspace.repo_path / "untracked-secret.txt").exists()
    _, metadata = service.workspaces._metadata(workspace.workspace_id)
    assert metadata["pinned_commit_sha"] == pinned_commit
    assert metadata["pinned_tree_sha"] == pinned_tree
    assert (original / "app.py").read_text() == "dirty working tree\n"
    assert (original / "untracked-secret.txt").read_text() == "untracked secret\n"
    session = await service.ensure_session(item.work_item_id)
    current_item = await github.get_work_item(item.work_item_id)
    run = await services[3].create_session_run(session.id, "assistant", {"message": "inspect pinned source"},
        workspace.workspace_id, "request-pinned-success")
    attached = await service.attach_run(item.work_item_id, str(run.id), expected_version=current_item.version)
    assert attached.run_id == str(run.id)
    await service.workspaces.cleanup(workspace.workspace_id)
    assert (original / "app.py").read_text() == "dirty working tree\n"


@pytest.mark.asyncio
async def test_pinned_git_workspace_rejects_missing_commit_and_changed_binding(services, tmp_path):
    service, github, _, _ = services
    original = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(original), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(original), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(original), "config", "user.name", "Test"), check=True)
    (original / "file.txt").write_text("one\n")
    subprocess.run(("git", "-C", str(original), "add", "."), check=True)
    subprocess.run(("git", "-C", str(original), "commit", "-qm", "one"), check=True)
    commit = subprocess.check_output(("git", "-C", str(original), "rev-parse", "HEAD")).decode().strip()
    tree = subprocess.check_output(("git", "-C", str(original), "rev-parse", "HEAD^{tree}")).decode().strip()
    snapshot = RepoSnapshot(snapshot_id="pin-missing", repo_id="repo-1", commit_sha=commit,
        tree_sha=tree, profile_schema_version=1, profile={"files": []}, profile_digest="e" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-issue:missing-commit", "issue", "Pinned", snapshot_id=snapshot.snapshot_id)
    branch = subprocess.check_output(("git", "-C", str(original), "symbolic-ref", "--short", "HEAD")).decode().strip()
    subprocess.run(("git", "-C", str(original), "update-ref", "-d", f"refs/heads/{branch}"), check=False)
    subprocess.run(("git", "-C", str(original), "reflog", "expire", "--expire=now", "--all"), check=True)
    subprocess.run(("git", "-C", str(original), "gc", "--prune=now"), check=True)
    provider = GitWorkspaceSnapshotProvider(github, service.workspaces)
    with pytest.raises(GitWorkspaceError):
        await provider.prepare(item)


@pytest.mark.asyncio
async def test_pinned_git_workspace_rejects_replaced_registered_root(services, tmp_path):
    service, github, _, _ = services
    original = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(original), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(original), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(original), "config", "user.name", "Test"), check=True)
    (original / "file.txt").write_text("pinned\n")
    subprocess.run(("git", "-C", str(original), "add", "."), check=True)
    subprocess.run(("git", "-C", str(original), "commit", "-qm", "pinned"), check=True)
    commit = subprocess.check_output(("git", "-C", str(original), "rev-parse", "HEAD")).decode().strip()
    tree = subprocess.check_output(("git", "-C", str(original), "rev-parse", "HEAD^{tree}")).decode().strip()
    snapshot = RepoSnapshot(snapshot_id="pin-replaced", repo_id="repo-1", commit_sha=commit, tree_sha=tree,
        profile_schema_version=1, profile={"files": []}, profile_digest="b" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-issue:pin-replaced", "issue", "Issue", snapshot_id=snapshot.snapshot_id)
    shutil.rmtree(original)
    original.mkdir()
    with pytest.raises(GitWorkspaceError, match="registered_repository_changed"):
        await GitWorkspaceSnapshotProvider(github, service.workspaces).prepare(item)


@pytest.mark.asyncio
async def test_pinned_git_workspace_rejects_windows_device_path(services, tmp_path):
    service, github, _, _ = services
    source = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(source), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.name", "Test"), check=True)
    (source / "CON.txt").write_text("device path\n")
    subprocess.run(("git", "-C", str(source), "add", "."), check=True)
    subprocess.run(("git", "-C", str(source), "commit", "-qm", "device"), check=True)
    commit = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD")).decode().strip()
    tree = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD^{tree}")).decode().strip()
    snapshot = RepoSnapshot(snapshot_id="pin-device", repo_id="repo-1", commit_sha=commit, tree_sha=tree,
        profile_schema_version=1, profile={"files": []}, profile_digest="c" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-issue:pin-device", "issue", "Issue", snapshot_id=snapshot.snapshot_id)
    with pytest.raises(GitWorkspaceError, match="unsafe_git_tree_path"):
        await GitWorkspaceSnapshotProvider(github, service.workspaces).prepare(item)


@pytest.mark.parametrize("paths", [
    ("invalid?.txt",),
    ("Case.txt", "case.txt"),
    ("cafe\u0301.txt", "caf\u00e9.txt"),
])
@pytest.mark.asyncio
async def test_pinned_git_workspace_rejects_windows_invalid_or_colliding_paths(services, tmp_path, paths):
    service, github, _, _ = services
    source = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(source), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.name", "Test"), check=True)
    for name in paths:
        (source / name).write_text("content\n")
    subprocess.run(("git", "-C", str(source), "add", "."), check=True)
    subprocess.run(("git", "-C", str(source), "commit", "-qm", "invalid paths"), check=True)
    commit = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD")).decode().strip()
    tree = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD^{tree}")).decode().strip()
    snapshot = RepoSnapshot(snapshot_id="pin-invalid-paths", repo_id="repo-1", commit_sha=commit, tree_sha=tree,
        profile_schema_version=1, profile={"files": []}, profile_digest="d" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", f"github-issue:invalid-paths:{len(paths)}", "issue", "Issue",
        snapshot_id=snapshot.snapshot_id)
    with pytest.raises(GitWorkspaceError, match="unsafe_git_tree_path"):
        await GitWorkspaceSnapshotProvider(github, service.workspaces).prepare(item)


@pytest.mark.skipif(os.name == "nt", reason="test uses a POSIX hook script")
@pytest.mark.asyncio
async def test_pinned_git_workspace_does_not_run_source_uploadpack_hooks(services, tmp_path):
    service, github, _, _ = services
    source = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(source), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.name", "Test"), check=True)
    (source / "file.txt").write_text("pinned\n")
    subprocess.run(("git", "-C", str(source), "add", "."), check=True)
    subprocess.run(("git", "-C", str(source), "commit", "-qm", "hook test"), check=True)
    commit = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD")).decode().strip()
    tree = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD^{tree}")).decode().strip()
    marker = tmp_path / "hook-ran"
    hook = tmp_path / "source-hook.sh"
    hook.write_text(f"#!/bin/sh\nprintf x > {shlex.quote(str(marker))}\n")
    hook.chmod(0o755)
    for key in ("uploadpack.advertiseRefsHook", "uploadpack.packObjectsHook"):
        subprocess.run(("git", "-C", str(source), "config", key, str(hook)), check=True)
    snapshot = RepoSnapshot(snapshot_id="pin-hook", repo_id="repo-1", commit_sha=commit, tree_sha=tree,
        profile_schema_version=1, profile={"files": []}, profile_digest="e" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-issue:hook", "issue", "Hook test", snapshot_id=snapshot.snapshot_id)
    workspace = await GitWorkspaceSnapshotProvider(github, service.workspaces).prepare(item)
    assert (workspace.repo_path / "file.txt").read_text() == "pinned\n"
    assert not marker.exists()
    await service.workspaces.cleanup(workspace.workspace_id)


@pytest.mark.asyncio
async def test_pinned_git_workspace_does_not_lazy_fetch_missing_partial_clone_objects(services, tmp_path):
    service, github, _, _ = services
    source = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(source), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.name", "Test"), check=True)
    (source / "file.txt").write_text("pinned object\n")
    subprocess.run(("git", "-C", str(source), "add", "."), check=True)
    subprocess.run(("git", "-C", str(source), "commit", "-qm", "partial clone"), check=True)
    commit = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD")).decode().strip()
    tree = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD^{tree}")).decode().strip()
    blob = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD:file.txt")).decode().strip()
    remote = tmp_path / "remote.git"
    subprocess.run(("git", "clone", "--bare", str(source), str(remote)), check=True, capture_output=True)
    missing_blob = source / ".git" / "objects" / blob[:2] / blob[2:]
    assert missing_blob.exists()
    missing_blob.unlink()
    subprocess.run(("git", "-C", str(source), "config", "extensions.partialClone", "origin"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "remote.origin.promisor", "true"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "remote.origin.url", str(remote)), check=True)
    snapshot = RepoSnapshot(snapshot_id="pin-partial", repo_id="repo-1", commit_sha=commit, tree_sha=tree,
        profile_schema_version=1, profile={"files": []}, profile_digest="f" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-issue:partial", "issue", "Partial clone", snapshot_id=snapshot.snapshot_id)
    with pytest.raises(GitWorkspaceError):
        await GitWorkspaceSnapshotProvider(github, service.workspaces).prepare(item)
    assert not missing_blob.exists()


@pytest.mark.asyncio
async def test_pinned_git_workspace_rejects_external_object_alternates(services, tmp_path):
    service, github, _, _ = services
    source = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(source), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.name", "Test"), check=True)
    (source / "file.txt").write_text("one\n")
    subprocess.run(("git", "-C", str(source), "add", "."), check=True)
    subprocess.run(("git", "-C", str(source), "commit", "-qm", "one"), check=True)
    commit = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD")).decode().strip()
    tree = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD^{tree}")).decode().strip()
    snapshot = RepoSnapshot(snapshot_id="pin-alternates", repo_id="repo-1", commit_sha=commit, tree_sha=tree,
        profile_schema_version=1, profile={"files": []}, profile_digest="9" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-issue:pin-alternates", "issue", "Issue", snapshot_id=snapshot.snapshot_id)
    outside = tmp_path / "external-objects"
    outside.mkdir()
    (source / ".git" / "objects" / "info" / "alternates").write_text(str(outside / "objects") + "\n")
    with pytest.raises(GitWorkspaceError, match="repository_external_object_store"):
        await GitWorkspaceSnapshotProvider(github, service.workspaces).prepare(item)


@pytest.mark.asyncio
async def test_attach_run_rejects_workspace_from_another_pinned_work_item(services, tmp_path):
    service, github, _, runs = services
    source = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(source), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.name", "Test"), check=True)
    (source / "main.py").write_text("pinned\n")
    subprocess.run(("git", "-C", str(source), "add", "."), check=True)
    subprocess.run(("git", "-C", str(source), "commit", "-qm", "pinned"), check=True)
    commit = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD")).decode().strip()
    tree = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD^{tree}")).decode().strip()
    snapshot = RepoSnapshot(snapshot_id="pin-attach", repo_id="repo-1", commit_sha=commit, tree_sha=tree,
        profile_schema_version=1, profile={"files": []}, profile_digest="f" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-issue:pin-attach", "issue", "Issue", snapshot_id=snapshot.snapshot_id)
    other = await service.workspaces.create(source)
    session = await service.ensure_session(item.work_item_id)
    latest = await github.get_work_item(item.work_item_id)
    run = await runs.create_session_run(session.id, "assistant", {"message": "x"}, other.workspace_id, "request-other-pin")
    with pytest.raises(ValueError, match="workspace_snapshot_mismatch"):
        await service.attach_run(item.work_item_id, str(run.id), expected_version=latest.version)


@pytest.mark.asyncio
async def test_pinned_git_workspace_materialization_failure_cleans_partial_workspace(services, tmp_path, monkeypatch):
    service, github, _, _ = services
    source = tmp_path / "original-repo-1"
    subprocess.run(("git", "-C", str(source), "init", "-q"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.email", "test@example.com"), check=True)
    subprocess.run(("git", "-C", str(source), "config", "user.name", "Test"), check=True)
    (source / "file.txt").write_text("one\n")
    subprocess.run(("git", "-C", str(source), "add", "."), check=True)
    subprocess.run(("git", "-C", str(source), "commit", "-qm", "one"), check=True)
    commit = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD")).decode().strip()
    tree = subprocess.check_output(("git", "-C", str(source), "rev-parse", "HEAD^{tree}")).decode().strip()
    snapshot = RepoSnapshot(snapshot_id="pin-failure", repo_id="repo-1", commit_sha=commit, tree_sha=tree,
        profile_schema_version=1, profile={"files": []}, profile_digest="a" * 64,
        created_at=datetime.now(timezone.utc))
    await github.upsert_snapshot(snapshot)
    item = await service.open("repo-1", "github-issue:pin-failure", "issue", "Issue", snapshot_id=snapshot.snapshot_id)
    provider = GitWorkspaceSnapshotProvider(github, service.workspaces)
    original_run = provider._run

    async def fail_worktree(argv, **kwargs):
        if "worktree" in argv and "add" in argv:
            raise GitWorkspaceError("injected_worktree_failure")
        return await original_run(argv, **kwargs)

    monkeypatch.setattr(provider, "_run", fail_worktree)
    before = set(service.workspaces.root.iterdir())
    with pytest.raises(GitWorkspaceError, match="injected_worktree_failure"):
        await provider.prepare(item)
    after = set(service.workspaces.root.iterdir())
    assert after - before == {next(path for path in after - before if (path / "metadata.json").exists())}
    failed_workspace = next(path for path in after - before if (path / "metadata.json").exists())
    assert not (failed_workspace / ".git-store").exists()
    assert not (failed_workspace / "repo").exists()


@pytest.mark.asyncio
async def test_git_workspace_cleanup_can_retry_after_store_removal_failure(services, monkeypatch):
    service, _, _, _ = services
    workspace = await service.workspaces.create()
    metadata_path, metadata = service.workspaces._metadata(workspace.workspace_id)
    metadata["git_store_dir"] = ".git-store"
    store = metadata_path.parent / ".git-store"
    store.mkdir()
    (store / "placeholder").write_text("x")
    metadata_path.write_text(json.dumps(metadata))
    original_rmtree = shutil.rmtree
    failed = False

    def fail_once(path, *args, **kwargs):
        nonlocal failed
        if Path(path) == store and not failed:
            failed = True
            raise OSError("injected cleanup failure")
        return original_rmtree(path, *args, **kwargs)

    monkeypatch.setattr("app.workspaces.service.shutil.rmtree", fail_once)
    with pytest.raises(OSError, match="injected cleanup failure"):
        await service.workspaces.cleanup(workspace.workspace_id)
    assert workspace.repo_path.exists()
    monkeypatch.setattr("app.workspaces.service.shutil.rmtree", original_rmtree)
    await service.workspaces.cleanup(workspace.workspace_id)
    assert not workspace.repo_path.exists()
    assert not store.exists()


@pytest.mark.asyncio
async def test_lifecycle_mapping_preserves_run_authority_and_unknown_side_effect_waits(services):
    service, _, _, runs = services
    item = await service.open("repo-1", "github-issue:11", "issue", "Lifecycle")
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
async def test_lifecycle_maps_review_draft_and_finding_states(services):
    from app.runs.models import PendingAction

    service, _, _, runs = services
    item = await service.open("repo-1", "scan-finding:lifecycle", "finding", "Finding")
    item = await service.set_status(item.work_item_id, "suggested", expected_version=item.version)
    assert item.status == "suggested"
    item = await service.set_status(item.work_item_id, "accepted", expected_version=item.version)

    session = await service.ensure_session(item.work_item_id)
    item = await services[1].get_work_item(item.work_item_id)
    run = await runs.create_session_run(session.id, "assistant", {"message": "review"}, service.managed_repo_1,
        "request-review-lifecycle")
    item = await service.attach_run(item.work_item_id, str(run.id), expected_version=item.version)
    run = await runs.update_status(run.id, "running", expected_version=run.version)
    action = PendingAction(action_id="approve", reason="approve_changes", allowed_actions=["approve_action"],
        business_version=1, action_type="changeset_approval")
    await runs.update_status(run.id, "waiting", expected_version=run.version, pending_action=action)
    item = await service.sync_status(item.work_item_id)
    assert item.status == "review_ready"

    run = await runs.get_run(run.id)
    await runs.update_status(run.id, "completed", expected_version=run.version, pending_action=None, stage="draft_ready")
    item = await service.sync_status(item.work_item_id)
    assert item.status == "draft_ready"
    assert service.map_run_status("timed_out") == "stale"
    assert service.map_run_status("unknown") == "waiting"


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

