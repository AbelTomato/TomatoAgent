import hashlib
import subprocess
from dataclasses import dataclass

import pytest

from app.github.models import RepositoryBinding
from app.github.repo_context import (
    PROFILE_SCHEMA_VERSION,
    RepoContextError,
    RepoContextProvider,
    RepoContextService,
)


SHA = "a" * 40
TREE = "b" * 40


@dataclass
class FakeStore:
    binding: RepositoryBinding | None
    snapshots: list = None

    def __post_init__(self):
        self.snapshots = [] if self.snapshots is None else self.snapshots

    async def get_repository(self, repo_id):
        return self.binding if self.binding and self.binding.repo_id == repo_id else None

    async def upsert_snapshot(self, snapshot):
        self.snapshots.append(snapshot)
        return snapshot

    async def get_latest_snapshot(self, repo_id):
        return self.snapshots[-1] if self.snapshots else None


class FakeBridge:
    def __init__(self, result):
        self.result = result
        self.calls = []

    async def call(self, operation, payload, **identity):
        self.calls.append((operation, payload, identity))
        assert operation == "inspect_repository"
        return self.result


def binding():
    return RepositoryBinding(repo_id="repo-1", repository="owner/repo", project_id="project-1", workspace_id="workspace-1")


def inspection(**overrides):
    value = {
        "workspace_id": "workspace-1",
        "commit_sha": SHA,
        "tree_sha": TREE,
        "files": [
            {"path": "README.md", "size": 7, "mode": 33188, "sha256": "1" * 64},
            {"path": "src/main.py", "size": 8, "mode": 33188, "sha256": "2" * 64},
            {"path": "dist/bundle.js", "size": 9, "mode": 33188, "sha256": "3" * 64},
            {"path": ".env", "size": 4, "mode": 33188, "sha256": "4" * 64},
            {"path": "escape.txt", "size": 4, "mode": 41471, "symlink": True, "sha256": "5" * 64},
        ],
        "changed_paths": ["README.md", "src/main.py"],
        "removed_paths": [],
        "is_ancestor": True,
    }
    value.update(overrides)
    return value


@pytest.mark.asyncio
async def test_provider_requires_registered_binding_and_expected_project():
    bridge = FakeBridge(inspection())
    provider = RepoContextProvider(bridge, FakeStore(binding()), grant="g", session_id="s", run_id="r")

    with pytest.raises(RepoContextError, match="repository_not_registered"):
        await RepoContextProvider(bridge, FakeStore(None), grant="g", session_id="s", run_id="r").inspect(
            "repo-1", expected_project_id="project-1"
        )
    with pytest.raises(RepoContextError, match="project_scope_mismatch"):
        await provider.inspect("repo-1", expected_project_id="other-project")
    bridge.result = inspection(workspace_id="other-workspace")
    with pytest.raises(RepoContextError, match="workspace_scope_mismatch"):
        await provider.inspect("repo-1", expected_project_id="project-1")

    class RemovedWorkspaceStore(FakeStore):
        async def validate_repository_scope(self, binding):
            return False

    removed = RepoContextProvider(bridge, RemovedWorkspaceStore(binding()), grant="g", session_id="s", run_id="r")
    with pytest.raises(RepoContextError, match="workspace_scope_mismatch"):
        await removed.inspect("repo-1", expected_project_id="project-1")


@pytest.mark.asyncio
async def test_provider_extracts_bounded_profile_and_uses_typed_bridge():
    bridge = FakeBridge(inspection())
    provider = RepoContextProvider(bridge, FakeStore(binding()), grant="g", session_id="s", run_id="r")
    result = await provider.inspect("repo-1", expected_project_id="project-1")

    assert result.commit_sha == SHA
    assert result.tree_sha == TREE
    paths = [item["path"] for item in result.profile["files"]]
    assert paths == ["README.md", "src/main.py"]
    assert ".env" not in paths and "dist/bundle.js" not in paths
    assert result.profile["coverage_complete"] is False
    assert bridge.calls == [("inspect_repository", {"workspace_id": "workspace-1"}, {
        "grant": "g", "session_id": "s", "run_id": "r", "project_id": "project-1",
    })]


@pytest.mark.asyncio
async def test_refresh_is_idempotent_and_reports_commit_delta():
    store = FakeStore(binding())
    bridge = FakeBridge(inspection())
    service = RepoContextService(RepoContextProvider(bridge, store, grant="g", session_id="s", run_id="r"), store)
    first = await service.refresh("repo-1")
    bridge.result = inspection(
        commit_sha="c" * 40,
        tree_sha="d" * 40,
        files=[{"path": "README.md", "size": 7, "mode": 33188, "sha256": "1" * 64},
               {"path": "src/new.py", "size": 8, "mode": 33188, "sha256": "6" * 64}],
        changed_paths=["src/new.py"], removed_paths=["src/main.py"],
    )
    second = await service.refresh("repo-1")
    assert first.profile["changed_paths"] == ["README.md", "src/main.py"]
    assert second.profile["changed_paths"] == ["src/new.py"]
    assert second.profile["removed_paths"] == ["src/main.py"]
    assert second.profile["snapshot_version"] == 2

    unchanged = await service.refresh("repo-1")
    assert unchanged.snapshot_id == second.snapshot_id
    assert unchanged.profile_digest == second.profile_digest
    assert len(store.snapshots) == 2


@pytest.mark.asyncio
async def test_incomplete_same_identity_refresh_is_idempotent_with_immutable_store():
    class ImmutableStore(FakeStore):
        async def upsert_snapshot(self, snapshot):
            for existing in self.snapshots:
                if (existing.repo_id, existing.commit_sha, existing.tree_sha,
                        existing.profile_schema_version) == (snapshot.repo_id, snapshot.commit_sha,
                        snapshot.tree_sha, snapshot.profile_schema_version):
                    if existing.profile != snapshot.profile:
                        raise RuntimeError("snapshot_identity_conflict")
                    return existing
            self.snapshots.append(snapshot)
            return snapshot

    store = ImmutableStore(binding())
    bridge = FakeBridge(inspection(coverage_complete=False))
    service = RepoContextService(RepoContextProvider(bridge, store, grant="g", session_id="s", run_id="r"), store)
    first = await service.refresh("repo-1")
    second = await service.refresh("repo-1")
    assert second.snapshot_id == first.snapshot_id
    assert len(store.snapshots) == 1


@pytest.mark.asyncio
async def test_refresh_reports_mode_only_change():
    store = FakeStore(binding())
    bridge = FakeBridge(inspection())
    service = RepoContextService(RepoContextProvider(bridge, store, grant="g", session_id="s", run_id="r"), store)
    await service.refresh("repo-1")
    bridge.result = inspection(commit_sha="c" * 40, tree_sha="d" * 40,
                               files=[{"path": "README.md", "size": 7, "mode": 33261, "sha256": "1" * 64},
                                      {"path": "src/main.py", "size": 8, "mode": 33188, "sha256": "2" * 64}],
                               changed_paths=[], removed_paths=[])
    refreshed = await service.refresh("repo-1")
    assert refreshed.profile["changed_paths"] == ["README.md"]


@pytest.mark.asyncio
async def test_incomplete_coverage_is_explicit_full_rebuild():
    store = FakeStore(binding())
    bridge = FakeBridge(inspection(coverage_complete=False))
    service = RepoContextService(RepoContextProvider(bridge, store, grant="g", session_id="s", run_id="r"), store)
    refreshed = await service.refresh("repo-1")
    assert refreshed.profile["coverage_complete"] is False
    assert refreshed.profile["full_rebuild"] is True


@pytest.mark.asyncio
async def test_force_reset_and_schema_mismatch_request_full_rebuild():
    store = FakeStore(binding())
    bridge = FakeBridge(inspection())
    service = RepoContextService(RepoContextProvider(bridge, store, grant="g", session_id="s", run_id="r"), store)
    await service.refresh("repo-1")
    bridge.result = inspection(commit_sha="c" * 40, tree_sha="d" * 40, is_ancestor=False)
    reset = await service.refresh("repo-1")
    assert reset.profile["full_rebuild"] is True


@pytest.mark.asyncio
async def test_interrupted_refresh_does_not_replace_previous_snapshot():
    store = FakeStore(binding())
    bridge = FakeBridge(inspection())
    service = RepoContextService(RepoContextProvider(bridge, store, grant="g", session_id="s", run_id="r"), store)
    previous = await service.refresh("repo-1")
    bridge.result = RuntimeError("read interrupted")

    async def failing_call(operation, payload, **identity):
        raise bridge.result

    bridge.call = failing_call
    with pytest.raises(RepoContextError, match="refresh_incomplete"):
        await service.refresh("repo-1")
    assert await store.get_latest_snapshot("repo-1") == previous
    assert service.last_attempt["status"] == "incomplete"


@pytest.mark.asyncio
async def test_refresh_rejects_dirty_worktree_and_keeps_clean_snapshot():
    store = FakeStore(binding())
    bridge = FakeBridge(inspection())
    service = RepoContextService(RepoContextProvider(bridge, store, grant="g", session_id="s", run_id="r"), store)
    previous = await service.refresh("repo-1")
    bridge.result = inspection(commit_sha="c" * 40, tree_sha="d" * 40, dirty=True)
    with pytest.raises(RepoContextError, match="repository_dirty"):
        await service.refresh("repo-1")
    assert await store.get_latest_snapshot("repo-1") == previous


@pytest.mark.asyncio
async def test_schema_version_two_is_stale_and_forces_full_rebuild():
    class Legacy:
        snapshot_id = "legacy"
        repo_id = "repo-1"
        commit_sha = "z" * 40
        tree_sha = "y" * 40
        profile_schema_version = 2
        profile = {"files": []}

    store = FakeStore(binding(), snapshots=[Legacy()])
    bridge = FakeBridge(inspection(commit_sha="c" * 40, tree_sha="d" * 40))
    service = RepoContextService(RepoContextProvider(bridge, store, grant="g", session_id="s", run_id="r"), store)
    rebuilt = await service.refresh("repo-1")
    assert rebuilt.profile["full_rebuild"] is True


def test_real_git_fixture_has_two_commits_and_force_reset_metadata(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    def git(*args):
        return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()
    subprocess.check_call(["git", "-C", str(root), "init", "-q"])
    git("config", "user.email", "test@example.invalid")
    git("config", "user.name", "Test")
    (root / "README.md").write_text("one")
    (root / "removed.txt").write_text("gone")
    git("add", ".")
    git("commit", "-qm", "first")
    first = git("rev-parse", "HEAD")
    (root / "README.md").write_text("two")
    (root / "removed.txt").unlink()
    (root / "new.py").write_text("new")
    git("add", "-A")
    git("commit", "-qm", "second")
    second = git("rev-parse", "HEAD")
    assert first != second
    changed = git("diff", "--name-only", f"{first}..{second}").splitlines()
    assert changed == ["README.md", "new.py", "removed.txt"]
    subprocess.check_call(["git", "-C", str(root), "reset", "--hard", first], stdout=subprocess.DEVNULL)
    assert git("rev-parse", "HEAD") == first
