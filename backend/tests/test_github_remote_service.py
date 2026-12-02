import json
from datetime import datetime, timezone
from uuid import uuid4

import aiosqlite
import pytest

import app.github as github
from app.github.client import (
    PullRequestContext,
    RateLimit,
    RemotePullRequest,
    RemotePullRequestPage,
    RemoteRepository,
)
from app.github.models import RepositoryBinding
from app.github.repository import GitHubRepositoryStore
from app.runs.repository import RunRepository
from app.sessions.repository import SessionRepository


def remote_service_type():
    service_type = getattr(github, "GitHubRemoteService", None)
    assert service_type is not None
    return service_type


def test_remote_github_service_is_part_of_the_github_domain():
    assert remote_service_type() is not None


@pytest.fixture
async def remote_services(tmp_path):
    database = tmp_path / "remote.db"
    async with aiosqlite.connect(database) as db:
        await db.executescript(
            "CREATE TABLE desktop_project_metadata(project_id TEXT PRIMARY KEY);"
            "CREATE TABLE project_directories(project_id TEXT, workspace_id TEXT);"
            "INSERT INTO desktop_project_metadata VALUES ('project-1');"
            "INSERT INTO project_directories VALUES ('project-1', 'workspace-1');"
        )
        await db.commit()
    sessions = SessionRepository(database)
    runs = RunRepository(database)
    await sessions.init()
    await runs.init()
    repository = GitHubRepositoryStore(database)
    await repository.init()
    binding = RepositoryBinding(repo_id=str(uuid4()), repository="owner/repo",
        project_id="project-1", workspace_id="workspace-1")
    await repository.bind_repository(binding)
    return repository, binding


def pull_request(*, head="b" * 40, updated_at="2026-11-21T12:00:00Z"):
    return RemotePullRequest(
        number=17, title="Update parser", state="open", draft=False,
        html_url="https://github.com/owner/repo/pull/17", updated_at=updated_at,
        base_sha="a" * 40, head_sha=head, body="Do not persist this PR body", body_truncated=False,
    )


class FakeGitHubClient:
    def __init__(self):
        self.repository_results = []
        self.pull_request_page = None
        self.pull_request_context = None
        self.calls = []

    async def fetch_repository(self, repository, *, etag=None, token=None):
        self.calls.append(("repository", repository, etag, token))
        return self.repository_results.pop(0)

    async def list_pull_requests(self, repository, *, cursor=None, state="open", etag=None, token=None):
        self.calls.append(("list", repository, cursor, state, etag, token))
        return self.pull_request_page

    async def fetch_pull_request(self, repository, number, *, etag=None, token=None):
        self.calls.append(("pull_request", repository, number, etag, token))
        return self.pull_request_context


@pytest.mark.asyncio
async def test_repository_refresh_persists_etag_and_never_persists_token(remote_services):
    repository, binding = remote_services
    client = FakeGitHubClient()
    client.repository_results = [
        RemoteRepository("owner/repo", "main", "https://github.com/owner/repo", True,
                         "Description", "2026-11-21T12:00:00Z", '"repo-v1"', False, RateLimit(45)),
        RemoteRepository("owner/repo", None, None, None, None, None, '"repo-v1"', True, RateLimit(44)),
    ]
    service = remote_service_type()(repository, client)
    first = await service.refresh_repository(binding.repo_id, token="github-secret-value")
    second = await service.refresh_repository(binding.repo_id, token="github-secret-value")
    stored = await repository.get_remote_repository_observation(binding.repo_id)

    assert first.private is True and second.not_modified is True
    assert second.default_branch == "main" and second.private is True
    assert client.calls == [
        ("repository", "owner/repo", None, "github-secret-value"),
        ("repository", "owner/repo", '"repo-v1"', "github-secret-value"),
    ]
    assert stored["etag"] == '"repo-v1"'
    assert "github-secret-value" not in json.dumps(stored)


@pytest.mark.asyncio
async def test_repeated_pull_request_sync_deduplicates_triggers_and_pins_work_item(remote_services):
    repository, binding = remote_services
    client = FakeGitHubClient()
    client.pull_request_page = RemotePullRequestPage((pull_request(),), "1", None, '"prs-v1"', False,
        False, RateLimit(40))
    service = remote_service_type()(repository, client)
    await service.refresh_pull_requests(binding.repo_id, token="temporary-token")
    await service.refresh_pull_requests(binding.repo_id, token="temporary-token")
    client.pull_request_page = RemotePullRequestPage((pull_request(head="c" * 40,
        updated_at="2026-11-21T13:00:00Z"),), "1", None, '"prs-v2"', False, False, RateLimit(39))
    await service.refresh_pull_requests(binding.repo_id, token="temporary-token")

    async with aiosqlite.connect(repository.database_path) as db:
        trigger_rows = await db.execute_fetchall("SELECT payload_json FROM github_triggers ORDER BY received_at")
    items = await repository.list_work_items()
    observations = await repository.list_pull_request_observations(binding.repo_id)
    assert len(trigger_rows) == 2
    assert len(items) == 1
    assert items[0].thread_key == "github-pr:17"
    assert len(observations) == 1 and observations[0]["head_sha"] == "c" * 40
    assert "Do not persist this PR body" not in " ".join(row[0] for row in trigger_rows)
    assert "temporary-token" not in " ".join(row[0] for row in trigger_rows)


@pytest.mark.asyncio
async def test_refresh_reconciles_trigger_after_observation_was_saved_first(remote_services):
    repository, binding = remote_services
    pull = pull_request()
    await repository.upsert_pull_request_observation(binding.repo_id, {
        "number": pull.number, "title": pull.title, "state": pull.state, "draft": pull.draft,
        "html_url": pull.html_url, "updated_at": pull.updated_at,
        "base_sha": pull.base_sha, "head_sha": pull.head_sha,
    })
    client = FakeGitHubClient()
    client.pull_request_page = RemotePullRequestPage((pull,), "1", None, '"prs-v1"', False,
        False, RateLimit(40))
    service = remote_service_type()(repository, client)

    await service.refresh_pull_requests(binding.repo_id)
    async with aiosqlite.connect(repository.database_path) as db:
        count = await (await db.execute("SELECT COUNT(*) FROM github_triggers")).fetchone()
    assert count[0] == 1
