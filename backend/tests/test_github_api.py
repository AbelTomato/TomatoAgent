import asyncio
from uuid import uuid4

import httpx
import pytest

from app.application import create_app
from app.github.client import RateLimit, RemoteRepository
from app.github.models import RepositoryBinding
from app.settings import Settings


@pytest.mark.asyncio
async def test_github_api_binds_only_registered_local_project_and_reuses_identity(tmp_path):
    allowed = tmp_path / "projects"
    allowed.mkdir()
    root = allowed / "sample"
    root.mkdir()
    config = Settings(_env_file=None, database_path=tmp_path / "github.db", docs_root=tmp_path,
        draft_directory=tmp_path / "drafts", code_task_workspace_root=tmp_path / "workspaces",
        code_task_artifact_root=tmp_path / "artifacts", workspace_allowed_roots=[allowed])
    app = create_app(config)

    async with app.router.lifespan_context(app):
        app.state.desktop_connection_installed = True
        app.state.desktop_clients = {"test-client"}
        project = await app.state.project_service.create_project("Sample")
        directory = await app.state.project_service.add_directory(project["project_id"], root)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            body = {"repository": "Owner/Repo", "project_id": project["project_id"],
                    "workspace_id": directory["workspace_id"]}
            denied = await client.post("/api/github/repositories", json=body)
            assert denied.status_code == 403
            headers = {"X-Tomato-Client": "test-client"}
            created, concurrent = await asyncio.gather(
                client.post("/api/github/repositories", json=body, headers=headers),
                client.post("/api/github/repositories", json=body, headers=headers),
            )
            assert sorted([created.status_code, concurrent.status_code]) == [200, 201]
            assert concurrent.json()["repo_id"] == created.json()["repo_id"]
            repeated = await client.post("/api/github/repositories", json=body, headers=headers)
            assert repeated.status_code == 200
            listed = await client.get("/api/github/repositories", headers=headers)
            invalid = await client.post("/api/github/repositories", json=body | {"repository": "owner/../other"},
                headers=headers)

    assert created.json()["repository"] == "owner/repo"
    assert repeated.json()["repo_id"] == created.json()["repo_id"]
    assert len(listed.json()["repositories"]) == 1
    assert invalid.status_code == 422


@pytest.mark.asyncio
async def test_github_remote_read_uses_authenticated_client_and_never_returns_credential(tmp_path):
    allowed = tmp_path / "projects"
    allowed.mkdir()
    root = allowed / "sample"
    root.mkdir()
    config = Settings(_env_file=None, database_path=tmp_path / "github-remote.db", docs_root=tmp_path,
        draft_directory=tmp_path / "drafts", code_task_workspace_root=tmp_path / "workspaces",
        code_task_artifact_root=tmp_path / "artifacts", workspace_allowed_roots=[allowed])
    app = create_app(config)

    class FakeClient:
        def __init__(self):
            self.tokens = []

        async def fetch_repository(self, owner_repo, *, etag=None, token=None):
            self.tokens.append(token)
            return RemoteRepository(owner_repo, "main", f"https://github.com/{owner_repo}", token is not None,
                "description", "2026-11-21T12:00:00Z", '"repo-v1"', False, RateLimit(20))

    async with app.router.lifespan_context(app):
        app.state.desktop_connection_installed = True
        app.state.desktop_clients = {"test-client"}
        project = await app.state.project_service.create_project("Sample")
        directory = await app.state.project_service.add_directory(project["project_id"], root)
        binding_response = await app.state.github_repository_store.bind_repository(RepositoryBinding(
            repo_id=str(uuid4()), repository="owner/repo", project_id=project["project_id"],
            workspace_id=directory["workspace_id"],
        ))
        fake = FakeClient()
        app.state.github_remote_service.client = fake
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            unauthorized = await client.post("/api/github/remote/read", json={
                "operation": "refresh_repository", "repo_id": binding_response.repo_id,
            }, headers={"X-Tomato-Client": "other-client"})
            response = await client.post("/api/github/remote/read", json={
                "operation": "refresh_repository", "repo_id": binding_response.repo_id,
            }, headers={"X-Tomato-Client": "test-client", "X-Tomato-GitHub-Credential": "private-token-value"})
            public_response = await client.post("/api/github/remote/read", json={
                "operation": "refresh_repository", "repo_id": binding_response.repo_id,
            }, headers={"X-Tomato-Client": "test-client"})
            status = await client.get("/api/github/repositories", headers={"X-Tomato-Client": "test-client"})

    assert unauthorized.status_code == 403
    assert response.status_code == 200
    assert public_response.status_code == 200
    assert fake.tokens == ["private-token-value", None]
    assert "private-token-value" not in response.text
    assert "private-token-value" not in status.text
