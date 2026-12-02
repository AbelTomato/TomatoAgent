from typing import Literal
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.github.client import GitHubApiError
from app.github.models import RepositoryBinding
from app.github.repository import GitHubRepositoryConflict


router = APIRouter(prefix="/api/github", tags=["github"])


class BindRepositoryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    repository: str = Field(min_length=3, max_length=200)
    project_id: str = Field(min_length=1, max_length=200)
    workspace_id: str = Field(min_length=1, max_length=200)


class RemoteReadRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    operation: Literal["refresh_repository", "list_pull_requests", "fetch_pull_request"]
    repo_id: str = Field(min_length=1, max_length=64)
    etag: str | None = Field(default=None, max_length=512)
    cursor: str | None = Field(default=None, max_length=6)
    state: Literal["open", "closed", "all"] = "open"
    number: int | None = Field(default=None, ge=1)

    @model_validator(mode="after")
    def operation_fields(self):
        if self.operation == "fetch_pull_request" and self.number is None:
            raise ValueError("pull_request_number_required")
        if self.operation != "fetch_pull_request" and self.number is not None:
            raise ValueError("pull_request_number_not_allowed")
        if self.etag is not None and ("\r" in self.etag or "\n" in self.etag):
            raise ValueError("invalid_etag")
        return self


def _require_desktop_client(request: Request) -> None:
    if not getattr(request.app.state, "desktop_connection_installed", False):
        raise HTTPException(404, {"code": "github_desktop_unavailable"})
    client = request.headers.get("X-Tomato-Client", "")
    if not client or client not in request.app.state.desktop_clients:
        raise HTTPException(403, {"code": "desktop_client_not_attached"})


def _repo_id(value: str) -> str:
    try:
        parsed = UUID(value)
    except ValueError as exc:
        raise HTTPException(400, {"code": "invalid_repository_id"}) from exc
    if str(parsed) != value:
        raise HTTPException(400, {"code": "invalid_repository_id"})
    return value


def _raise_github_error(exc: GitHubApiError) -> HTTPException:
    status = {
        "invalid_repository": 422,
        "invalid_pull_request_number": 422,
        "invalid_pull_request_cursor": 422,
        "invalid_pull_request_state": 422,
        "invalid_github_credential": 422,
        "invalid_etag": 422,
        "unauthorized": 401,
        "forbidden": 403,
        "not_found": 404,
        "rate_limited": 429,
        "timeout": 504,
        "network_error": 503,
        "response_too_large": 502,
    }.get(exc.code, 502)
    limit = exc.rate_limit
    detail = {"code": exc.code}
    if limit.remaining is not None:
        detail["rate_limit_remaining"] = limit.remaining
    if limit.reset_at is not None:
        detail["rate_limit_reset_at"] = limit.reset_at
    if limit.retry_after is not None:
        detail["retry_after"] = limit.retry_after
    return HTTPException(status, detail)


@router.get("/repositories")
async def list_repositories(request: Request):
    _require_desktop_client(request)
    store = request.app.state.github_repository_store
    repositories = []
    for binding in await store.list_repositories():
        repositories.append({
            **binding.model_dump(mode="json"),
            "remote": await store.get_remote_repository_observation(binding.repo_id),
        })
    return {"repositories": repositories}


@router.post("/repositories", status_code=201)
async def bind_repository(body: BindRepositoryRequest, request: Request, response: Response):
    _require_desktop_client(request)
    repository_name = body.repository.lower()
    parts = repository_name.split("/")
    if len(parts) != 2:
        raise HTTPException(422, {"code": "invalid_repository"})
    binding_type = RepositoryBinding
    try:
        candidate = binding_type(repo_id=str(uuid4()), repository=repository_name,
            project_id=body.project_id, workspace_id=body.workspace_id)
    except ValueError as exc:
        raise HTTPException(422, {"code": "invalid_repository"}) from exc

    store = request.app.state.github_repository_store
    existing = await store.get_repository_by_name(repository_name)
    if existing is not None:
        if (existing.project_id, existing.workspace_id) != (candidate.project_id, candidate.workspace_id):
            raise HTTPException(409, {"code": "repository_binding_conflict"})
        response.status_code = 200
        return existing

    projects = request.app.state.project_service
    try:
        directories = await projects.list_directories(candidate.project_id)
    except KeyError as exc:
        raise HTTPException(404, {"code": "project_not_found"}) from exc
    directory = next((item for item in directories if item["workspace_id"] == candidate.workspace_id), None)
    if directory is None:
        raise HTTPException(422, {"code": "workspace_not_registered_for_project"})
    if directory.get("available") is not True:
        raise HTTPException(409, {"code": "workspace_changed"})
    try:
        workspace = await request.app.state.workspace_service.get(candidate.workspace_id)
    except (KeyError, OSError, ValueError) as exc:
        raise HTTPException(404, {"code": "workspace_not_found"}) from exc
    if workspace.mode != "original":
        raise HTTPException(422, {"code": "original_workspace_required"})
    try:
        return await store.bind_repository(candidate)
    except GitHubRepositoryConflict as exc:
        winner = await store.get_repository_by_name(repository_name)
        if winner is not None and (winner.project_id, winner.workspace_id) == (
                candidate.project_id, candidate.workspace_id):
            response.status_code = 200
            return winner
        raise HTTPException(409, {"code": str(exc)}) from exc
    except KeyError as exc:
        raise HTTPException(404, {"code": "project_or_workspace_not_found"}) from exc


@router.get("/repositories/{repo_id}/pull-requests")
async def list_pull_request_observations(
    repo_id: str,
    request: Request,
    limit: int = Query(default=100, ge=1, le=100),
    before: int | None = Query(default=None, ge=1),
):
    _require_desktop_client(request)
    repo_id = _repo_id(repo_id)
    try:
        binding = await request.app.state.github_repository_store.get_repository(repo_id)
        if binding is None:
            raise KeyError(repo_id)
        observations = await request.app.state.github_remote_service.list_pull_requests(
            repo_id, limit=limit, before_number=before,
        )
        return {"pull_requests": observations,
                "next_cursor": observations[-1]["number"] if len(observations) == limit else None}
    except KeyError as exc:
        raise HTTPException(404, {"code": "repository_not_found"}) from exc


@router.post("/remote/read")
async def remote_read(body: RemoteReadRequest, request: Request):
    _require_desktop_client(request)
    repo_id = _repo_id(body.repo_id)
    credential = request.headers.get("X-Tomato-GitHub-Credential")
    if credential is not None and (not credential or len(credential) > 4096 or any(ch.isspace() for ch in credential)):
        raise HTTPException(422, {"code": "invalid_github_credential"})
    service = request.app.state.github_remote_service
    try:
        if body.operation == "refresh_repository":
            return await service.refresh_repository(repo_id, token=credential)
        if body.operation == "list_pull_requests":
            return await service.refresh_pull_requests(
                repo_id, state=body.state, cursor=body.cursor, etag=body.etag, token=credential,
            )
        return await service.refresh_pull_request(repo_id, body.number, etag=body.etag, token=credential)
    except KeyError as exc:
        raise HTTPException(404, {"code": "repository_not_found"}) from exc
    except GitHubApiError as exc:
        raise _raise_github_error(exc) from exc
    except GitHubRepositoryConflict as exc:
        raise HTTPException(409, {"code": str(exc)}) from exc
    except (ValueError, TypeError) as exc:
        raise HTTPException(422, {"code": "invalid_github_request"}) from exc
