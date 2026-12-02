"""Coordinates read-only GitHub observations with durable local facts."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone

from .client import GitHubApiError, GitHubClient, RemoteRepository


class GitHubRemoteService:
    def __init__(self, repository_store, client: GitHubClient):
        self.repository = repository_store
        self.client = client

    async def refresh_repository(self, repo_id: str, *, token: str | None = None):
        binding = await self._binding(repo_id)
        previous = await self.repository.get_remote_repository_observation(repo_id)
        result = await self.client.fetch_repository(
            binding.repository, etag=previous["etag"] if previous else None, token=token,
        )
        if result.not_modified and previous:
            observation = previous["observation"]
            return RemoteRepository(
                repository=binding.repository,
                default_branch=observation.get("default_branch"),
                html_url=observation.get("html_url"),
                private=observation.get("private"),
                description=observation.get("description"),
                updated_at=observation.get("updated_at"),
                etag=result.etag,
                not_modified=True,
                rate_limit=result.rate_limit,
            )
        if not result.not_modified:
            await self.repository.upsert_remote_repository(repo_id, asdict(result), result.etag)
        return result

    async def refresh_pull_requests(self, repo_id: str, *, state: str = "open", cursor: str | None = None,
                                   etag: str | None = None, token: str | None = None):
        binding = await self._binding(repo_id)
        observed_at = datetime.now(timezone.utc)
        page = await self.client.list_pull_requests(
            binding.repository, cursor=cursor, state=state, etag=etag, token=token,
        )
        if page.not_modified:
            return page
        for pull_request in page.items:
            await self._observe_pull_request(repo_id, pull_request, observed_at=observed_at)
        return page

    async def refresh_pull_request(self, repo_id: str, number: int, *, etag: str | None = None,
                                   token: str | None = None):
        binding = await self._binding(repo_id)
        observed_at = datetime.now(timezone.utc)
        context = await self.client.fetch_pull_request(binding.repository, number, etag=etag, token=token)
        if not context.not_modified and context.pull_request is not None:
            await self._observe_pull_request(repo_id, context.pull_request, observed_at=observed_at)
        return context

    async def list_pull_requests(self, repo_id: str, *, limit: int = 100,
                                 before_number: int | None = None) -> list[dict]:
        await self._binding(repo_id)
        return await self.repository.list_pull_request_observations(
            repo_id, limit=limit, before_number=before_number,
        )

    async def _observe_pull_request(self, repo_id: str, pull_request, *, observed_at: datetime) -> None:
        observation = {
            "number": pull_request.number,
            "title": pull_request.title,
            "state": pull_request.state,
            "draft": pull_request.draft,
            "html_url": pull_request.html_url,
            "updated_at": pull_request.updated_at,
            "base_sha": pull_request.base_sha,
            "head_sha": pull_request.head_sha,
        }
        await self.repository.observe_pull_request_and_enqueue_trigger(
            repo_id, observation, occurred_at=self._timestamp(pull_request.updated_at), observed_at=observed_at,
        )

    async def _binding(self, repo_id: str):
        binding = await self.repository.get_repository(repo_id)
        if binding is None:
            raise KeyError("repository_not_found")
        return binding

    @staticmethod
    def _timestamp(value: str) -> datetime:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except (AttributeError, ValueError) as exc:
            raise GitHubApiError("invalid_pull_request_response") from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise GitHubApiError("invalid_pull_request_response")
        return parsed.astimezone(timezone.utc)


__all__ = ["GitHubRemoteService"]
