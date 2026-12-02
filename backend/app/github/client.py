"""Bounded, read-only GitHub REST API access."""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import quote

import httpx


_OWNER = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,37}[a-z0-9])?$", re.IGNORECASE)
_REPO = re.compile(r"^[a-z0-9_.-]{1,100}$", re.IGNORECASE)
_SHA = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$", re.IGNORECASE)
_WINDOWS_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
                     *(f"LPT{i}" for i in range(1, 10)), "COM¹", "COM²", "COM³", "LPT¹", "LPT²", "LPT³"}
_SECRET = re.compile(
    r"(?i)(?:github_pat_[A-Za-z0-9_]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|Bearer\s+[A-Za-z0-9._~+/-]{12,})"
)


@dataclass(frozen=True)
class RateLimit:
    remaining: int | None = None
    reset_at: int | None = None
    retry_after: int | None = None


class GitHubApiError(RuntimeError):
    def __init__(self, code: str, *, status_code: int | None = None, rate_limit: RateLimit | None = None):
        self.code = code
        self.status_code = status_code
        self.rate_limit = rate_limit or RateLimit()
        super().__init__(code)


@dataclass(frozen=True)
class RemoteRepository:
    repository: str
    default_branch: str | None
    html_url: str | None
    private: bool | None
    description: str | None
    updated_at: str | None
    etag: str | None
    not_modified: bool
    rate_limit: RateLimit


@dataclass(frozen=True)
class RemotePullRequest:
    number: int
    title: str
    state: str
    draft: bool
    html_url: str
    updated_at: str
    base_sha: str
    head_sha: str
    body: str
    body_truncated: bool


@dataclass(frozen=True)
class RemotePullRequestPage:
    items: tuple[RemotePullRequest, ...]
    cursor: str
    next_cursor: str | None
    etag: str | None
    not_modified: bool
    truncated: bool
    rate_limit: RateLimit


@dataclass(frozen=True)
class RemotePullRequestFile:
    path: str
    status: str
    additions: int
    deletions: int
    changes: int
    patch: str
    patch_truncated: bool


@dataclass(frozen=True)
class PullRequestContext:
    pull_request: RemotePullRequest | None
    files: tuple[RemotePullRequestFile, ...]
    base_sha: str | None
    head_sha: str | None
    etag: str | None
    not_modified: bool
    incomplete: bool
    rate_limit: RateLimit


@dataclass(frozen=True)
class _Response:
    status_code: int
    headers: httpx.Headers
    body: bytes


class GitHubClient:
    API_ROOT = "https://api.github.com"
    MAX_RESPONSE_BYTES = 1_000_000
    MAX_BODY_CHARS = 20_000
    MAX_PATCH_CHARS = 500_000
    MAX_FILES = 500
    MAX_PAGES = 5
    PAGE_SIZE = 100

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None,
                 timeout_seconds: float = 10, max_response_bytes: int = MAX_RESPONSE_BYTES,
                 page_size: int = PAGE_SIZE, max_pages: int = MAX_PAGES):
        if timeout_seconds <= 0 or max_response_bytes <= 0 or page_size < 1 or max_pages < 1:
            raise ValueError("invalid_github_client_limits")
        self.timeout_seconds = timeout_seconds
        self.max_response_bytes = max_response_bytes
        self.page_size = min(page_size, 100)
        self.max_pages = max_pages
        self._client = httpx.AsyncClient(
            transport=transport,
            timeout=timeout_seconds,
            follow_redirects=False,
            trust_env=False,
            limits=httpx.Limits(max_connections=4, max_keepalive_connections=2),
        )

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        await self.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    async def fetch_repository(self, owner_repo: str, *, etag: str | None = None,
                               token: str | None = None) -> RemoteRepository:
        repository = self._validate_repository(owner_repo)
        response = await self._get(f"/repos/{self._quoted_repository(repository)}", token=token, etag=etag)
        rate_limit = self._rate_limit(response.headers)
        response_etag = self._safe_etag(response.headers.get("etag") or etag, secret=token)
        if response.status_code == 304:
            return RemoteRepository(repository, None, None, None, None, None, response_etag, True, rate_limit)
        payload = self._json(response)
        full_name = payload.get("full_name") if isinstance(payload, dict) else None
        if not isinstance(full_name, str) or full_name.casefold() != repository.casefold():
            raise GitHubApiError("invalid_repository_response", status_code=response.status_code, rate_limit=rate_limit)
        default_branch = payload.get("default_branch")
        html_url = payload.get("html_url")
        private = payload.get("private")
        expected_html_url = f"https://github.com/{repository}"
        if (not isinstance(default_branch, str) or not default_branch or len(default_branch) > 255 or
                not isinstance(html_url, str) or html_url.casefold() != expected_html_url.casefold() or
                type(private) is not bool):
            raise GitHubApiError("invalid_repository_response", status_code=response.status_code, rate_limit=rate_limit)
        description = payload.get("description")
        updated_at = payload.get("updated_at")
        if description is not None and not isinstance(description, str):
            raise GitHubApiError("invalid_repository_response", status_code=response.status_code, rate_limit=rate_limit)
        if updated_at is not None:
            updated_at = self._normalize_timestamp(updated_at, error_code="invalid_repository_response")
        default_branch = self._sanitize(default_branch, 255, secret=token)[0]
        return RemoteRepository(repository, default_branch, html_url, private,
                                self._sanitize(description, 2_000, secret=token)[0] if isinstance(description, str) else None,
                                updated_at if isinstance(updated_at, str) else None,
                                response_etag, False, rate_limit)

    async def list_pull_requests(self, owner_repo: str, *, cursor: str | None = None,
                                 state: str = "open", etag: str | None = None,
                                 token: str | None = None) -> RemotePullRequestPage:
        repository = self._validate_repository(owner_repo)
        if not isinstance(state, str) or state not in {"open", "closed", "all"}:
            raise GitHubApiError("invalid_pull_request_state")
        page = self._parse_cursor(cursor)
        response = await self._get(
            f"/repos/{self._quoted_repository(repository)}/pulls",
            params={"state": state, "per_page": self.page_size, "page": page},
            token=token, etag=etag,
        )
        rate_limit = self._rate_limit(response.headers)
        response_etag = self._safe_etag(response.headers.get("etag") or etag, secret=token)
        if response.status_code == 304:
            return RemotePullRequestPage((), str(page), None, response_etag, True, False, rate_limit)
        payload = self._json(response)
        if not isinstance(payload, list) or len(payload) > self.page_size:
            raise GitHubApiError("invalid_pull_request_response", status_code=response.status_code, rate_limit=rate_limit)
        items = tuple(self._parse_pull_request(repository, item, secret=token) for item in payload)
        more = len(items) >= self.page_size
        truncated = more and page >= self.max_pages
        next_cursor = str(page + 1) if more and not truncated else None
        return RemotePullRequestPage(items, str(page), next_cursor, response_etag, False, truncated, rate_limit)

    async def fetch_pull_request(self, owner_repo: str, number: int, *, etag: str | None = None,
                                 token: str | None = None) -> PullRequestContext:
        repository = self._validate_repository(owner_repo)
        if type(number) is not int or number < 1:
            raise GitHubApiError("invalid_pull_request_number")
        root = f"/repos/{self._quoted_repository(repository)}/pulls/{number}"
        response = await self._get(root, token=token, etag=etag)
        rate_limit = self._rate_limit(response.headers)
        response_etag = self._safe_etag(response.headers.get("etag") or etag, secret=token)
        if response.status_code == 304:
            return PullRequestContext(None, (), None, None, response_etag, True, False, rate_limit)
        payload = self._json(response)
        pull_request = self._parse_pull_request(repository, payload, expected_number=number, secret=token)
        files, incomplete, files_rate = await self._fetch_pull_request_files(repository, number, token)
        has_file_rate_data = any(value is not None for value in (
            files_rate.remaining, files_rate.reset_at, files_rate.retry_after,
        ))
        return PullRequestContext(pull_request, files, pull_request.base_sha, pull_request.head_sha,
                                  response_etag, False, incomplete or pull_request.body_truncated,
                                  files_rate if has_file_rate_data else rate_limit)

    async def _fetch_pull_request_files(self, repository: str, number: int, token: str | None):
        files: list[RemotePullRequestFile] = []
        total_patch_chars = 0
        incomplete = False
        latest_rate = RateLimit()
        for page in range(1, self.max_pages + 1):
            response = await self._get(
                f"/repos/{self._quoted_repository(repository)}/pulls/{number}/files",
                params={"per_page": self.page_size, "page": page}, token=token,
            )
            latest_rate = self._rate_limit(response.headers)
            payload = self._json(response)
            if not isinstance(payload, list):
                raise GitHubApiError("invalid_pull_request_files", status_code=response.status_code, rate_limit=latest_rate)
            for item in payload:
                if len(files) >= self.MAX_FILES:
                    incomplete = True
                    return tuple(files), incomplete, latest_rate
                parsed = self._parse_file(item, secret=token)
                remaining = max(0, self.MAX_PATCH_CHARS - total_patch_chars)
                patch = parsed["patch"]
                clipped_patch = patch[:remaining]
                patch_truncated = parsed["patch_truncated"] or len(clipped_patch) < len(patch)
                if not patch:
                    incomplete = True
                files.append(RemotePullRequestFile(
                    path=parsed["path"], status=parsed["status"], additions=parsed["additions"],
                    deletions=parsed["deletions"], changes=parsed["changes"],
                    patch=clipped_patch, patch_truncated=patch_truncated,
                ))
                total_patch_chars += len(clipped_patch)
                incomplete = incomplete or patch_truncated
            if len(payload) < self.page_size:
                return tuple(files), incomplete, latest_rate
            if page == self.max_pages:
                incomplete = True
        return tuple(files), incomplete, latest_rate

    async def _get(self, path: str, *, params: dict | None = None,
                   token: str | None = None, etag: str | None = None) -> _Response:
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "Tomato-Agent",
        }
        if token is not None:
            if (not token or token != token.strip() or len(token) > 4096
                    or any(character.isspace() for character in token)):
                raise GitHubApiError("invalid_github_credential")
            headers["Authorization"] = f"Bearer {token}"
        if etag is not None:
            if len(etag) > 512 or "\r" in etag or "\n" in etag:
                raise GitHubApiError("invalid_etag")
            if (token is not None and token in etag) or _SECRET.search(etag):
                raise GitHubApiError("sensitive_github_metadata")
            headers["If-None-Match"] = etag
        try:
            async with asyncio.timeout(self.timeout_seconds):
                async with self._client.stream("GET", f"{self.API_ROOT}{path}", params=params, headers=headers) as response:
                    rate_limit = self._rate_limit(response.headers)
                    if response.status_code == 304:
                        return _Response(response.status_code, response.headers, b"")
                    if ((response.status_code == 403
                         and (rate_limit.remaining == 0 or rate_limit.retry_after is not None))
                            or response.status_code == 429):
                        raise GitHubApiError("rate_limited", status_code=response.status_code, rate_limit=rate_limit)
                    if not 200 <= response.status_code < 300:
                        code = {401: "unauthorized", 403: "forbidden", 404: "not_found"}.get(
                            response.status_code, "github_api_error")
                        raise GitHubApiError(code, status_code=response.status_code, rate_limit=rate_limit)
                    content_length = response.headers.get("content-length")
                    if content_length and content_length.isdigit() and int(content_length) > self.max_response_bytes:
                        raise GitHubApiError("response_too_large", status_code=response.status_code, rate_limit=rate_limit)
                    chunks = bytearray()
                    async for chunk in response.aiter_bytes():
                        if len(chunks) + len(chunk) > self.max_response_bytes:
                            raise GitHubApiError("response_too_large", status_code=response.status_code, rate_limit=rate_limit)
                        chunks.extend(chunk)
                    return _Response(response.status_code, response.headers, bytes(chunks))
        except GitHubApiError:
            raise
        except TimeoutError as exc:
            raise GitHubApiError("timeout") from exc
        except httpx.TimeoutException as exc:
            raise GitHubApiError("timeout") from exc
        except httpx.RequestError as exc:
            raise GitHubApiError("network_error") from exc

    @staticmethod
    def _json(response: _Response):
        try:
            return json.loads(response.body)
        except (ValueError, UnicodeDecodeError) as exc:
            raise GitHubApiError("invalid_github_response", status_code=response.status_code,
                                 rate_limit=GitHubClient._rate_limit(response.headers)) from exc

    @classmethod
    def _parse_pull_request(cls, repository: str, payload, *, expected_number: int | None = None,
                            secret: str | None = None) -> RemotePullRequest:
        if not isinstance(payload, dict):
            raise GitHubApiError("invalid_pull_request_response")
        number = payload.get("number")
        title = payload.get("title")
        state = payload.get("state")
        draft = payload.get("draft")
        html_url = payload.get("html_url")
        updated_at = payload.get("updated_at")
        body = payload.get("body")
        base = payload.get("base")
        head = payload.get("head")
        base_sha = base.get("sha") if isinstance(base, dict) else None
        head_sha = head.get("sha") if isinstance(head, dict) else None
        expected_url = f"https://github.com/{repository}/pull/{number}"
        if (type(number) is not int or number < 1 or (expected_number is not None and number != expected_number)
                or not isinstance(title, str) or not title or len(title) > 1000
                or not isinstance(state, str) or state not in {"open", "closed"} or type(draft) is not bool
                or not isinstance(html_url, str) or html_url.casefold() != expected_url.casefold()
                or not isinstance(updated_at, str)
                or not isinstance(base_sha, str) or not _SHA.fullmatch(base_sha)
                or not isinstance(head_sha, str) or not _SHA.fullmatch(head_sha)
                or body is not None and not isinstance(body, str)):
            raise GitHubApiError("invalid_pull_request_response")
        updated_at = cls._normalize_timestamp(updated_at)
        body_text, body_truncated = cls._sanitize(body or "", cls.MAX_BODY_CHARS, secret=secret)
        title_text, _ = cls._sanitize(title, 1000, secret=secret)
        return RemotePullRequest(number, title_text, state, draft, html_url, updated_at,
                                 base_sha.lower(), head_sha.lower(), body_text, body_truncated)

    @classmethod
    def _parse_file(cls, payload: dict, *, secret: str | None = None) -> dict:
        if not isinstance(payload, dict):
            raise GitHubApiError("invalid_pull_request_files")
        path = payload.get("filename")
        status = payload.get("status")
        additions = payload.get("additions")
        deletions = payload.get("deletions")
        changes = payload.get("changes")
        patch = payload.get("patch")
        if (not isinstance(path, str) or not path or path.startswith("/") or "\\" in path
                or ".." in path.split("/") or any(part in {"", "."} for part in path.split("/"))
                or len(path) > 4096 or not isinstance(status, str)
                or status not in {"added", "modified", "removed", "renamed", "copied", "changed"}
                or any(type(value) is not int or value < 0 for value in (additions, deletions, changes))
                or patch is not None and not isinstance(patch, str)):
            raise GitHubApiError("invalid_pull_request_files")
        if secret and secret in path or _SECRET.search(path):
            raise GitHubApiError("sensitive_pull_request_path")
        for part in path.split("/"):
            stem = part.split(".", 1)[0].rstrip(" .").upper()
            if (any(character in '<>:"|?*' for character in part) or part.endswith((".", " "))
                    or stem in _WINDOWS_RESERVED or any(ord(character) < 32 for character in part)):
                raise GitHubApiError("invalid_pull_request_files")
        patch_text, patch_truncated = cls._sanitize(patch or "", cls.MAX_PATCH_CHARS, secret=secret)
        return {"path": path, "status": status, "additions": additions, "deletions": deletions,
                "changes": changes, "patch": patch_text, "patch_truncated": patch_truncated or patch is None}

    @staticmethod
    def _sanitize(text: str, limit: int, *, secret: str | None = None) -> tuple[str, bool]:
        scrubbed = _SECRET.sub("[REDACTED]", text)
        if secret:
            scrubbed = scrubbed.replace(secret, "[REDACTED]")
        return scrubbed[:limit], len(scrubbed) > limit

    @staticmethod
    def _safe_etag(value: str | None, *, secret: str | None) -> str | None:
        if value is None:
            return None
        if (len(value) > 512 or "\r" in value or "\n" in value
                or secret and secret in value or _SECRET.search(value)):
            raise GitHubApiError("sensitive_github_metadata")
        return value

    @staticmethod
    def _normalize_timestamp(value: str, *, error_code: str = "invalid_pull_request_response") -> str:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except (AttributeError, ValueError) as exc:
            raise GitHubApiError(error_code) from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise GitHubApiError(error_code)
        return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    @staticmethod
    def _rate_limit(headers: httpx.Headers) -> RateLimit:
        def integer(name: str) -> int | None:
            try:
                return int(headers[name]) if headers.get(name) is not None else None
            except ValueError:
                return None

        return RateLimit(integer("x-ratelimit-remaining"), integer("x-ratelimit-reset"), integer("retry-after"))

    @staticmethod
    def _validate_repository(owner_repo: str) -> str:
        if not isinstance(owner_repo, str) or owner_repo != owner_repo.strip():
            raise GitHubApiError("invalid_repository")
        parts = owner_repo.split("/")
        if len(parts) != 2 or not _OWNER.fullmatch(parts[0]) or not _REPO.fullmatch(parts[1]) or parts[1] in {".", ".."}:
            raise GitHubApiError("invalid_repository")
        return owner_repo.lower()

    @staticmethod
    def _quoted_repository(owner_repo: str) -> str:
        return "/".join(quote(part, safe="") for part in owner_repo.split("/"))

    def _parse_cursor(self, cursor: str | None) -> int:
        if cursor is None:
            return 1
        if not isinstance(cursor, str) or len(cursor) > 6 or not cursor.isdigit():
            raise GitHubApiError("invalid_pull_request_cursor")
        page = int(cursor)
        if not 1 <= page <= self.max_pages:
            raise GitHubApiError("invalid_pull_request_cursor")
        return page


__all__ = [
    "GitHubApiError", "GitHubClient", "PullRequestContext", "RateLimit", "RemotePullRequest",
    "RemotePullRequestFile", "RemotePullRequestPage", "RemoteRepository",
]
