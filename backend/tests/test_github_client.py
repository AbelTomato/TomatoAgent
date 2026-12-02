import asyncio

import httpx
import pytest

from app.github import GitHubClient
from app.github.client import GitHubApiError


def test_github_client_is_part_of_the_github_domain():
    assert GitHubClient is not None


@pytest.mark.asyncio
async def test_fetch_repository_sends_etag_and_short_lived_token():
    requests = []

    async def handler(request):
        requests.append(request)
        return httpx.Response(200, headers={"ETag": '"repo-v2"'}, json={
            "full_name": "octocat/hello-world", "default_branch": "main",
            "html_url": "https://github.com/octocat/hello-world", "private": False,
            "description": "Example", "updated_at": "2026-11-21T12:00:00Z",
        })

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        result = await client.fetch_repository("octocat/hello-world", etag='"repo-v1"', token="test-github-token")

    assert result.repository == "octocat/hello-world"
    assert result.default_branch == "main"
    assert result.etag == '"repo-v2"'
    assert requests[0].headers["if-none-match"] == '"repo-v1"'
    assert requests[0].headers["authorization"] == "Bearer test-github-token"
    assert "test-github-token" not in repr(result)


@pytest.mark.asyncio
async def test_fetch_repository_reports_unchanged_etag():
    requests = []

    async def handler(_request):
        requests.append(_request)
        return httpx.Response(304, headers={"X-RateLimit-Remaining": "57"})

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        result = await client.fetch_repository("octocat/hello-world", etag='"repo-v1"')

    assert result.not_modified is True
    assert result.etag == '"repo-v1"'
    assert result.rate_limit.remaining == 57
    assert "authorization" not in requests[0].headers


@pytest.mark.asyncio
async def test_pull_request_page_reports_unchanged_etag():
    async def handler(request):
        assert request.headers["if-none-match"] == '"prs-v1"'
        return httpx.Response(304, headers={"ETag": '"prs-v1"', "X-RateLimit-Remaining": "10"})

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        result = await client.list_pull_requests("octocat/hello-world", etag='"prs-v1"')
    assert result.not_modified is True
    assert result.etag == '"prs-v1"'
    assert result.items == ()


@pytest.mark.asyncio
async def test_list_pull_requests_uses_bounded_page_cursor_and_redacts_text():
    requests = []

    async def handler(request):
        requests.append(request)
        return httpx.Response(200, headers={"ETag": '"prs-page-1"'}, json=[
            {
                "number": 12, "title": "Fix parser", "state": "open", "draft": False,
                "html_url": "https://github.com/octocat/hello-world/pull/12",
                "updated_at": "2026-11-21T12:00:00Z", "body": "Uses github_pat_abcdefghijklmnopqrstuvwxyz123456",
                "base": {"sha": "a" * 40}, "head": {"sha": "b" * 40},
            },
            {
                "number": 13, "title": "Add tests", "state": "open", "draft": True,
                "html_url": "https://github.com/octocat/hello-world/pull/13",
                "updated_at": "2026-11-21T13:00:00Z", "body": "Second page item",
                "base": {"sha": "a" * 40}, "head": {"sha": "c" * 40},
            },
        ])

    async with GitHubClient(transport=httpx.MockTransport(handler), page_size=2, max_pages=3) as client:
        page = await client.list_pull_requests("octocat/hello-world", state="open", token="ghp-example")
        next_page = await client.list_pull_requests("octocat/hello-world", cursor=page.next_cursor)

    assert len(page.items) == 2
    assert page.next_cursor == "2"
    assert page.items[0].head_sha == "b" * 40
    assert "github_pat_" not in page.items[0].body
    assert requests[0].url.params["per_page"] == "2"
    assert requests[0].url.params["page"] == "1"
    assert requests[0].headers["authorization"] == "Bearer ghp-example"
    assert next_page.cursor == "2"
    assert requests[1].url.params["page"] == "2"
    assert "authorization" not in requests[1].headers


@pytest.mark.asyncio
async def test_api_error_exposes_rate_limit_without_raw_response_body():
    async def handler(_request):
        return httpx.Response(403, headers={
            "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1795262400", "Retry-After": "60",
        }, json={"message": "sensitive response text must not escape"})

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(GitHubApiError) as captured:
            await client.fetch_repository("octocat/hello-world")

    assert captured.value.code == "rate_limited"
    assert captured.value.status_code == 403
    assert captured.value.rate_limit.remaining == 0
    assert captured.value.rate_limit.retry_after == 60
    assert "sensitive response text" not in str(captured.value)


@pytest.mark.asyncio
async def test_secondary_rate_limit_is_classified_from_retry_after():
    async def handler(_request):
        return httpx.Response(403, headers={"X-RateLimit-Remaining": "12", "Retry-After": "30"}, json={})

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(GitHubApiError, match="rate_limited") as captured:
            await client.fetch_repository("octocat/hello-world")
    assert captured.value.rate_limit.retry_after == 30


@pytest.mark.asyncio
async def test_oversized_github_response_is_rejected():
    async def handler(_request):
        return httpx.Response(200, content=b"{" + b"x" * 512 + b"}")

    async with GitHubClient(transport=httpx.MockTransport(handler), max_response_bytes=128) as client:
        with pytest.raises(GitHubApiError, match="response_too_large"):
            await client.fetch_repository("octocat/hello-world")


@pytest.mark.asyncio
async def test_github_redirect_is_not_followed_with_a_credential():
    requests = []

    async def handler(request):
        requests.append(request)
        return httpx.Response(302, headers={"Location": "https://other.example.test/collect"})

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(GitHubApiError):
            await client.fetch_repository("octocat/hello-world", token="private-token")

    assert len(requests) == 1
    assert requests[0].headers["authorization"] == "Bearer private-token"


@pytest.mark.asyncio
async def test_malformed_repository_identity_and_pull_request_are_rejected():
    requests = []

    async def handler(request):
        requests.append(request)
        if request.url.path.endswith("/pulls/4"):
            return httpx.Response(200, json={"number": 5})
        return httpx.Response(200, json={
            "full_name": "someone-else/repository", "default_branch": "main",
            "html_url": "https://github.com/someone-else/repository", "private": False,
        })

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(GitHubApiError, match="invalid_repository_response"):
            await client.fetch_repository("octocat/hello-world")
        with pytest.raises(GitHubApiError, match="invalid_pull_request_response"):
            await client.fetch_pull_request("octocat/hello-world", 4)
        with pytest.raises(GitHubApiError, match="invalid_repository"):
            await client.fetch_repository("octocat/../other")
        with pytest.raises(GitHubApiError, match="invalid_pull_request_state"):
            await client.list_pull_requests("octocat/hello-world", state=[])
        with pytest.raises(GitHubApiError, match="invalid_pull_request_cursor"):
            await client.list_pull_requests("octocat/hello-world", cursor="9" * 10000)

    assert len(requests) == 2


@pytest.mark.asyncio
async def test_repository_url_must_match_bound_identity_exactly():
    async def handler(_request):
        return httpx.Response(200, json={
            "full_name": "octocat/hello-world", "default_branch": "main",
            "html_url": "https://github.com/octocat/hello-world?token=private-token-value",
            "private": False,
        })

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(GitHubApiError, match="invalid_repository_response"):
            await client.fetch_repository("octocat/hello-world", token="private-token-value")


@pytest.mark.asyncio
async def test_pull_request_rejects_naive_or_invalid_timestamps():
    async def handler(_request):
        return httpx.Response(200, json={
            "number": 4, "title": "Fix parser", "state": "open", "draft": False,
            "html_url": "https://github.com/octocat/hello-world/pull/4",
            "updated_at": "yesterday", "body": None,
            "base": {"sha": "a" * 40}, "head": {"sha": "b" * 40},
        })

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(GitHubApiError, match="invalid_pull_request_response"):
            await client.fetch_pull_request("octocat/hello-world", 4)


@pytest.mark.asyncio
async def test_pull_request_context_is_pinned_and_patch_content_is_bounded():
    async def handler(request):
        if request.url.path.endswith("/files"):
            return httpx.Response(200, json=[{
                "filename": "src/parser.py", "status": "modified", "additions": 1,
                "deletions": 0, "changes": 1, "patch": "+# Bearer abcdefghijklmnopqrstuvwxyz123456",
            }])
        return httpx.Response(200, headers={"ETag": '"pr-v4"'}, json={
            "number": 4, "title": "Fix parser", "state": "open", "draft": False,
            "html_url": "https://github.com/octocat/hello-world/pull/4",
            "updated_at": "2026-11-21T12:00:00Z", "body": "Review this change",
            "base": {"sha": "a" * 40}, "head": {"sha": "b" * 40},
        })

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        context = await client.fetch_pull_request("octocat/hello-world", 4, token="private-token")

    assert context.base_sha == "a" * 40
    assert context.head_sha == "b" * 40
    assert context.etag == '"pr-v4"'
    assert context.files[0].path == "src/parser.py"
    assert "Bearer abcdefgh" not in context.files[0].patch


@pytest.mark.asyncio
async def test_exact_configured_token_is_redacted_from_remote_text():
    token = "private-token-value"

    async def handler(request):
        if request.url.path.endswith("/files"):
            return httpx.Response(200, json=[{
                "filename": "src/parser.py", "status": "modified", "additions": 1,
                "deletions": 0, "changes": 1, "patch": f"+{token}",
            }])
        if request.url.path.endswith("/pulls/4"):
            return httpx.Response(200, json={
                "number": 4, "title": f"Fix {token}", "state": "open", "draft": False,
                "html_url": "https://github.com/octocat/hello-world/pull/4",
                "updated_at": "2026-11-21T12:00:00Z", "body": f"Review {token}",
                "base": {"sha": "a" * 40}, "head": {"sha": "b" * 40},
            })
        if request.url.path.endswith("/pulls"):
            return httpx.Response(200, json=[{
                "number": 4, "title": f"Fix {token}", "state": "open", "draft": False,
                "html_url": "https://github.com/octocat/hello-world/pull/4",
                "updated_at": "2026-11-21T12:00:00Z", "body": f"Review {token}",
                "base": {"sha": "a" * 40}, "head": {"sha": "b" * 40},
            }])
        return httpx.Response(200, json={
            "full_name": "octocat/hello-world", "default_branch": f"main-{token}",
            "html_url": "https://github.com/octocat/hello-world", "private": True,
            "description": f"Project {token}", "updated_at": "2026-11-21T12:00:00Z",
        })

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        repository = await client.fetch_repository("octocat/hello-world", token=token)
        page = await client.list_pull_requests("octocat/hello-world", token=token)
        context = await client.fetch_pull_request("octocat/hello-world", 4, token=token)

    assert token not in repr(repository)
    assert token not in repr(page)
    assert token not in repr(context)


@pytest.mark.asyncio
async def test_pull_request_path_containing_configured_credential_is_rejected():
    token = "private-token-value"

    async def handler(request):
        if request.url.path.endswith("/files"):
            return httpx.Response(200, json=[{
                "filename": f"src/{token}.py", "status": "modified", "additions": 1,
                "deletions": 0, "changes": 1, "patch": "+safe",
            }])
        return httpx.Response(200, json={
            "number": 4, "title": "Fix parser", "state": "open", "draft": False,
            "html_url": "https://github.com/octocat/hello-world/pull/4",
            "updated_at": "2026-11-21T12:00:00Z", "body": "safe",
            "base": {"sha": "a" * 40}, "head": {"sha": "b" * 40},
        })

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(GitHubApiError, match="sensitive_pull_request_path"):
            await client.fetch_pull_request("octocat/hello-world", 4, token=token)


@pytest.mark.asyncio
async def test_github_request_timeout_is_classified():
    class SlowTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, _request):
            await asyncio.sleep(0.1)
            return httpx.Response(200, json={})

    async with GitHubClient(transport=SlowTransport(), timeout_seconds=0.01) as client:
        with pytest.raises(GitHubApiError, match="timeout"):
            await client.fetch_repository("octocat/hello-world")


@pytest.mark.asyncio
async def test_transport_timeout_is_classified():
    async def handler(_request):
        raise httpx.ReadTimeout("private network detail")

    async with GitHubClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(GitHubApiError, match="timeout") as captured:
            await client.fetch_repository("octocat/hello-world")
    assert "private network detail" not in str(captured.value)
