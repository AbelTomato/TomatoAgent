from datetime import datetime, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.github.models import (
    RepositoryBinding,
    RepoSnapshot,
    Trigger,
    TriggerReceipt,
    WorkItem,
)


def binding(**overrides):
    values = {
        "repo_id": str(uuid4()), "repository": "owner/repo",
        "project_id": "project-1", "workspace_id": "workspace-1",
    }
    return RepositoryBinding(**(values | overrides))


def test_repository_identity_is_canonical_and_strict():
    record = binding()
    assert record.repository == "owner/repo"
    with pytest.raises(ValidationError):
        binding(repository="Owner/repo")
    with pytest.raises(ValidationError):
        binding(project_id=" ")
    with pytest.raises(ValidationError):
        binding(unexpected="value")


def test_repo_snapshot_has_bounded_json_profile_and_versioned_identity():
    base = {
        "snapshot_id": str(uuid4()), "repo_id": str(uuid4()),
        "commit_sha": "a" * 40, "tree_sha": "b" * 40,
        "profile_schema_version": 1, "profile": {"languages": ["Python"]},
        "profile_digest": "c" * 64,
        "created_at": datetime.now(timezone.utc),
    }
    snapshot = RepoSnapshot(**base)
    assert snapshot.profile_schema_version == 1
    for patch in ({"profile_schema_version": 0}, {"profile_schema_version": 99},
                  {"profile": {"token": "must-not-persist"}},
                  {"profile": {"nested": {"api_key": "secret"}}},
                  {"profile": {"value": float("nan")}},
                  {"unknown": True}):
        with pytest.raises(ValidationError):
            RepoSnapshot(**(base | patch))
    with pytest.raises(ValidationError):
        RepoSnapshot(**(base | {"profile": {"blob": "x" * (1024 * 1024 + 1)}}))


def test_work_item_and_session_reference_have_distinct_identities_and_lifecycle():
    record = WorkItem(
        work_item_id=str(uuid4()), repo_id=str(uuid4()), thread_key="github-pr:17",
        kind="pull_request", title="Review PR", status="open", session_id=None,
        created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc),
    )
    assert record.work_item_id != record.repo_id
    linked = record.model_copy(update={"session_id": str(uuid4())})
    assert linked.session_id is not None
    with pytest.raises(ValidationError):
        WorkItem(**(record.model_dump() | {"status": "made_up"}))
    with pytest.raises(ValidationError):
        WorkItem(**(record.model_dump() | {"extra": "no"}))


def test_trigger_and_receipt_keep_source_identity_separate_from_github_identity():
    now = datetime.now(timezone.utc)
    trigger = Trigger(
        trigger_id=str(uuid4()), source="github", external_event_id="delivery-1",
        client_request_id=None, repo_id=str(uuid4()), thread_key="github-pr:17",
        event_type="pull_request_review", occurred_at=now, received_at=now,
        payload={"action": "submitted"}, schema_version=1,
    )
    receipt = TriggerReceipt(trigger_id=trigger.trigger_id, work_item_id=str(uuid4()),
                             status="pending", created_at=now)
    assert receipt.trigger_id == trigger.trigger_id
    with pytest.raises(ValidationError):
        Trigger(**(trigger.model_dump() | {"client_request_id": "also-set"}))
    with pytest.raises(ValidationError):
        Trigger(**(trigger.model_dump() | {"external_event_id": None, "client_request_id": None}))
    for patch in ({"source": " "}, {"schema_version": 0}, {"event_type": "bad type"},
                  {"payload": {"authorization": "Bearer secret"}},
                  {"payload": {"nested": {"password": "x"}}}, {"unknown": 1}):
        with pytest.raises(ValidationError):
            Trigger(**(trigger.model_dump() | patch))
    with pytest.raises(ValidationError):
        Trigger(**(trigger.model_dump() | {"payload": {"blob": "x" * (64 * 1024 + 1)}}))


def test_all_persisted_timestamps_reject_naive_datetimes():
    now = datetime.now(timezone.utc)
    base = {
        "snapshot_id": str(uuid4()), "repo_id": str(uuid4()), "commit_sha": "a" * 40,
        "tree_sha": "b" * 40, "profile_schema_version": 1, "profile": {},
        "profile_digest": "c" * 64, "created_at": now,
    }
    with pytest.raises(ValidationError):
        RepoSnapshot(**(base | {"created_at": now.replace(tzinfo=None)}))
    work = {
        "work_item_id": str(uuid4()), "repo_id": str(uuid4()), "thread_key": "github-pr:1",
        "kind": "pull_request", "title": "PR", "status": "open",
        "session_id": None, "created_at": now, "updated_at": now,
    }
    with pytest.raises(ValidationError):
        WorkItem(**(work | {"updated_at": now.replace(tzinfo=None)}))
    trigger = Trigger(
        trigger_id=str(uuid4()), source="github", external_event_id="delivery-time",
        repo_id=str(uuid4()), thread_key="github-pr:1", event_type="review",
        occurred_at=now, received_at=now, payload={}, schema_version=1,
    )
    with pytest.raises(ValidationError):
        Trigger(**(trigger.model_dump() | {"occurred_at": now.replace(tzinfo=None)}))

