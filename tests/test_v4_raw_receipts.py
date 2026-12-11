"""The version 1 raw receipt contract against the public HTTP application."""

import copy
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import json
import sqlite3
from threading import Barrier

from fastapi.testclient import TestClient
import pytest

from serein.api.http import create_app
from serein.bootstrap import initialize
from serein.compat.germany.raw_events import RawEventStore
from serein.config import Settings


URL = "/api/ingest-raw"
TOKEN = "synthetic-v4-receipt-test-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}
SOURCE = "v4:synthetic-s4ec"
CLIENT = "cheng-lichuan-gateway-v4"
TEXT = "  synthetic-v4-receipt-4ec\n\n\n【当前时间】e\u0301 🌙\n "
GOLDEN = {
    "user": "c48e5e3ee7bd8dc7185177ede26528c0bb5cf817fd95fb2e11ca84b270646e4c",
    "assistant": "1e4e44902691d4c280c3243bcfaf7ffb658b155b9a399a0d4d558f10a7397173",
}


def seal(event):
    fields = {k: v for k, v in event.items() if k != "projection_digest"}
    data = json.dumps(fields, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    event["projection_digest"] = sha256(data.encode("utf-8")).hexdigest()


def projection(role="user"):
    seq = 1 if role == "user" else 2
    event = {
        "source_event_id": f"msg_{seq:032x}", "conversation_id": "conv_" + "1" * 32,
        "seq": seq, "turn_id": "turn_" + "2" * 32, "role": role,
        "created_at": "2026-01-02T03:04:05.001002+00:00", "text": TEXT,
        "projection_version": 1, "projection_digest": GOLDEN[role],
    }
    return {"source": SOURCE, "session_id": event["conversation_id"],
            "client": CLIENT, "events": [event]}


def send(client, payload, **kwargs):
    key = f"serein:raw_ingest:{payload['source']}:{payload['events'][0]['source_event_id']}"
    return client.post(URL, json=payload, headers=kwargs.get("headers", {"Idempotency-Key": key}))


def confirmation(response, payload, status):
    assert response.status_code == 200, response.text
    [item] = response.json()["items"]
    event = payload["events"][0]
    assert type(item["raw_id"]) is int and item["raw_id"] > 0
    assert item == {
        "source_event_id": event["source_event_id"], "status": status,
        "raw_id": item["raw_id"], "projection_digest": event["projection_digest"],
    }
    return item


def read_rows(settings):
    with closing(sqlite3.connect(settings.database)) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute("SELECT * FROM raw_events ORDER BY id")]


@pytest.fixture
def settings(tmp_path):
    config = Settings(tmp_path / "memory.db", writable=True, source_lifecycle=True)
    initialize(config)
    return config


def receiver(settings):
    return TestClient(create_app(settings, token=TOKEN, live=True), headers=AUTH)


@pytest.mark.parametrize("role", ["user", "assistant"])
def test_v4_projection_receipt_is_verbatim_and_recoverable(settings, role, caplog):
    payload = projection(role)
    with receiver(settings) as client:
        first = confirmation(send(client, payload), payload, "inserted")
        assert confirmation(send(client, payload), payload, "duplicate") == {
            **first, "status": "duplicate",
        }
    with receiver(settings) as restarted:
        assert confirmation(send(restarted, payload), payload, "duplicate") == {
            **first, "status": "duplicate",
        }
    [row] = read_rows(settings)
    assert (row["id"], row["text"], row["role"]) == (first["raw_id"], TEXT, role)
    assert row["event_hash"].endswith(first["projection_digest"])
    assert json.loads(row["metadata_json"]) == {
        k: payload["events"][0][k] for k in ("seq", "turn_id", "projection_version")
    }
    assert "synthetic-v4-receipt-4ec" not in caplog.text
    assert TOKEN not in caplog.text


def test_v4_projection_concurrent_retry_writes_once(settings):
    payload = projection()
    start = Barrier(4)
    with receiver(settings) as client, ThreadPoolExecutor(max_workers=4) as pool:
        def receive(_index):
            start.wait(timeout=5)
            return send(client, payload)

        responses = list(pool.map(receive, range(4)))
    statuses = [response.json()["items"][0]["status"] for response in responses]
    assert sorted(statuses) == ["duplicate", "duplicate", "duplicate", "inserted"]
    items = [confirmation(r, payload, status) for r, status in zip(responses, statuses)]
    [row] = read_rows(settings)
    assert {i["raw_id"] for i in items} == {row["id"]}


@pytest.mark.parametrize(("field", "value"), [
    ("text", "synthetic-v4-rewritten-4ec"), ("role", "assistant"), ("seq", 3),
    ("turn_id", "turn_" + "3" * 32), ("metadata", {"note": "synthetic-forbidden-extra"}),
    ("projection_version", 2), ("projection_digest", "b" * 64),
])
def test_v4_projection_changed_identity_content_conflicts(settings, field, value):
    payload = projection()
    changed = copy.deepcopy(payload)
    event = changed["events"][0]
    event[field] = value
    if field != "projection_digest":
        seal(event)
    with receiver(settings) as client:
        first = confirmation(send(client, payload), payload, "inserted")
        before = read_rows(settings)
        rejected = send(client, changed)
        assert rejected.status_code == 409
        assert rejected.json()["items"][0]["status"] == "conflict"
        if field in {"text", "role", "seq", "turn_id"}:
            assert rejected.json()["items"][0]["projection_digest"] == first["projection_digest"]
        assert "synthetic-v4-rewritten-4ec" not in rejected.text
        assert "synthetic-forbidden-extra" not in rejected.text
        assert TOKEN not in rejected.text
        assert read_rows(settings) == before
        assert confirmation(send(client, payload), payload, "duplicate")["raw_id"] == first["raw_id"]


@pytest.mark.parametrize("key", ["missing", "wrong"])
def test_v4_projection_requires_the_frozen_idempotency_namespace(settings, key):
    headers = {} if key == "missing" else {"Idempotency-Key": "serein:raw_ingest:wrong"}
    with receiver(settings) as client:
        rejected = send(client, projection(), headers=headers)
    assert rejected.status_code == 422
    assert read_rows(settings) == []
    assert "synthetic-v4-receipt-4ec" not in rejected.text


def test_v4_projection_recomputes_digest_for_a_new_identity(settings):
    payload = projection()
    payload["events"][0]["projection_digest"] = "a" * 64
    with receiver(settings) as client:
        rejected = send(client, payload)
    assert rejected.status_code == 409
    assert rejected.json()["items"] == [{
        "source_event_id": payload["events"][0]["source_event_id"], "status": "conflict",
        "projection_digest": GOLDEN["user"],
    }]
    assert read_rows(settings) == []


def test_v4_projection_rejects_ambiguous_json_without_echo(settings):
    payload = projection()
    raw = json.dumps(payload)
    raw = raw.replace('"client":', f'"client":"{CLIENT}","client":', 1)
    key = f"serein:raw_ingest:{SOURCE}:{payload['events'][0]['source_event_id']}"
    with receiver(settings) as client:
        response = client.post(URL, content=raw, headers={
            "Content-Type": "application/json", "Idempotency-Key": key,
        })
    assert response.status_code == 422
    assert "synthetic-v4-receipt-4ec" not in response.text
    assert read_rows(settings) == []


@pytest.mark.parametrize("action", ["hide", "privacy_delete"])
def test_v4_retry_cannot_confirm_an_inactive_source(settings, action):
    payload = projection()
    with receiver(settings) as client:
        first = confirmation(send(client, payload), payload, "inserted")
        response = client.post("/v1/host/source-lifecycle", json={
            "version": 1, "operation_id": "synthetic-raw-receipt-action", "action": action,
            "source": SOURCE, "source_event_id": first["source_event_id"], "raw_id": first["raw_id"],
        })
        assert response.status_code == 200, response.text
        rejected = send(client, payload)
    assert rejected.status_code == 409
    expected = "held" if action == "hide" else "tombstoned"
    assert rejected.json()["items"] == [{
        "status": expected, "source_event_id": first["source_event_id"],
    }]
    assert len(read_rows(settings)) == (0 if action == "privacy_delete" else 1)


@pytest.mark.parametrize("field", ["text", "metadata_json"])
def test_v4_retry_refuses_a_raw_row_with_inconsistent_proof(settings, field):
    payload = projection()
    with receiver(settings) as client:
        item = confirmation(send(client, payload), payload, "inserted")
        value = "synthetic-outside-update" if field == "text" else "{}"
        with closing(sqlite3.connect(settings.database)) as conn, conn:
            conn.execute(f"UPDATE raw_events SET {field} = ? WHERE id = ?", (value, item["raw_id"]))
        response = send(client, payload)
        assert response.status_code == 409
        assert response.json()["items"] == [{
            "source_event_id": item["source_event_id"], "status": "conflict",
        }]
        assert read_rows(settings)[0][field] == value


def test_v4_projection_commit_failure_rolls_back_raw_and_confirmation(settings, monkeypatch):
    payload = projection()
    connect = RawEventStore._connect
    denied = []

    def deny_commit(action, operation, *_args):
        if action == sqlite3.SQLITE_TRANSACTION and operation == "COMMIT":
            denied.append(operation)
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def failing_connection(archive):
        conn = connect(archive)
        conn.set_authorizer(deny_commit)
        return conn

    with receiver(settings) as client:
        with monkeypatch.context() as patch:
            patch.setattr(RawEventStore, "_connect", failing_connection)
            response = send(client, payload)
        assert response.status_code == 503, response.text
        assert denied == ["COMMIT"]
        assert "projection_digest" not in response.text
        assert read_rows(settings) == []
        confirmation(send(client, payload), payload, "inserted")


def test_disabled_raw_route_auth_and_no_business_storage(tmp_path, monkeypatch):
    settings = Settings(tmp_path / "absent.db", tmp_path / "absent-index.sqlite")
    connect = sqlite3.connect

    def only_oauth(path, *args, **kwargs):
        assert "absent.oauth.db" in str(path), "disabled raw route accessed business storage"
        return connect(path, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", only_oauth)
    with TestClient(create_app(settings, token=TOKEN)) as client:
        response = client.post(URL, headers=AUTH, content=b"invalid-json")
        assert response.status_code == 404
        assert response.headers["content-type"] == "application/json"
        assert response.json() == {"detail": "receiver_disabled"}
        for headers in ({}, {"Authorization": "Bearer synthetic-wrong"}):
            assert client.post(URL, headers=headers, json=projection()).status_code == 401
        unknown = client.post("/api/unknown-for-raw-test", headers=AUTH, json=projection())
        assert unknown.status_code == 404 and unknown.json() == {"detail": "Not Found"}
    assert not settings.database.exists() and not settings.index.exists()


def test_bridge_and_unmarked_payload_keep_legacy_receipt_shape(settings):
    bridge = {"source": "assistant_bridge_codex", "client": "bridge", "events": [
        {"source_event_id": "old-7", "role": "assistant", "text": "synthetic-bridge-text",
         "metadata": {"assistant_message_id": 7}},
    ]}
    unmarked = projection()
    unmarked.pop("client")
    with receiver(settings) as client:
        for payload in (bridge, unmarked):
            response = client.post(URL, json=payload)
            assert response.status_code == 200
            body = response.json()
            assert set(body) == {"ok", "inserted", "duplicate", "rejected", "items"}
            [item] = body["items"]
            assert set(item) == {"id", "status", "source", "source_event_id", "role"}
            assert item["status"] == "inserted"
        # An identity already taken by a legacy insert has no V4 projection proof.
        conflict = send(client, projection())
        assert conflict.status_code == 409
        assert conflict.json()["items"][0]["status"] == "conflict"
    assert len(read_rows(settings)) == 2
