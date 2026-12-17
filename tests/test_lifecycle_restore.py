"""C1-A offline restore with synthetic stores and ephemeral signing fixtures."""

import asyncio
import base64
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import pytest

from serein import restore
from serein.bootstrap import initialize
from serein.compat.raw_archive import raw_archive
from serein.compat.v4_raw_ingest import ingest as strict_ingest
from serein.config import Settings, load_settings
from serein.core.source_state import document_lifecycle
from serein.core.store import Store, encode
from serein.legacy_migration.originals import import_originals, read_rows
from serein.restore_manifest import RestoreConfig, RestoreError, read_bundle, read_head


SOURCE = "v4:synthetic-core"
OTHER = "v4:unrelated"
EVENT = "msg_" + "1" * 32
CANARY = "c1astoragecanary synthetic quoted original"
STOPPED = "SERVICES_STOPPED"
GENESIS = "0" * 64
ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = ROOT / "src/serein/core"
FROZEN_SCHEMAS = (
    "a5928394ba35b56892e2e233542daaf316d20f8e6d34d6497c8213144c960d0a",
    "57b6e562d191acb0cc644f566663a0954ba3d48e1bfcaf10a689fe80c77622f1",
    "dcd510993f55bc4e3e37697325f9a8d9bd4fd3168237ad429b88d48aab4b41f9",
    "f2a66fde15b588015af1b3770a4b54adc9b88959700c4e646fdabf70e7bfa041",
    "1ee4d06ea3c11c3bb9bbd2b0eb3a0bd60e0950b9b175aa7e8befb3916cbcb36c",
    "05f8bf984f23f49ae9f967be95f0eba5f591acd3ab7a3ff54520e56cadd07409",
    "f671a2688bd8deb36415883d67c048b6a65a4b03489402f2efe49dd427293cc4",
    "46de368e18f09bdc483f625a43c2d5cafe68437aae7a06bfa3d2ae7ac0e7aad1",
    "287e18215f2f47695551f2579431c6107537ca65a76329a49c4cd49c688186ad",
    "46501eb4a0d7e7fd049d4f15468faddc7bdcba0a1411d53f16360c1142392fd3",
    "be24ed9776c68ab0a51f07d79e3630f28605284f3d4e7c3402960a986693c32b",
)


def wire(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def b64(data):
    return base64.b64encode(data).decode("ascii")


def tombstone(source, event):
    value = b"serein-source-lifecycle-v1\0tombstone\0" + wire([source, event])
    return "tombstone_" + sha256(value).hexdigest()


class Authority:
    def __init__(self, key, head_path):
        self.key = key
        self.head_path = head_path
        self.fields = {"manifest_version": 1, "ledger_id": "synthetic-ledger", "epoch": "epoch-1"}

    def record(self, action, event=EVENT, *, previous=None, source=SOURCE, operation_id=None):
        seq = int(previous["seq"]) + 1 if previous else 1
        record = dict(self.fields, action=action, source=source, source_event_id=event,
                      seq=str(seq), prev_hash=previous["record_hash"] if previous else GENESIS,
                      operation_id=operation_id or f"operation-{seq}",
                      request_fingerprint=sha256(wire([seq, action, source, event])).hexdigest())
        if action == "supersede":
            record["replacement"] = {"source": OTHER, "source_event_id": "replacement"}
        if action == "privacy_delete":
            record["tombstone_id"] = tombstone(source, event)
        record["record_hash"] = sha256(b"serein-lifecycle-restore-v1/record\0" + wire(record)).hexdigest()
        return record

    def head(self, last=None, **changes):
        head = dict(self.fields, seq=last["seq"] if last else "0",
                    record_hash=last["record_hash"] if last else GENESIS, key_id="synthetic-key")
        head.update(changes)
        head["signature"] = b64(self.key.sign(b"serein-lifecycle-restore-v1/head\0" + wire(head)))
        return head

    def publish(self, records, *, head=None):
        head = head if head is not None else self.head(records[-1] if records else None)
        self.head_path.write_bytes(wire(head))
        bundle = self.head_path.with_name("bundle.json")
        bundle.write_bytes(wire({"records": records, "signed_head": head}))
        return bundle


@pytest.fixture
def instance(tmp_path):
    authority_path = tmp_path / "external-head" / "head.json"
    authority_path.parent.mkdir()
    key = Ed25519PrivateKey.generate()
    authority = Authority(key, authority_path)
    unmanaged = Settings(tmp_path / "runtime" / "main.db", writable=True)
    initialize(unmanaged)
    config = RestoreConfig("synthetic-ledger", "epoch-1", "synthetic-lineage", authority_path,
                           {"synthetic-key": key.public_key().public_bytes_raw()})
    return replace(unmanaged, restore=config), authority


def replay(settings, bundle):
    return restore.apply(settings, bundle, confirmation=STOPPED)


def insert(archive, event=EVENT, *, source=SOURCE, text=CANARY):
    result = archive.ingest([{"source": source, "source_event_id": event, "role": "user", "text": text}])
    return result["items"][0]


def versioned(path, version):
    with closing(sqlite3.connect(path)) as conn:
        for n in range(1, version + 1):
            name = "schema.sql" if n == 1 else f"schema_v{n}.sql"
            conn.executescript((SCHEMAS / name).read_text(encoding="utf-8"))


def read_rows_from_db(settings, sql, parameters=()):
    with closing(sqlite3.connect(settings.database)) as conn:
        return conn.execute(sql, parameters).fetchall()


def test_documented_golden_vectors(instance):
    settings, authority = instance
    doc = (ROOT / "docs/phase-4e-c-lifecycle-restore.md").read_text(encoding="utf-8")
    vectors = json.loads(doc.split("~~~json\n", 1)[1].split("\n~~~", 1)[0])
    assert [len(vector["records"]) for vector in vectors] == [1, 3]
    for vector in vectors:
        head_payload = vector["head_payload"].encode()
        head = json.loads(head_payload)
        config = replace(settings.restore, ledger_id=head["ledger_id"], epoch=head["epoch"],
                         keys={head["key_id"]: base64.b64decode(vector["public_key"])})
        assert wire(head) == head_payload
        head["signature"] = vector["signature"]
        records = []
        for item in vector["records"]:
            canonical = item["canonical"].encode()
            record = json.loads(canonical)
            assert wire(record) == canonical
            assert sha256(b"serein-lifecycle-restore-v1/record\0" + canonical).hexdigest() == item["hash"]
            records.append({**record, "record_hash": item["hash"]})
        bundle = authority.publish(records, head=head)
        verified_head = read_head(replace(settings, restore=config))
        assert read_bundle(bundle, config, verified_head) == records


@pytest.mark.parametrize("field,value", [
    ("manifest_version", 2), ("manifest_version", True), ("seq", "01"), ("seq", 1),
    ("seq", "9223372036854775808"), ("prev_hash", "A" * 64), ("prev_hash", "8" * 64),
    ("record_hash", "A" * 64), ("record_hash", "5" * 64), ("source", "v4:other"),
    ("source_event_id", "different"), ("operation_id", "different"),
    ("action", "unhide"), ("request_fingerprint", "f" * 64), ("tombstone_id", "different"),
    ("ledger_id", "other-ledger"), ("epoch", "wrong-epoch"), ("raw_id", 123), ("text", CANARY),
])
def test_rejects_record_tampering_before_any_write(instance, field, value):
    settings, authority = instance
    good = authority.record("privacy_delete")
    bundle = authority.publish([good])
    bundle.write_bytes(wire({"records": [{**good, field: value}], "signed_head": read_head(settings)}))
    before = settings.database.read_bytes()
    with pytest.raises(RestoreError) as refused:
        replay(settings, bundle)
    assert CANARY not in str(refused.value)
    assert before == settings.database.read_bytes()
    assert sorted(path.name for path in settings.database.parent.iterdir()) == ["main.db"]


@pytest.mark.parametrize("mutate", [
    lambda data: b"\xef\xbb\xbf" + data,
    lambda data: data + b"\n",
    lambda data: data.replace(b'"ledger_id":', b'"ledger_id":"duplicate","ledger_id":', 1),
    lambda data: data.replace(b'"manifest_version":1', b'"manifest_version":1.0', 1),
    lambda data: data.replace(b'"manifest_version":1', b'"manifest_version":NaN', 1),
    lambda data: data.replace(b'"manifest_version":1', b'"manifest_version":Infinity', 1),
    lambda data: data[:-5],
])
def test_noncanonical_json_rejected(instance, mutate):
    settings, authority = instance
    path = authority.publish([authority.record("hide")])
    path.write_bytes(mutate(path.read_bytes()))
    with pytest.raises(RestoreError, match="bundle_invalid_json"):
        restore.verify(settings, path)


@pytest.mark.parametrize("field,value,reason", [
    ("manifest_version", 2, "head_invalid"),
    ("ledger_id", "foreign-ledger", "ledger_scope_mismatch"),
    ("epoch", "foreign-epoch", "ledger_scope_mismatch"),
    ("seq", "02", "head_invalid"),
    ("seq", "2", "head_bad_signature"),
    ("record_hash", "a" * 64, "head_bad_signature"),
    ("key_id", "unknown-key", "head_unknown_key"),
    ("signature", "_" * 88, "head_invalid_signature_encoding"),
    ("signature", b64(b"\0" * 64), "head_bad_signature"),
    ("public_key", b64(b"\0" * 32), "head_invalid"),
])
def test_head_tampering(instance, field, value, reason):
    settings, authority = instance
    head = authority.head(authority.record("hide"))
    head[field] = value
    authority.head_path.write_bytes(wire(head))
    with pytest.raises(RestoreError, match=reason):
        read_head(settings)


def test_wrong_key_and_noncanonical_base64(instance):
    settings, authority = instance
    path = authority.publish([authority.record("hide")])
    wrong_key = Ed25519PrivateKey.generate().public_key().public_bytes_raw()
    config = replace(settings.restore, keys={"synthetic-key": wrong_key})
    with pytest.raises(RestoreError, match="head_bad_signature"):
        restore.verify(replace(settings, restore=config), path)
    head = read_head(settings)
    # For a 64-byte signature the final data character has four unused bits.
    alternatives = {"A": "B", "Q": "R", "g": "h", "w": "x"}
    head["signature"] = head["signature"][:-3] + alternatives[head["signature"][-3]] + "=="
    authority.head_path.write_bytes(wire(head))
    with pytest.raises(RestoreError, match="head_invalid_signature_encoding"):
        read_head(settings)


@pytest.mark.parametrize("shape", ["reordered", "gap", "truncated", "extra_tail", "missing",
                                  "head_mismatch", "replacement_extra", "duplicate_operation"])
def test_bad_chain_shape(instance, shape):
    settings, authority = instance
    a = authority.record("hide")
    b = authority.record("supersede", previous=a)
    c = authority.record("privacy_delete", previous=b)
    records = [a, b, c]
    bundle = authority.publish(records)
    head = read_head(settings)
    if shape == "reordered":
        records = [b, a, c]
    elif shape == "gap":
        records = [a, c]
    elif shape == "truncated":
        records = [a, b]
    elif shape == "extra_tail":
        records.append(authority.record("hide", event="extra", previous=c))
    elif shape == "missing":
        del a["operation_id"]
    elif shape == "head_mismatch":
        head = authority.head(b)
    elif shape == "replacement_extra":
        b["replacement"]["raw_id"] = 99
    elif shape == "duplicate_operation":
        b = authority.record("supersede", previous=a, operation_id=a["operation_id"])
        bundle = authority.publish([a, b])
        with pytest.raises(RestoreError, match="operation_conflict"):
            restore.verify(settings, bundle)
        return
    bundle.write_bytes(wire({"records": records, "signed_head": head}))
    with pytest.raises(RestoreError):
        restore.verify(settings, bundle)


def test_external_head_path_and_default_disabled(instance):
    settings, authority = instance
    authority.publish([])
    for folder in (settings.database.parent, *(settings.database.parent.parent / name
                                             for name in ("backups", "secrets"))):
        folder.mkdir(exist_ok=True)
        inside = folder / "signed.json"
        inside.write_bytes(authority.head_path.read_bytes())
        config = replace(settings.restore, signed_head=inside)
        with pytest.raises(RestoreError, match="head_path_not_external"):
            read_head(replace(settings, restore=config))
    authority.head_path.unlink()
    unmanaged = replace(settings, restore=None)
    assert restore.status(unmanaged) == {"status": "disabled"}
    restore.require_ready(unmanaged)
    with pytest.raises(RestoreError, match="head_missing"):
        restore.require_ready(settings)


def test_frozen_schema_bytes_and_idempotent_v10_upgrade(tmp_path):
    for index, expected in enumerate(FROZEN_SCHEMAS, 1):
        name = "schema.sql" if index == 1 else f"schema_v{index}.sql"
        sql = (SCHEMAS / name).read_bytes().replace(b"\r\n", b"\n")
        assert sha256(sql).hexdigest() == expected
    path = tmp_path / "v10.db"
    versioned(path, 10)
    archive = raw_archive(Settings(path))
    insert(archive)
    with Store(path) as store:
        assert store.conn.execute("PRAGMA user_version").fetchone()[0] == 12
        assert store.conn.execute("SELECT text FROM lifecycle_active_raw_events").fetchone()[0] == CANARY
        assert store.conn.execute("SELECT count(*) FROM sqlite_master WHERE name LIKE 'raw_block_restored_%'").fetchone()[0] == 2
    before = path.read_bytes()
    with Store(path):
        pass
    assert before == path.read_bytes()


def test_v11_migration_rolls_back_tables_views_and_version(tmp_path, monkeypatch):
    path = tmp_path / "v10.db"
    versioned(path, 10)
    from serein.core import store as store_module

    def failed(_conn):
        raise sqlite3.OperationalError("synthetic schema installation failure")

    before = path.read_bytes()
    with monkeypatch.context() as scoped:
        scoped.setattr(store_module, "ensure_tombstone_trigger", failed)
        with pytest.raises(sqlite3.OperationalError, match="synthetic"):
            Store(path)
    assert before == path.read_bytes()
    settings = Settings(path)
    assert read_rows_from_db(settings, "PRAGMA user_version") == [(10,)]
    assert not read_rows_from_db(settings, "SELECT name FROM sqlite_master WHERE name LIKE 'source_restore_%'")
    with Store(path):
        pass
    assert read_rows_from_db(settings, "PRAGMA user_version") == [(12,)]


def test_late_raw_creation_uses_persisted_guard(instance, tmp_path):
    settings, authority = instance
    database = settings.database.parent / "deferred.db"
    settings = replace(settings, database=database)
    with Store(database) as store:
        assert store.conn.execute("PRAGMA user_version").fetchone()[0] == 12
    bundle = authority.publish([authority.record("privacy_delete")])
    assert replay(settings, bundle)["records_applied"] == 1
    archive = raw_archive(settings)
    assert insert(archive)["status"] == "tombstoned"
    assert read_rows_from_db(settings, "SELECT count(*) FROM raw_events") == [(0,)]
    assert read_rows_from_db(settings, "SELECT count(*) FROM source_restore_guards") == [(1,)]


def test_replay_hides_and_supersedes_before_erasing_exact_identity(instance):
    settings, authority = instance
    archive = raw_archive(settings)
    # The same event ID exists in an unrelated source and has the smaller local ID.
    insert(archive, source=OTHER, text="Unrelated original")
    raw_id = insert(archive)["id"]
    insert(archive, "replacement", source=OTHER, text="Replacement original")
    with Store(settings.database) as store:
        store.create("doc-target", "scene", "Scene", CANARY)
        store.create("doc-other", "scene", "Other scene", "Unrelated scene",
                     metadata={"source": OTHER, "source_event_id": EVENT, "raw_id": raw_id})
        source = store.add_source(encode([SOURCE, "session", EVENT]), CANARY)
        store.bind("doc-target", source)
    a = authority.record("hide")
    b = authority.record("supersede", previous=a)
    c = authority.record("privacy_delete", previous=b)
    before = settings.database.read_bytes()
    bundle = authority.publish([a])
    assert restore.verify(settings, bundle)["pending"] == 1
    assert settings.database.read_bytes() == before
    assert replay(settings, bundle)["records_applied"] == 1
    assert read_rows_from_db(settings, "SELECT text FROM lifecycle_raw_audit WHERE source=? AND lifecycle='hidden'",
                             (SOURCE,)) == [(CANARY,)]
    with Store(settings.database, read_only=True) as store:
        assert document_lifecycle(store.conn, "doc-target") == "hidden"
        assert document_lifecycle(store.conn, "doc-other") == "active"
    assert replay(settings, authority.publish([b]))["records_applied"] == 1
    assert read_rows_from_db(settings, "SELECT replacement_source,replacement_source_event_id FROM source_restore_guards") == [
        (OTHER, "replacement")]
    bundle = authority.publish([a, b, c])
    assert replay(settings, bundle)["startup"]["status"] == "ready"
    after = settings.database.read_bytes()
    assert replay(settings, bundle)["records_applied"] == 0
    assert after == settings.database.read_bytes()
    assert read_rows_from_db(settings, "SELECT text FROM raw_events ORDER BY id") == [
        ("Unrelated original",), ("Replacement original",)]
    assert not read_rows_from_db(settings, "SELECT rowid FROM raw_events_fts WHERE raw_events_fts MATCH 'c1astoragecanary'")
    assert CANARY.encode() not in after
    d = authority.record("hide", previous=c)
    assert replay(settings, authority.publish([d]))["records_applied"] == 1
    assert read_rows_from_db(settings, "SELECT lifecycle,tombstone_id,seq FROM source_restore_guards") == [
        ("tombstoned", c["tombstone_id"], 4)]
    assert CANARY not in json.dumps(restore.status(settings))


def test_privacy_without_raw_cleans_stable_dependencies(instance):
    settings, authority = instance
    with Store(settings.database) as store:
        store.create("projected", "scene", "Scene", CANARY)
        source = store.add_source(encode([SOURCE, "only-in-provenance", EVENT]), CANARY)
        store.bind("projected", source)
    result = replay(settings, authority.publish([authority.record("privacy_delete")]))
    assert result["startup"]["status"] == "ready"
    assert CANARY.encode() not in settings.database.read_bytes()
    assert insert(raw_archive(settings))["status"] == "tombstoned"


def test_interrupted_record_rolls_back_guard_cleanup_receipt_and_cursor(instance, monkeypatch):
    settings, authority = instance
    insert(raw_archive(settings))
    a = authority.record("hide")
    b = authority.record("privacy_delete", previous=a)
    bundle = authority.publish([a, b])
    original = restore._put_cursor

    def interrupt(conn, config, seq, record_hash, *, last):
        if seq == 2:
            raise InterruptedError("synthetic interruption")
        original(conn, config, seq, record_hash, last=last)

    with monkeypatch.context() as scoped:
        scoped.setattr(restore, "_put_cursor", interrupt)
        with pytest.raises((InterruptedError, RestoreError), match="interruption|database_unavailable"):
            replay(settings, bundle)
    assert read_rows_from_db(settings, "SELECT applied_seq,state FROM source_restore_cursor") == [(1, "recovering")]
    assert read_rows_from_db(settings, "SELECT seq FROM source_restore_receipts") == [(1,)]
    assert read_rows_from_db(settings, "SELECT seq,lifecycle FROM source_restore_guards") == [(1, "hidden")]
    assert read_rows_from_db(settings, "SELECT text FROM raw_events") == [(CANARY,)]
    assert restore.status(settings)["reason"] == "cursor_behind_head"
    assert replay(settings, bundle)["records_applied"] == 1
    assert restore.status(settings)["status"] == "ready"


def test_operation_conflict_signed_fork_and_old_legal_head(instance):
    settings, authority = instance
    a = authority.record("hide")
    old_head = authority.head(a)
    replay(settings, authority.publish([a], head=old_head))
    conflicting = authority.record("privacy_delete", previous=a, operation_id=a["operation_id"])
    bundle = authority.publish([conflicting])
    before = settings.database.read_bytes()
    with pytest.raises(RestoreError, match="operation_conflict"):
        replay(settings, bundle)
    assert settings.database.read_bytes() == before
    assert restore.status(settings)["reason"] == "cursor_behind_head"
    fork = authority.record("hide", event="another-identity")
    bundle = authority.publish([fork])
    with pytest.raises(RestoreError, match="ledger_fork"):
        replay(settings, bundle)
    assert restore.status(settings)["reason"] == "ledger_fork"
    b = authority.record("privacy_delete", previous=a)
    replay(settings, authority.publish([b]))
    authority.head_path.write_bytes(wire(old_head))
    with pytest.raises(RestoreError, match="head_behind_cursor"):
        restore.require_ready(settings)


def v4_projection(source):
    event = {"source_event_id": EVENT, "conversation_id": "conv_" + "2" * 32,
             "seq": 1, "turn_id": "turn_" + "3" * 32, "role": "user",
             "created_at": "2026-01-02T03:04:05.001002+00:00", "text": CANARY, "projection_version": 1}
    event["projection_digest"] = sha256(wire(event)).hexdigest()
    return {"source": source, "session_id": event["conversation_id"], "client": "cheng-lichuan-gateway-v4",
            "events": [event]}


@pytest.mark.parametrize("action,state", [("hide", "held"), ("supersede", "held"), ("privacy_delete", "tombstoned")])
def test_all_raw_ingest_paths_respect_stable_guard(instance, tmp_path, action, state):
    settings, authority = instance
    archive = raw_archive(settings)
    if action == "supersede":
        insert(archive, "replacement", source=OTHER, text="Available synthetic replacement")
    replay(settings, authority.publish([authority.record(action)]))
    assert insert(archive)["status"] == state
    payload = v4_projection(SOURCE)
    strict = strict_ingest(archive, payload, [f"serein:raw_ingest:{SOURCE}:{EVENT}"])
    assert strict[1]["items"][0]["status"] == state

    legacy_path = tmp_path / "legacy.db"
    legacy = raw_archive(Settings(legacy_path))
    insert(legacy)
    insert(legacy, source=OTHER, text="Legacy unrelated")
    rows = list(read_rows(legacy_path))
    fingerprint = sha256(b"".join(wire(row) for row in rows)).hexdigest()
    import_result = import_originals(settings.database, {
        "path": str(legacy_path), "fingerprint": fingerprint, "summary": {"messages": len(rows)},
    })
    assert import_result["inserted"] == 1
    assert len(import_result["held"]) == 1
    with closing(sqlite3.connect(settings.database)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="source_restore_guarded"):
            conn.execute("INSERT OR IGNORE INTO raw_events "
                         "(source,source_event_id,event_hash,role,text,created_at,ingested_at) "
                         "VALUES (?,?,'bad','user',?,'time','time')", (SOURCE, EVENT, CANARY))
        with pytest.raises(sqlite3.IntegrityError, match="source_restore_guarded"):
            conn.execute("UPDATE raw_events SET source=? WHERE source=?", (SOURCE, OTHER))
    assert read_rows_from_db(settings, "SELECT source,source_event_id FROM raw_events WHERE source_event_id=?",
                             (EVENT,)) == [(OTHER, EVENT)]
    if action == "supersede":
        assert read_rows_from_db(settings, "SELECT source FROM lifecycle_active_raw_events WHERE source_event_id='replacement'") == [(OTHER,)]


def test_startup_covers_lineage_scope_index_and_schema_integrity(instance):
    settings, authority = instance
    bundle = authority.publish([])
    assert restore.status(settings)["reason"] == "cursor_missing"
    assert replay(settings, bundle)["startup"]["status"] == "ready"
    restore.require_ready(settings)
    for changes, reason in (({"lineage": "other-lineage"}, "lineage_mismatch"),
                            ({"epoch": "other-epoch"}, "ledger_scope_mismatch")):
        config = replace(settings.restore, **changes)
        with pytest.raises(RestoreError, match=reason):
            restore.require_ready(replace(settings, restore=config))
    with pytest.raises(RestoreError, match="unverified_derived_storage"):
        restore.require_ready(replace(settings, index=settings.database.parent / "old-index.db"))
    dormant = settings.database.parent / "model-indexes"
    dormant.mkdir()
    assert restore.status(settings)["reason"] == "unverified_derived_storage"
    dormant.rmdir()
    with Store(settings.database) as store:
        store.conn.execute("DROP TRIGGER raw_block_restored_insert")
    assert restore.status(settings)["reason"] == "raw_guard_missing"


def test_offline_confirmation_exclusive_service_and_sqlite_locks(instance):
    settings, authority = instance
    empty = authority.publish([])
    replay(settings, empty)
    with pytest.raises(RestoreError, match="confirm_services_stopped"):
        restore.apply(settings, empty, confirmation="")
    with restore.business_session(settings):
        with pytest.raises(RestoreError, match="maintenance_lock_unavailable"):
            replay(settings, empty)
    with closing(sqlite3.connect(settings.database)) as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(RestoreError, match="database_busy"):
            replay(settings, empty)
    assert restore.status(settings)["status"] == "ready"


def test_gate_runs_before_business_routes_or_workers(instance, monkeypatch):
    from serein import lifecycle
    from serein.api import http
    from serein.application import Application

    settings, authority = instance
    empty = authority.publish([])
    before = settings.database.read_bytes()

    def unexpected(*args, **kwargs):
        pytest.fail("business startup ran before the restore gate")

    @asynccontextmanager
    async def workers(_app):
        unexpected()
        yield

    async def start_jobs():
        async with lifecycle.lifespan(SimpleNamespace(settings=settings)):
            unexpected()

    monkeypatch.setattr(http, "FastAPI", unexpected)
    monkeypatch.setattr(lifecycle, "_running_jobs", workers)
    with pytest.raises(RestoreError, match="cursor_missing"):
        http.create_app(settings, token="synthetic", live=True)
    with pytest.raises(RestoreError, match="cursor_missing"):
        Application(settings)
    with pytest.raises(RestoreError, match="cursor_missing"):
        asyncio.run(start_jobs())
    assert settings.database.read_bytes() == before
    replay(settings, empty)
    assert Application(settings).settings == settings


def test_cli_replay_dry_run_and_status_are_sanitized(instance, tmp_path, monkeypatch, capsys, caplog):
    from serein.cli import main

    settings, authority = instance
    insert(raw_archive(settings))
    path = tmp_path / "configuration" / "config.toml"
    path.parent.mkdir()
    config = settings.restore
    path.write_text(f"""
[storage]
database = {json.dumps(settings.database.as_posix())}
[restore]
enabled = true
lineage = "{config.lineage}"
ledger_id = "{config.ledger_id}"
epoch = "{config.epoch}"
signed_head = {json.dumps(config.signed_head.as_posix())}
[restore.keys]
synthetic-key = "{b64(config.keys['synthetic-key'])}"
""", encoding="utf-8")
    assert load_settings(path).restore == config
    bundle = authority.publish([authority.record("privacy_delete")])
    for command, tail, expected in (
        ("status", [], "blocked"), ("verify", [str(bundle)], "verified"),
        ("resume", [str(bundle), "--confirm", STOPPED], "applied"), ("status", [], "ready"),
    ):
        monkeypatch.setattr(sys, "argv", ["serein", "--config", str(path), "lifecycle-restore", command, *tail])
        main()
        captured = capsys.readouterr()
        assert json.loads(captured.out)["status"] == expected
        assert CANARY not in captured.out + captured.err + caplog.text
    assert CANARY.encode() not in bundle.read_bytes()
    assert CANARY not in str(read_rows_from_db(settings, "SELECT * FROM source_restore_receipts"))


def test_fresh_initialize_twice(instance):
    settings, _ = instance
    unmanaged = replace(settings, restore=None)
    before = read_rows_from_db(settings, "SELECT name,sql FROM sqlite_master ORDER BY name")
    assert initialize(unmanaged)["schema"] == 12
    assert read_rows_from_db(settings, "SELECT name,sql FROM sqlite_master ORDER BY name") == before


def test_a_backup_known_to_retain_the_original_blocks_record_atomically(instance):
    settings, authority = instance
    insert(raw_archive(settings))
    with Store(settings.database) as store:
        store.save_import_record("synthetic", "shared-export", CANARY.encode())
    bundle = authority.publish([authority.record("privacy_delete")])
    before = settings.database.read_bytes()
    with pytest.raises(RestoreError, match="main_store_cleanup_blocked"):
        replay(settings, bundle)
    assert before == settings.database.read_bytes()
    assert restore.status(settings)["reason"] == "cursor_missing"


def test_http_assembly_and_lifespan_remain_closed_until_admitted(instance, monkeypatch):
    from fastapi.testclient import TestClient
    from serein.api import http, mcp

    settings, authority = instance
    path = authority.publish([])
    replay(settings, path)
    starts = []

    @asynccontextmanager
    async def session():
        starts.append("mcp_started")
        yield

    # Real FastAPI routes and OAuth initialization, with an in-memory MCP transport
    # stand-in so this test specifically exercises admission order and locking.
    monkeypatch.setattr(mcp, "create_server", lambda *args, **kwargs: SimpleNamespace(
        streamable_http_app=lambda: None, session_manager=SimpleNamespace(run=session)))
    with restore.business_session(settings):
        with pytest.raises(RestoreError, match="maintenance_lock_unavailable"):
            http.create_app(settings, token="synthetic", live=True)
    app = http.create_app(settings, token="synthetic", live=True)
    assert not starts
    assert TestClient(app).get("/live").status_code == 503
    authority.publish([authority.record("hide")])
    before = settings.database.read_bytes()
    with pytest.raises(RestoreError, match="cursor_behind_head"):
        with TestClient(app):
            pytest.fail("stale application started")
    assert before == settings.database.read_bytes() and not starts
    path = authority.publish([])
    with TestClient(app) as client:
        assert client.get("/live").status_code == 200
        with pytest.raises(RestoreError, match="maintenance_lock_unavailable"):
            replay(settings, path)
    assert starts == ["mcp_started"]


def test_read_only_check_never_creates_wal_sidecars(instance):
    settings, authority = instance
    path = authority.publish([])
    replay(settings, path)
    with closing(sqlite3.connect(settings.database)) as conn:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    before = {p.name for p in settings.database.parent.iterdir()}
    assert "main.db-wal" not in before
    assert restore.status(settings)["status"] == "ready"
    assert restore.verify(settings, path)["pending"] == 0
    assert replay(settings, path)["startup"]["status"] == "ready"
    assert {p.name for p in settings.database.parent.iterdir()} == before
