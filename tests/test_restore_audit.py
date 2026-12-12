"""Audit regressions with temporary archives and independently signed fixtures."""

from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import importlib.util
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tarfile
import time
import tracemalloc

import pytest

from serein import restore, restore_manifest
from serein.bootstrap import initialize
from serein.compat.raw_archive import raw_archive
from serein.config import Settings, load_settings
from serein.core.store import Store
from serein.extensions.pipeline import initialize as initialize_pipeline
from serein.restore_manifest import RestoreError, read_head
from serein.source_lifecycle import record, tombstone_id

from test_lifecycle_restore import (
    EVENT, OTHER, ROOT, SOURCE, STOPPED, instance, insert, read_rows_from_db, replay, versioned, wire,
)


SHORT = "shortcanary"
DERIVED = b"synthetic-pipeline-descendant-marker"


def pipeline_data(settings, raw_id, batch="synthetic-producer"):
    initialize_pipeline(settings.database)
    payload = wire({"payload": DERIVED.decode("ascii")}).decode("ascii")
    with Store(settings.database) as store, store.transaction(immediate=True):
        conn = store.conn
        conn.execute("INSERT INTO pipeline_batches VALUES (?,'fixture',?,'done',?)", (batch, payload, payload))
        job = "opaque-job-" + batch
        conn.execute("INSERT INTO pipeline_jobs VALUES (?,?,'curator',?,?)", (job, batch, payload, payload))
        conn.execute("INSERT INTO pipeline_attempts(job_id,attempt,created_at,output_text,error) "
                     "VALUES (?,1,'fixture',?,'')", (job, DERIVED.decode("ascii")))
        conn.execute("INSERT INTO pipeline_routes VALUES (?,'{}')", (raw_id,))
        conn.execute("INSERT INTO pipeline_route_provenance VALUES (?,?,'{}')", (raw_id, batch))
    return batch, job


def body_free(data):
    # A failed assertion must still keep test prose out of the report.
    if SHORT.encode() in data or DERIVED in data:
        pytest.fail("target content remained in the restored storage", pytrace=False)


def scan_live_and_backup(settings, tmp_path):
    for path in settings.database.parent.glob(settings.database.name + "*"):
        if path.is_file():
            body_free(path.read_bytes())
    assert not read_rows_from_db(
        settings, "SELECT rowid FROM raw_events_fts WHERE raw_events_fts MATCH 'shortcanary'")
    module_path = ROOT / "scripts/runtime_backup.py"
    spec = importlib.util.spec_from_file_location("synthetic_backup", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    archive = module.snapshot(tmp_path)
    assert archive is not None
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar.getmembers():
            if member.isfile():
                with tar.extractfile(member) as item:
                    body_free(item.read())


def online_request(action, raw_id, replacement_id=None):
    data = {"action": action, "operation_id": "audit-" + action, "source": SOURCE,
            "source_event_id": EVENT, "raw_id": raw_id}
    if action == "supersede":
        data.update(replacement_source_event_id="replacement", replacement_raw_id=replacement_id)
    return data


@pytest.mark.parametrize("first", ["hide", "supersede"])
@pytest.mark.parametrize("entry", ["replay", "online"])
def test_pipeline_closure_survives_restart_and_privacy_delete(instance, tmp_path, first, entry):
    settings, authority = instance
    deploy = tmp_path/"deploy"
    settings = replace(settings, database=deploy/"runtime"/"serein.db", source_lifecycle=True)
    initialize(replace(settings, restore=None))
    archive = raw_archive(settings)
    target = insert(archive, text=SHORT)["id"]
    replacement_id = insert(archive, "replacement", text="retained replacement")["id"]
    insert(archive, "replacement", source=OTHER, text="retained external replacement")
    pipeline_data(settings, target)
    env = child_environment()
    profile = managed_profile(settings, tmp_path)
    if entry == "online":
        first_request = online_request(first, target, replacement_id)
        code = """
import json, sys
from serein.config import load_settings
from serein.source_lifecycle import record
record(load_settings(sys.argv[1]), json.loads(sys.stdin.buffer.read()))
"""
        subprocess.run([sys.executable, "-B", "-c", code, str(profile)], input=wire(first_request),
                       check=True, capture_output=True, cwd=ROOT, env=env, timeout=30)
        record(load_settings(profile), online_request("privacy_delete", target))
    else:
        a = authority.record(first)
        first_bundle = authority.publish([a])
        subprocess.run([sys.executable, "-B", "-m", "serein", "--config", str(profile),
                        "lifecycle-restore", "apply", str(first_bundle), "--confirm", STOPPED],
                       check=True, capture_output=True, cwd=ROOT, env=env, timeout=30)
        settings = load_settings(profile)
        b = authority.record("privacy_delete", previous=a)
        bundle = authority.publish([b])
        assert replay(settings, bundle)["records_applied"] == 1
        checksum = sha256(settings.database.read_bytes()).digest()
        assert replay(settings, bundle)["records_applied"] == 0
        assert sha256(settings.database.read_bytes()).digest() == checksum
    scan_live_and_backup(settings, deploy)


def add_legacy_tombstone(conn, raw_id, event=EVENT):
    conn.execute("INSERT INTO source_lifecycle_sources VALUES (?,?,?,'tombstoned',NULL,NULL,?,'fixture')",
                 (raw_id, SOURCE, event, tombstone_id(SOURCE, event)))


def test_unknown_legacy_pipeline_history_refuses_delete(instance):
    settings, authority = instance
    archive = raw_archive(settings)
    target = insert(archive, text=SHORT)["id"]
    batch, _ = pipeline_data(settings, target)
    with Store(settings.database) as store:
        conn = store.conn
        conn.execute("INSERT INTO source_lifecycle_sources VALUES (?,?,?,'hidden',NULL,NULL,NULL,'fixture')",
                     (target, SOURCE, EVENT))
        conn.execute("DELETE FROM pipeline_route_provenance WHERE raw_id=?", (target,))
        conn.execute("DELETE FROM pipeline_routes WHERE raw_id=?", (target,))
        conn.execute("UPDATE pipeline_batches SET status='superseded_source_lifecycle' WHERE id=?", (batch,))
    bundle = authority.publish([authority.record("privacy_delete")])
    before = sha256(settings.database.read_bytes()).digest()
    with pytest.raises(RestoreError, match="pipeline_dependencies_unproven"):
        replay(settings, bundle)
    assert sha256(settings.database.read_bytes()).digest() == before
    assert not read_rows_from_db(settings, "SELECT seq FROM source_restore_receipts")
    assert not read_rows_from_db(settings, "SELECT applied_seq FROM source_restore_cursor")


def test_unproved_historical_online_privacy_receipt_is_not_reaffirmed(instance):
    from serein.core.store import digest, encode
    from serein.source_lifecycle import DOMAIN, LifecycleError

    settings, _ = instance
    settings = replace(settings, source_lifecycle=True)
    target = insert(raw_archive(settings), text=SHORT)["id"]
    pipeline_data(settings, target)
    request = online_request("privacy_delete", target)
    separator = chr(0)
    key = digest(separator.join((DOMAIN, "operation", encode([SOURCE, request["operation_id"]]))))
    fingerprint = digest(separator.join((DOMAIN, "request", encode(request))))
    with Store(settings.database) as store:
        conn = store.conn
        add_legacy_tombstone(conn, target)
        conn.execute("DELETE FROM pipeline_routes")
        conn.execute("DELETE FROM pipeline_route_provenance")
        conn.execute("DELETE FROM raw_events WHERE id=?", (target,))
        conn.execute("INSERT INTO source_lifecycle_operations VALUES (?,?,?,?,'{}','fixture')",
                     (key, fingerprint, "privacy_delete", target))
    before = sha256(settings.database.read_bytes()).digest()
    with pytest.raises(LifecycleError, match="pipeline_dependencies_unproven"):
        record(settings, request)
    assert sha256(settings.database.read_bytes()).digest() == before


@pytest.mark.parametrize("folder", ["config", "routing", "logs", "windows-device-alias"])
def test_opened_head_stays_outside_managed_paths(instance, tmp_path, folder):
    if folder == "windows-device-alias" and os.name != "nt":
        pytest.skip("Windows device namespace")
    settings, authority = instance
    authority.publish([])
    inside = tmp_path / folder / "head.json"
    inside.parent.mkdir()
    inside.write_bytes(authority.head_path.read_bytes())
    if folder == "config":
        settings = replace(settings, config_file=inside.with_name("config.toml"))
    elif folder == "routing":
        settings = replace(settings, recall={"routing_file": str(inside.with_name("routes.json"))})
    elif folder == "windows-device-alias":
        inside = settings.database.parent / "head.json"
        inside.write_bytes(authority.head_path.read_bytes())
        inside = Path("\\\\?\\" + str(inside))
    with pytest.raises(RestoreError, match="head_path"):
        read_head(replace(settings, restore=replace(settings.restore, signed_head=inside)))


def test_head_path_is_checked_on_the_open_handle(instance, monkeypatch):
    settings, authority = instance
    authority.publish([])
    inside = settings.database.parent / "head.json"
    inside.write_bytes(authority.head_path.read_bytes())

    def replaced_path(_name):
        return os.open(inside, os.O_RDONLY | getattr(os, "O_BINARY", 0))

    # Simulate replacement at open without requiring symlink privileges on Windows.
    monkeypatch.setattr(restore_manifest, "_open_descriptor", replaced_path, raising=False)
    with pytest.raises(RestoreError, match="head_path"):
        read_head(settings)


def test_head_rejects_linked_managed_directory(instance, tmp_path):
    settings, authority = instance
    authority.publish([])
    inside = settings.database.parent / "head.json"
    inside.write_bytes(authority.head_path.read_bytes())
    alias = tmp_path / "linked"
    try:
        alias.symlink_to(inside.parent, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            pytest.skip("directory links unavailable")
        cmd = ["cmd.exe", "/d", "/c", "mklink", "/J", str(alias), str(inside.parent)]
        made = subprocess.run(cmd, capture_output=True)
        if made.returncode:
            pytest.skip("directory links and junctions unavailable")
    with pytest.raises(RestoreError, match="head_path"):
        read_head(replace(settings, restore=replace(settings.restore, signed_head=alias / inside.name)))


def sidecars(settings):
    return tuple(Path(str(settings.database) + suffix) for suffix in ("-wal", "-shm"))


def wal_with_commit(settings):
    # Closing the OS handles without SQLite cleanup retains real committed frames.
    script = """
import os, sqlite3, sys
conn = sqlite3.connect(sys.argv[1])
assert conn.execute('PRAGMA journal_mode=WAL').fetchone()[0] == 'wal'
conn.execute('CREATE TABLE audit_wal_marker (value INTEGER)')
conn.execute('INSERT INTO audit_wal_marker VALUES (42)')
conn.commit()
os._exit(0)
"""
    subprocess.run([sys.executable, "-B", "-c", script, str(settings.database)], check=True, capture_output=True)
    assert all(path.stat().st_size > 0 for path in sidecars(settings))


@pytest.mark.parametrize("mode", ["delete", "clean-wal", "committed-wal"])
def test_status_apply_ready_and_data_preserved(instance, mode):
    settings, authority = instance
    path = authority.publish([authority.record("privacy_delete")])
    if mode == "clean-wal":
        with closing(sqlite3.connect(settings.database)) as conn:
            assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    elif mode == "committed-wal":
        wal_with_commit(settings)
    before = {p.name for p in settings.database.parent.iterdir()}
    assert restore.status(settings)["reason"] == "cursor_missing"
    assert restore.verify(settings, path)["pending"] == 1
    assert before == {p.name for p in settings.database.parent.iterdir()}
    assert replay(settings, path)["startup"]["status"] == "ready"
    assert restore.status(settings)["status"] == "ready"
    if mode == "committed-wal":
        assert read_rows_from_db(settings, "SELECT * FROM audit_wal_marker") == [(42,)]


@pytest.mark.parametrize("damage", ["wal-missing", "shm-missing", "wal-short", "shm-short",
                                    "wal-frame", "shm-header", "shm-mapping", "shm-hash"])
def test_damaged_sidecars_are_refused_before_database_writes(instance, damage):
    settings, authority = instance
    path = authority.publish([authority.record("privacy_delete")])
    wal_with_commit(settings)
    wal, shm = sidecars(settings)
    if damage == "wal-missing":
        wal.unlink()
    elif damage == "shm-missing":
        shm.unlink()
    elif damage == "wal-short":
        wal.write_bytes(wal.read_bytes()[:-1])
    elif damage == "shm-short":
        shm.write_bytes(shm.read_bytes()[:-1])
    else:
        target, offset = {"wal-frame": (wal, 80), "shm-header": (shm, 18),
                          "shm-mapping": (shm, 136), "shm-hash": (shm, 16384 + 383 * 2)}[damage]
        data = bytearray(target.read_bytes())
        data[offset] ^= 1
        target.write_bytes(data)

    def snapshot():
        return {p.name: sha256(p.read_bytes()).digest() for p in settings.database.parent.iterdir()
                 if p.is_file()}

    before = snapshot()
    assert restore.status(settings)["reason"] == "wal_sidecar_invalid"
    with pytest.raises(RestoreError, match="wal_sidecar_invalid"):
        restore.verify(settings, path)
    with pytest.raises(RestoreError, match="wal_sidecar_invalid"):
        replay(settings, path)
    assert snapshot() == before


def test_stable_identity_precedes_legacy_numeric_fallback(instance):
    settings, authority = instance
    target = insert(raw_archive(settings))["id"]
    cases = {
        "stable-target": {"source": SOURCE, "source_event_id": EVENT, "raw_id": target+10},
        "source-conflict": {"source": OTHER, "raw_id": target},
        "event-conflict": {"source_event_id": "unrelated", "raw_id": target},
        "opaque": {"unrecognized": {"raw_id": target}},
        "inherited-conflict": {"source": OTHER, "nested": {"source": SOURCE, "source_event_id": EVENT}},
    }
    with Store(settings.database) as store:
        for name, meta in cases.items():
            store.create(name, "scene", "Synthetic", "retained fixture " + name, metadata=meta)
        keep = {name: sha256(wire(store.read(name))).digest() for name in cases if name != "stable-target"}
    replay(settings, authority.publish([authority.record("privacy_delete")]))
    with Store(settings.database, read_only=True) as store:
        assert not store.conn.execute("SELECT 1 FROM revisions WHERE document_id='stable-target'").fetchone()
        for name, expected in keep.items():
            assert sha256(wire(store.read(name))).digest() == expected


@pytest.mark.parametrize("restore_section", [
    "\n[restore]\nenable = true\n", "\n[restore]\n", '\n[restore]\nenabled = "false"\n',
    "\n[restore]\nenabled = false\nunknown = true\n", "\n[restore]\nenabled = true\n",
    "\n[restore]\nenabled = false\nlineage = 3\n",
])
def test_restore_config_never_silently_disables(tmp_path, restore_section):
    path = tmp_path / "config.toml"
    path.write_text('[storage]\ndatabase = "main.db"\n' + restore_section, encoding="utf-8")
    with pytest.raises(ValueError, match="restore_config_invalid"):
        load_settings(path)
    path.write_text('[storage]\ndatabase = "main.db"\n', encoding="utf-8")
    assert load_settings(path).restore is None


def test_legacy_tombstones_reject_updates_atomically(instance):
    settings, _ = instance
    archive = raw_archive(settings)
    original = insert(archive, source=OTHER)["id"]
    other = insert(archive, "unrelated", source=OTHER, text="untouched")["id"]
    with Store(settings.database) as store:
        conn = store.conn
        add_legacy_tombstone(conn, 9999)
        with pytest.raises(sqlite3.IntegrityError, match="source_tombstoned"):
            conn.execute("UPDATE raw_events SET source=? WHERE id=?", (SOURCE, original))
        with pytest.raises(sqlite3.IntegrityError, match="source_tombstoned"):
            conn.execute("UPDATE raw_events SET text='changed',source=? WHERE id IN (?,?)", (SOURCE, original, other))
    assert read_rows_from_db(settings, "SELECT COUNT(*) FROM raw_events WHERE source=?", (OTHER,)) == [(2,)]


@pytest.mark.parametrize("case", ["missing", "hidden", "superseded", "tombstoned",
                                 "rebind", "direct-cycle", "multi-cycle"])
def test_illegal_supersede_plan_is_rejected_before_first_record(instance, case):
    settings, authority = instance
    archive = raw_archive(settings)
    insert(archive)
    if case != "missing":
        insert(archive, "replacement", source=OTHER, text="first")
    insert(archive, "second", source=OTHER, text="second")
    a = authority.record("hide", event="unrelated")
    if case in {"hidden", "superseded", "tombstoned"}:
        action = {"hidden": "hide", "superseded": "supersede", "tombstoned": "privacy_delete"}[case]
        a = authority.record(action, event="replacement", source=OTHER)
        if case == "superseded":
            a = with_replacement(a, OTHER, "second")
    b = authority.record("supersede", previous=a)
    records = [a, b]
    if case == "rebind":
        records.append(with_replacement(authority.record("supersede", previous=b), OTHER, "second"))
    elif case == "direct-cycle":
        records.append(with_replacement(authority.record("supersede", event="replacement", source=OTHER,
                                                        previous=b), SOURCE, EVENT))
    elif case == "multi-cycle":
        middle = with_replacement(authority.record("supersede", event="replacement", source=OTHER,
                                                    previous=b), OTHER, "second")
        records.extend([middle, with_replacement(authority.record("supersede", event="second", source=OTHER,
                                                                 previous=middle), SOURCE, EVENT)])
    bundle = authority.publish(records)
    before = sha256(settings.database.read_bytes()).digest()
    with pytest.raises(RestoreError, match="replacement_"):
        replay(settings, bundle)
    assert sha256(settings.database.read_bytes()).digest() == before
    assert not read_rows_from_db(settings, "SELECT seq FROM source_restore_receipts")


def with_replacement(entry, source, event):
    entry = {k: v for k, v in entry.items() if k != "record_hash"}
    entry["replacement"] = {"source": source, "source_event_id": event}
    entry["record_hash"] = sha256(b"serein-lifecycle-restore-v1/record\0" + wire(entry)).hexdigest()
    return entry


def test_bundle_record_limit(instance):
    settings, authority = instance
    records = []
    for i in range(4097):
        records.append(authority.record("hide", event="item-" + str(i), previous=records[-1] if records else None))
    bundle = authority.publish(records)
    with pytest.raises(RestoreError, match="bundle_too_many_records"):
        restore.verify(settings, bundle)


def test_restore_test_module_is_in_release_manifest():
    import json
    files = json.loads((ROOT/"release-files.json").read_text("utf-8"))
    assert "tests/test_lifecycle_restore.py" in files


def test_wal_failure_leaves_committed_data_and_retryable_journal(instance, monkeypatch):
    settings, authority = instance
    wal_with_commit(settings)
    bundle = authority.publish([authority.record("hide")])
    def stop_before_cursor(*args, **kwargs):
        raise RestoreError("synthetic_abort")

    with monkeypatch.context() as scoped:
        scoped.setattr(restore, "_put_cursor", stop_before_cursor)
        with pytest.raises(RestoreError, match="synthetic_abort"):
            replay(settings, bundle)
    assert restore.status(settings)["reason"] == "cursor_missing"
    assert read_rows_from_db(settings, "SELECT value FROM audit_wal_marker") == [(42,)]
    for table in ("source_restore_receipts", "source_restore_guards", "source_lifecycle_pipeline_proofs"):
        assert read_rows_from_db(settings, f"SELECT count(*) FROM {table}") == [(0,)]
    assert replay(settings, bundle)["startup"]["status"] == "ready"


def test_legacy_lineage_backfill_uses_exact_retained_route(instance):
    settings, authority = instance
    target = insert(raw_archive(settings), text=SHORT)["id"]
    pipeline_data(settings, target)
    with Store(settings.database) as store:
        store.conn.execute("INSERT INTO source_lifecycle_sources VALUES (?,?,?,'hidden',NULL,NULL,NULL,'fixture')",
                           (target, SOURCE, EVENT))
    bundle = authority.publish([authority.record("privacy_delete")])
    assert replay(settings, bundle)["startup"]["status"] == "ready"
    body_free(settings.database.read_bytes())


def test_shared_retired_batch_retains_the_other_messages_closure(instance):
    settings, authority = instance
    archive = raw_archive(settings)
    target = insert(archive, text=SHORT)["id"]
    other = insert(archive, "second", text="second original")["id"]
    batch, _ = pipeline_data(settings, target)
    with Store(settings.database) as store:
        store.conn.execute("INSERT INTO pipeline_route_provenance VALUES (?,?,'{}')", (other, batch))
    a = authority.record("hide")
    replay(settings, authority.publish([a]))
    b = authority.record("privacy_delete", event="second", previous=a)
    replay(settings, authority.publish([b]))
    assert read_rows_from_db(settings, "SELECT input_json,result_json FROM pipeline_batches") == [("{}", None)]
    assert read_rows_from_db(settings, "SELECT text FROM raw_events WHERE id=?", (target,)) == [(SHORT,)]


def test_partial_identity_and_raw_missing_can_only_match_supported_positions(instance):
    settings, authority = instance
    archive = raw_archive(settings)
    target = insert(archive)["id"]
    with Store(settings.database) as store:
        store.create("legacy-partial", "scene", "Synthetic", "synthetic dependency",
                     metadata={"source": SOURCE, "raw_id": target})
        store.create("missing-stable", "scene", "Synthetic", "synthetic dependency",
                     metadata={"source": SOURCE, "source_event_id": "absent", "raw_id": target})
        store.create("same-raw-other", "scene", "Synthetic", "retain synthetic",
                     metadata={"source": OTHER, "source_event_id": "absent", "raw_id": target})
        untouched = sha256(wire(store.read("same-raw-other"))).digest()
    a = authority.record("privacy_delete", event="absent")
    replay(settings, authority.publish([a]))
    assert read_rows_from_db(settings, "SELECT document_id FROM revisions ORDER BY document_id") == [
        ("legacy-partial",), ("same-raw-other",)]
    b = authority.record("privacy_delete", previous=a)
    replay(settings, authority.publish([b]))
    with Store(settings.database, read_only=True) as store:
        assert not store.conn.execute("SELECT 1 FROM revisions WHERE document_id='legacy-partial'").fetchone()
        assert sha256(wire(store.read("same-raw-other"))).digest() == untouched


@pytest.mark.parametrize("install", ["fresh", "upgrade", "delayed"])
def test_legacy_tombstone_triggers_cover_all_upsert_shapes(tmp_path, install):
    path = tmp_path/"main.db"
    settings = Settings(path)
    if install == "upgrade":
        versioned(path, 10)
        raw_archive(settings)
    if install == "delayed":
        with Store(path) as store:
            add_legacy_tombstone(store.conn, 987)
        archive = raw_archive(settings)
    else:
        with Store(path):
            pass
        archive = raw_archive(settings)
    existing = insert(archive, event="was-active", text="synthetic active")["id"]
    innocent = insert(archive, source=OTHER, text="synthetic unrelated")["id"]
    with Store(path) as store:
        conn = store.conn
        add_legacy_tombstone(conn, existing, "was-active")
        if install != "delayed":
            add_legacy_tombstone(conn, 987)
        columns = "(id,source,source_event_id,event_hash,role,text,created_at,ingested_at)"
        values = "VALUES (?,'v4:unrelated',?,'new-hash','user','fixture','t','t')"
        with pytest.raises(sqlite3.IntegrityError, match="source_tombstoned"):
            conn.execute("INSERT INTO raw_events " + columns + " " + values
                         + " ON CONFLICT(id) DO UPDATE SET source=?,source_event_id=?",
                         (innocent, EVENT, SOURCE, EVENT))
        with pytest.raises(sqlite3.IntegrityError, match="source_tombstoned"):
            conn.execute("INSERT OR REPLACE INTO raw_events " + columns
                         + " VALUES (?,?,?,'replace','user','fixture','t','t')", (innocent, SOURCE, EVENT))
        with pytest.raises(sqlite3.IntegrityError, match="source_tombstoned"):
            conn.execute("UPDATE raw_events SET text='fixture' WHERE id=?", (existing,))
        assert conn.execute("UPDATE raw_events SET text='independent edit' WHERE id=?", (innocent,)).rowcount == 1
        assert conn.execute("SELECT source FROM raw_events WHERE id=?", (innocent,)).fetchone()[0] == OTHER


@pytest.mark.parametrize("step", range(11))
def test_v11_each_schema_statement_rolls_back(tmp_path, monkeypatch, step):
    from serein.core import store as module

    path = tmp_path/"v10.db"
    versioned(path, 10)
    initial = sha256(path.read_bytes()).digest()
    ddl = list(module.restore_schema())
    assert len(ddl) == 11

    def fault():
        for index, statement in enumerate(ddl):
            yield statement
            if index == step:
                raise sqlite3.OperationalError("synthetic DDL failure")

    monkeypatch.setattr(module, "restore_schema", fault)
    with pytest.raises(sqlite3.OperationalError, match="synthetic DDL failure"):
        Store(path)
    assert sha256(path.read_bytes()).digest() == initial
    assert read_rows_from_db(Settings(path), "PRAGMA user_version") == [(10,)]


def test_supersede_same_replacement_and_ready_replay_are_idempotent(instance):
    settings, authority = instance
    archive = raw_archive(settings)
    insert(archive, "replacement", source=OTHER, text="preserved replacement")
    a = authority.record("supersede")
    b = authority.record("supersede", previous=a)
    bundle = authority.publish([a, b])
    assert restore.verify(settings, bundle)["pending"] == 2
    assert replay(settings, bundle)["startup"]["status"] == "ready"
    original = sha256(settings.database.read_bytes()).digest()
    assert replay(settings, bundle)["records_applied"] == 0
    assert sha256(settings.database.read_bytes()).digest() == original


def test_maximum_bundle_bounded_memory_and_time(instance):
    settings, authority = instance
    ledger, epoch = "l"*160, "e"*160
    authority.fields.update(ledger_id=ledger, epoch=epoch)
    settings = replace(settings, restore=replace(settings.restore, ledger_id=ledger, epoch=epoch))
    records = []
    for i in range(restore_manifest.MAX_RECORDS):
        event = f"{'x'*154}{i:06}"
        record = authority.record("supersede", event=event, source="v4:"+"s"*77, operation_id="o"*154+f"{i:06}",
                                  previous=records[-1] if records else None)
        records.append(with_replacement(record, "v4:"+"r"*77, "z"*160))
    bundle = authority.publish(records)
    head = read_head(settings)
    tracemalloc.start()
    before = time.perf_counter()
    try:
        parsed = restore_manifest.read_bundle(bundle, settings.restore, head)
        elapsed = time.perf_counter() - before
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert len(parsed) == restore_manifest.MAX_RECORDS
    assert peak < 32 * 1024 * 1024
    assert elapsed < 45


def test_resource_rejections_and_head_binding_precede_record_decode(instance, monkeypatch):
    settings, authority = instance
    entry = authority.record("hide")
    bundle = authority.publish([entry])
    head = read_head(settings)
    bundle.write_bytes(wire({"records": [entry], "signed_head": authority.head()}))
    monkeypatch.setattr(restore_manifest, "_canonical_json",
                        lambda *args: pytest.fail("decoded records before binding the authoritative head"))
    with pytest.raises(RestoreError, match="bundle_head_mismatch"):
        restore_manifest.read_bundle(bundle, settings.restore, head)
    with bundle.open("wb") as file:
        file.truncate(restore_manifest.MAX_BUNDLE_BYTES + 1)
    with pytest.raises(RestoreError, match="bundle_too_large"):
        restore_manifest.read_bundle(bundle, settings.restore, head)


def managed_profile(settings, tmp_path):
    import base64
    import json

    config = settings.restore
    path = tmp_path/"config"/"fixture.toml"
    path.parent.mkdir(exist_ok=True)
    public = base64.b64encode(config.keys["synthetic-key"]).decode("ascii")
    path.write_text(f"""
[storage]
database = {json.dumps(settings.database.as_posix())}
[runtime]
writable = true
source_lifecycle = {str(settings.source_lifecycle).lower()}
[restore]
enabled = true
ledger_id = "{config.ledger_id}"
epoch = "{config.epoch}"
lineage = "{config.lineage}"
signed_head = {json.dumps(config.signed_head.as_posix())}
[restore.keys]
synthetic-key = "{public}"
""", encoding="utf-8")
    return path


def child_environment():
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT/"src") + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


@pytest.mark.parametrize("command", ["mcp", "mcp-live"])
def test_mcp_subprocess_cannot_assemble_under_maintenance_lock(instance, tmp_path, command):
    settings, authority = instance
    replay(settings, authority.publish([]))
    profile = managed_profile(settings, tmp_path)
    with restore.business_session(settings):
        result = subprocess.run([sys.executable, "-B", "-m", "serein", "--config", str(profile), command],
                                input=b"", capture_output=True, timeout=20, env=child_environment(), cwd=ROOT)
    assert result.returncode != 0
    assert b"maintenance_lock_unavailable" in result.stderr


def _run_lifespan(app, settings):
    import asyncio
    from serein.lifecycle import lifespan

    async def service():
        with restore.business_session(settings):
            async with lifespan(app):
                # Simulate a legitimate SQLite service client selecting WAL.
                with closing(sqlite3.connect(settings.database)) as conn:
                    conn.execute("PRAGMA journal_mode=WAL")
                    conn.execute("SELECT 1 FROM sqlite_master").fetchone()
                    print("admitted", flush=True)
                    await asyncio.to_thread(sys.stdin.readline)

    asyncio.run(service())


def test_subprocess_business_lifespan_restarts_and_excludes_apply(instance, tmp_path):
    import queue
    from threading import Thread

    settings, authority = instance
    bundle = authority.publish([])
    replay(settings, bundle)
    profile = managed_profile(settings, tmp_path)
    src = """
from pathlib import Path
import sys
from serein.application import Application
from serein.config import load_settings
from test_restore_audit import _run_lifespan
settings = load_settings(Path(sys.argv[1]))
_run_lifespan(Application(settings), settings)
"""
    env = child_environment()
    env["PYTHONPATH"] += os.pathsep + str(ROOT/"tests")
    for _ in range(2):
        child = subprocess.Popen([sys.executable, "-B", "-c", src, str(profile)], cwd=ROOT, env=env,
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            lines = queue.Queue()
            Thread(target=lambda: lines.put(child.stdout.readline()), daemon=True).start()
            assert lines.get(timeout=20).strip() == b"admitted"
            assert restore.status(settings)["status"] == "ready"
            with pytest.raises(RestoreError, match="maintenance_lock_unavailable"):
                replay(settings, bundle)
            child.stdin.write(b"stop\n")
            child.stdin.flush()
            assert child.wait(timeout=15) == 0
        finally:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=15)
        assert restore.status(settings)["status"] == "ready"


def require_supported_mcp():
    from importlib.metadata import PackageNotFoundError, version

    try:
        installed = version("mcp")
    except PackageNotFoundError:
        pytest.skip("MCP runtime dependency is absent")
    major, minor = map(int, installed.split(".")[:2])
    if major != 1 or minor < 27:
        pytest.skip(f"MCP end-to-end requires mcp>=1.27,<2, installed {installed}")


@pytest.mark.parametrize("command", ["mcp", "mcp-live"])
def test_supported_mcp_stdio_start_stop_start(instance, tmp_path, command):
    import asyncio
    require_supported_mcp()
    import anyio
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    settings, authority = instance
    bundle = authority.publish([])
    replay(settings, bundle)
    profile = managed_profile(settings, tmp_path)
    parameters = StdioServerParameters(
        command=sys.executable, args=["-B", "-m", "serein", "--config", str(profile), command],
        env=child_environment(), cwd=str(ROOT),
    )

    async def exercise():
        for _ in range(2):
            with anyio.fail_after(25):
                async with stdio_client(parameters) as (receive, send), ClientSession(receive, send) as client:
                    await client.initialize()
                    assert (await client.list_tools()).tools
                    with pytest.raises(RestoreError, match="maintenance_lock_unavailable"):
                        replay(settings, bundle)
            assert restore.status(settings)["status"] == "ready"

    asyncio.run(exercise())


def test_supported_http_start_stop_start(instance, tmp_path):
    import socket
    from urllib.request import urlopen

    require_supported_mcp()
    settings, authority = instance
    bundle = authority.publish([])
    replay(settings, bundle)
    profile = managed_profile(settings, tmp_path)
    src = """
from threading import Thread
import sys, uvicorn
from serein.api.http import create_app
from serein.config import load_settings
app = create_app(load_settings(sys.argv[1]), token="synthetic-fixture", live=True)
server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=int(sys.argv[2]), log_config=None))
def stop():
    sys.stdin.readline()
    server.should_exit=True
Thread(target=stop, daemon=True).start()
server.run()
"""
    for _ in range(2):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        with subprocess.Popen([sys.executable, "-B", "-c", src, str(profile), str(port)], cwd=ROOT,
                              env=child_environment(), stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
            try:
                deadline = time.monotonic() + 20
                while True:
                    if child.poll() is not None or time.monotonic() > deadline:
                        pytest.fail("managed HTTP failed to start", pytrace=False)
                    try:
                        with urlopen(f"http://127.0.0.1:{port}/live", timeout=1) as response:
                            assert response.status == 200
                        break
                    except OSError:
                        time.sleep(.05)
                with pytest.raises(RestoreError, match="maintenance_lock_unavailable"):
                    replay(settings, bundle)
                child.stdin.write(b"stop\n")
                child.stdin.flush()
                assert child.wait(timeout=15) == 0
            finally:
                if child.poll() is None:
                    child.kill()
                child.communicate(timeout=15)
        assert restore.status(settings)["status"] == "ready"
