"""Audit regressions with temporary archives and independently signed fixtures."""

from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import struct
import subprocess
from types import SimpleNamespace
import sys
import tarfile
import time
import tracemalloc

import pytest

from serein import restore, restore_manifest, restore_sqlite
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


def orphan_job_history(conn, batch, text=DERIVED.decode("ascii")):
    jobs = [f"{batch}:{role}" for role in ("track_router:1", "event_curator:2:context", "event_writer:3:4")]
    conn.executemany(
        "INSERT INTO pipeline_attempts(job_id,attempt,created_at,output_text,error) VALUES (?,1,'fixture',?,'')",
        ((job, text) for job in jobs),
    )
    conn.executemany("INSERT INTO pipeline_job_failures VALUES (?,1,?)", ((job, text) for job in jobs))
    return jobs


def db_snapshot(settings, *, include_locks=False):
    return {path.name: sha256(path.read_bytes()).digest() for path in settings.database.parent.iterdir()
            if path.is_file() and (include_locks or not path.name.endswith(".lock"))}


def assert_no_restore_writes(settings):
    for table in ("source_restore_cursor", "source_restore_receipts", "source_restore_guards",
                  "source_lifecycle_pipeline_proofs", "source_lifecycle_replacements"):
        assert read_rows_from_db(settings, f"SELECT count(*) FROM {table}") == [(0,)]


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
    batch, _ = pipeline_data(settings, target, "batch-1")
    with Store(settings.database) as store, store.transaction(immediate=True):
        orphan_job_history(store.conn, batch)
        store.conn.execute("INSERT INTO pipeline_batches VALUES ('batch-10','fixture','{}','done',NULL)")
        neighbors = orphan_job_history(store.conn, "batch-10", "preserved unrelated job history")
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
    assert read_rows_from_db(settings, "SELECT job_id FROM pipeline_attempts ORDER BY job_id") == [
        (job,) for job in sorted(neighbors)]
    assert read_rows_from_db(settings, "SELECT job_id FROM pipeline_job_failures ORDER BY job_id") == [
        (job,) for job in sorted(neighbors)]
    assert not read_rows_from_db(settings, "SELECT id FROM pipeline_jobs")


def test_incomplete_pipeline_cleanup_rolls_back_every_restore_write(instance, tmp_path):
    settings, authority = instance
    deploy = tmp_path / "deploy"
    settings = replace(settings, database=deploy / "runtime" / "serein.db")
    initialize(replace(settings, restore=None))
    target = insert(raw_archive(settings), text=SHORT)["id"]
    batch, _ = pipeline_data(settings, target)
    with Store(settings.database) as store:
        orphan_job_history(store.conn, batch)
        store.conn.execute("""
            CREATE TRIGGER keep_failure BEFORE DELETE ON pipeline_job_failures
            BEGIN SELECT RAISE(IGNORE); END
        """)
    before = db_snapshot(settings)
    bundle = authority.publish([authority.record("privacy_delete")])
    with pytest.raises(RestoreError, match="^pipeline_cleanup_incomplete$"):
        replay(settings, bundle)
    assert db_snapshot(settings) == before
    assert_no_restore_writes(settings)
    with Store(settings.database) as store:
        store.conn.execute("DROP TRIGGER keep_failure")
    assert replay(settings, bundle)["startup"]["status"] == "ready"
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


def test_head_normalizes_apparent_paths_with_parent_components(instance, tmp_path, monkeypatch):
    settings, authority = instance
    authority.publish([])
    ops = authority.head_path.parent
    outside = tmp_path / "apparent"
    outside.mkdir()
    config = outside / ".." / ops.name / "example.toml"
    monkeypatch.setattr(restore_manifest, "_managed_roots", lambda _: {config.parent})
    alias = ops / ".." / ops.name / authority.head_path.name
    with pytest.raises(RestoreError, match="^head_path_not_external$"):
        read_head(replace(settings, restore=replace(settings.restore, signed_head=alias)))

    # A path that passes through a managed root and then leaves it has the
    # same apparent and physical destination as the external head.
    monkeypatch.setattr(restore_manifest, "_managed_roots", lambda _: {outside})
    alias = outside / ".." / ops.name / authority.head_path.name
    assert read_head(replace(settings, restore=replace(settings.restore, signed_head=alias))) == read_head(settings)


def test_macos_opened_path_stops_at_the_first_null(monkeypatch, tmp_path):
    opened = tmp_path / "authority.json"
    calls = []

    def fcntl(descriptor, command, buffer):
        calls.append((descriptor, command, len(buffer)))
        return os.fsencode(opened) + b"\x00ignored\x00"

    monkeypatch.setattr(restore_manifest, "os", SimpleNamespace(name="posix", fsdecode=os.fsdecode))
    monkeypatch.setattr(restore_manifest, "sys", SimpleNamespace(platform="darwin"))
    monkeypatch.setitem(sys.modules, "fcntl", SimpleNamespace(F_GETPATH=50, fcntl=fcntl))
    assert restore_manifest._opened_path(17) == opened
    assert calls == [(17, 50, 1024)]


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


def convert_to_delete(settings):
    # This is test fixture maintenance on a known-good synthetic database.
    with closing(sqlite3.connect(settings.database)) as conn:
        assert conn.execute("PRAGMA main.journal_mode=DELETE").fetchone()[0] == "delete"
    assert not any(path.exists() for path in sidecars(settings))


def test_documented_wal_to_delete_maintenance(instance, tmp_path):
    settings, authority = instance
    doc = (ROOT / "docs/phase-4e-c-lifecycle-restore.md").read_text(encoding="utf-8")
    snippet = doc.split("~~~python\n", 1)[1].split("\n~~~", 1)[0]
    tool = tmp_path / "normalize-serein-journal.py"
    tool.write_text(snippet, encoding="utf-8")
    command = [sys.executable, "-B", str(tool), str(settings.database)]
    profile = managed_profile(settings, tmp_path)
    bundle = authority.publish([authority.record("hide")])
    # Pin a reader before the commit so a busy checkpoint cannot merge it.
    # Exit without SQLite close to leave those committed frames for maintenance.
    holder = """
import os, sqlite3, subprocess, sys
path = sys.argv[-1]
writer = sqlite3.connect(path, timeout=0)
assert writer.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
writer.execute("PRAGMA wal_autocheckpoint=0")
reader = sqlite3.connect(path, timeout=0)
reader.execute("BEGIN")
reader.execute("SELECT name FROM sqlite_master").fetchall()
writer.execute("CREATE TABLE audit_wal_marker (value INTEGER)")
writer.execute("INSERT INTO audit_wal_marker VALUES (42)")
writer.commit()
result = subprocess.run(sys.argv[1:], capture_output=True, timeout=15)
assert result.returncode != 0
assert result.stdout.startswith(b"busy=1 ")
assert result.stderr.strip() == b"checkpoint_busy"
os._exit(0)
"""
    subprocess.run([sys.executable, "-B", "-c", holder, *command], check=True, timeout=30, capture_output=True)

    # The committed row and its table are still in the WAL at conversion time.
    standalone = tmp_path / "main-image.db"
    standalone.write_bytes(settings.database.read_bytes())
    uri = standalone.as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as main_only:
        assert main_only.execute("SELECT 1 FROM sqlite_master WHERE name='audit_wal_marker'").fetchone() is None
    assert restore.status(settings)["reason"] == "wal_requires_delete_mode"
    converted = subprocess.run(command, check=True, timeout=15, capture_output=True)
    assert converted.stdout.splitlines() == [b"busy=0 log=0 checkpointed=0", b"journal_mode=delete"]
    assert not converted.stderr
    assert not any(path.exists() for path in (*sidecars(settings), Path(str(settings.database) + "-journal")))
    assert_no_restore_writes(settings)
    assert read_rows_from_db(settings, "SELECT value FROM audit_wal_marker") == [(42,)]

    def cli(*args):
        result = subprocess.run(
            [sys.executable, "-B", "-m", "serein", "--config", str(profile), "lifecycle-restore", *args],
            cwd=ROOT, env=child_environment(), check=True, timeout=30, capture_output=True,
        )
        return json.loads(result.stdout)

    assert cli("status")["reason"] == "cursor_missing"
    assert cli("verify", str(bundle))["pending"] == 1
    applied = cli("apply", str(bundle), "--confirm", STOPPED)
    assert applied["records_applied"] == 1 and applied["startup"]["status"] == "ready"
    assert cli("status")["status"] == "ready"
    before = db_snapshot(settings, include_locks=True)
    with closing(sqlite3.connect(settings.database)) as locked:
        locked.execute("BEGIN IMMEDIATE")
        refused = subprocess.run(command, timeout=15, capture_output=True)
        assert refused.returncode != 0 and refused.stderr.strip() == b"SQLITE_BUSY"
    repeated = subprocess.run(command, check=True, timeout=15, capture_output=True)
    assert repeated.stdout.splitlines() == [b"journal_mode=delete"] and not repeated.stderr
    assert db_snapshot(settings, include_locks=True) == before
    assert read_rows_from_db(settings, "SELECT value FROM audit_wal_marker") == [(42,)]


@pytest.mark.parametrize("mode", ["delete", "clean-wal", "committed-wal"])
def test_status_apply_ready_and_data_preserved(instance, mode):
    settings, authority = instance
    path = authority.publish([authority.record("privacy_delete")])
    if mode == "clean-wal":
        with closing(sqlite3.connect(settings.database)) as conn:
            assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    elif mode == "committed-wal":
        wal_with_commit(settings)
    if mode == "committed-wal":
        before = db_snapshot(settings)
        assert restore.status(settings)["reason"] == "wal_requires_delete_mode"
        with pytest.raises(RestoreError, match="^wal_requires_delete_mode$"):
            restore.verify(settings, path)
        assert db_snapshot(settings) == before
    if mode != "delete":
        before = db_snapshot(settings)
        with pytest.raises(RestoreError, match="^wal_requires_delete_mode$"):
            replay(settings, path)
        assert db_snapshot(settings) == before
        convert_to_delete(settings)
        assert_no_restore_writes(settings)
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

    before = db_snapshot(settings, include_locks=True)
    reason = ("wal_sidecar_invalid" if damage.endswith(("-missing", "-short"))
              else "wal_requires_delete_mode")
    assert restore.status(settings)["reason"] == reason
    with pytest.raises(RestoreError, match=f"^{reason}$"):
        restore.verify(settings, path)
    with pytest.raises(RestoreError, match=f"^{reason}$"):
        replay(settings, path)
    assert db_snapshot(settings, include_locks=True) == before


@pytest.mark.parametrize("case", ["shrink", "partial-checkpoint", "uncommitted-tail", "64k"])
def test_native_wal_states_require_maintenance_before_restore(instance, case):
    settings, authority = instance
    bundle = authority.publish([authority.record("hide")])
    script = """
import os, sqlite3, sys
from pathlib import Path
path, case = sys.argv[1:]
db = sqlite3.connect(path)
if case == '64k':
    db.execute('PRAGMA page_size=65536')
    db.execute('VACUUM')
assert db.execute('PRAGMA journal_mode=WAL').fetchone()[0] == 'wal'
db.execute('PRAGMA wal_autocheckpoint=0')
db.execute('CREATE TABLE audit_wal_marker (value INTEGER)')
db.execute('INSERT INTO audit_wal_marker VALUES (42)')
db.commit()
wal = Path(path + '-wal')
if case == 'shrink':
    db.execute('CREATE TABLE growth (body BLOB)')
    db.executemany('INSERT INTO growth VALUES (zeroblob(8192))', [()] * 64)
    db.commit()
    big = db.execute('PRAGMA page_count').fetchone()[0]
    db.execute('DROP TABLE growth')
    db.execute('VACUUM')
    assert db.execute('PRAGMA page_count').fetchone()[0] < big
elif case == 'partial-checkpoint':
    reader = sqlite3.connect(path)
    reader.execute('BEGIN')
    assert reader.execute('SELECT * FROM audit_wal_marker').fetchall() == [(42,)]
    db.execute('INSERT INTO audit_wal_marker VALUES (43)')
    db.commit()
    busy, total, completed = db.execute('PRAGMA wal_checkpoint(PASSIVE)').fetchone()
    assert 0 < completed < total
elif case == 'uncommitted-tail':
    db.execute('PRAGMA cache_size=2')
    committed = wal.stat().st_size
    db.execute('BEGIN')
    db.executemany('INSERT INTO audit_wal_marker VALUES (zeroblob(8192))', [()] * 32)
    assert wal.stat().st_size > committed
    frame_size = 24 + db.execute('PRAGMA page_size').fetchone()[0]
    with wal.open('rb') as stream:
        stream.seek(-frame_size + 4, 2)
        assert stream.read(4) == bytes(4)
os._exit(0)
"""
    subprocess.run([sys.executable, "-B", "-c", script, str(settings.database), case],
                   check=True, capture_output=True, timeout=30)
    before = db_snapshot(settings)
    with pytest.raises(RestoreError, match="^wal_requires_delete_mode$"):
        replay(settings, bundle)
    assert db_snapshot(settings) == before
    convert_to_delete(settings)
    assert_no_restore_writes(settings)
    assert replay(settings, bundle)["startup"]["status"] == "ready"
    expected = [(42,), (43,)] if case == "partial-checkpoint" else [(42,)]
    assert read_rows_from_db(settings, "SELECT value FROM audit_wal_marker ORDER BY value") == expected
    if case == "64k":
        assert read_rows_from_db(settings, "PRAGMA page_size") == [(65536,)]


def test_wal_pair_from_another_database_is_never_used(instance, tmp_path, monkeypatch):
    settings, authority = instance
    bundle = authority.publish([authority.record("hide")])
    other = replace(settings, database=tmp_path / "other.db", restore=None)
    initialize(other)
    wal_with_commit(settings)
    wal_with_commit(other)
    wal, shm = sidecars(settings)
    other_wal, other_shm = sidecars(other)
    own_wal, own_shm = wal.read_bytes(), shm.read_bytes()

    def no_connection(*args, **kwargs):
        pytest.fail("SQLite connected with an unbound WAL")

    monkeypatch.setattr(restore.sqlite3, "connect", no_connection)
    for wal_bytes, shm_bytes in ((other_wal.read_bytes(), own_shm), (own_wal, other_shm.read_bytes()),
                                (other_wal.read_bytes(), other_shm.read_bytes())):
        wal.write_bytes(wal_bytes)
        shm.write_bytes(shm_bytes)
        before = db_snapshot(settings)
        with pytest.raises(RestoreError, match="^wal_requires_delete_mode$"):
            replay(settings, bundle)
        assert db_snapshot(settings) == before


def retain_empty_wal(settings):
    # Leave a fresh zero-frame index without a mapped writer.
    script = """
import os, sqlite3, sys
db = sqlite3.connect(sys.argv[1])
assert db.execute('PRAGMA journal_mode=WAL').fetchone()[0] == 'wal'
db.execute('SELECT 1 FROM sqlite_master').fetchall()
os._exit(0)
"""
    subprocess.run([sys.executable, "-B", "-c", script, str(settings.database)],
                   check=True, capture_output=True, timeout=30)


def test_empty_wal_requires_a_fresh_consistent_index(instance, tmp_path):
    settings, authority = instance
    bundle = authority.publish([authority.record("hide")])
    other = replace(settings, database=tmp_path / "other.db", restore=None)
    initialize(other)
    with closing(sqlite3.connect(other.database)) as foreign:
        foreign.execute("PRAGMA page_size=65536")
        foreign.execute("VACUUM")
        foreign.execute("PRAGMA journal_mode=WAL")
        foreign.execute("CREATE TABLE audit_marker (value INTEGER)")
        assert foreign.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() == (0, 0, 0)
        foreign_shm = sidecars(other)[1].read_bytes()
        assert struct.unpack_from("=H", foreign_shm, 14)[0] == 1

    retain_empty_wal(settings)
    wal, shm = sidecars(settings)
    assert wal.stat().st_size == 0
    assert restore.verify(settings, bundle)["pending"] == 1
    shm.write_bytes(foreign_shm)
    before = db_snapshot(settings)
    assert restore.status(settings)["reason"] == "wal_sidecar_invalid"
    with pytest.raises(RestoreError, match="^wal_sidecar_invalid$"):
        replay(settings, bundle)
    assert db_snapshot(settings) == before


def overwrite_byte(path, offset):
    stamp = path.stat()
    with path.open("r+b") as stream:
        stream.seek(offset)
        value = stream.read(1)
        stream.seek(offset)
        stream.write(bytes([value[0] ^ 1]))
    os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    assert path.stat().st_size == stamp.st_size


def test_empty_wal_same_size_shm_edit_after_inspection_blocks_ready(instance, monkeypatch):
    settings, authority = instance
    replay(settings, authority.publish([]))
    retain_empty_wal(settings)
    assert restore.status(settings)["status"] == "ready"
    original = restore._readiness

    def changed(*args):
        result = original(*args)
        assert result is None
        overwrite_byte(sidecars(settings)[1], 300)
        return result

    monkeypatch.setattr(restore, "_readiness", changed)
    result = restore.status(settings)
    assert result["status"] == "blocked"
    assert result["reason"] == "database_journal_changed"


def test_empty_wal_snapshot_allows_reader_marks_but_detects_new_wal_bytes(instance):
    settings, authority = instance
    bundle = authority.publish([])
    replay(settings, bundle)
    with closing(sqlite3.connect(settings.database)) as writer:
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        writer.execute("SELECT 1 FROM sqlite_master").fetchall()
        journal = restore_sqlite.inspect_journal(settings.database)
        assert journal.mode == "empty_wal"
        with closing(sqlite3.connect(settings.database)) as reader:
            reader.execute("BEGIN")
            reader.execute("SELECT 1 FROM sqlite_master").fetchall()
            assert restore.status(settings)["status"] == "ready"
            journal.unchanged()
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("CREATE TABLE audit_wal_marker (value INTEGER)")
        with pytest.raises(RestoreError, match="^database_journal_changed$"):
            journal.unchanged()
        assert restore.status(settings)["reason"] == "wal_requires_delete_mode"

    assert restore.status(settings)["status"] == "ready"


def test_shm_runtime_bytes_are_excluded_from_the_empty_snapshot(instance):
    settings, _ = instance
    with closing(sqlite3.connect(settings.database)) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("SELECT 1 FROM sqlite_master").fetchall()
        journal = restore_sqlite.inspect_journal(settings.database)
        # Reader marks and lock bytes are volatile; a checkpoint counter is not.
        shm = sidecars(settings)[1]
        overwrite_byte(shm, 104)
        journal.unchanged()
        overwrite_byte(shm, 104)
        overwrite_byte(shm, 96)
        with pytest.raises(RestoreError, match="^database_journal_changed$"):
            journal.unchanged()
        overwrite_byte(shm, 96)


@pytest.mark.parametrize("when", ["before-connect", "after-connect", "before-exclusive", "after-exclusive"])
def test_restore_rechecks_database_around_the_writable_lock(instance, monkeypatch, when):
    settings, authority = instance
    with closing(sqlite3.connect(settings.database)) as source:
        source.execute("CREATE TABLE audit_wal_marker (value INTEGER)")
        source.execute("INSERT INTO audit_wal_marker VALUES (42)")
        source.commit()
    bundle = authority.publish([authority.record("hide")])
    original = sqlite3.connect

    def commit_other_value():
        with closing(original(settings.database)) as client:
            client.execute("UPDATE audit_wal_marker SET value=43")
            client.commit()

    class TestConnection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            if sql == "BEGIN EXCLUSIVE" and when == "before-exclusive":
                commit_other_value()
            result = super().execute(sql, parameters)
            if sql == "BEGIN EXCLUSIVE" and when == "after-exclusive":
                # Simulate a sidecar appearing after the competing SQLite
                # connections are already excluded.
                sidecars(settings)[1].write_bytes(b"changed fixture")
            return result

    def connect(path, *args, **kwargs):
        if not isinstance(path, str) or not path.endswith("?mode=rw"):
            return original(path, *args, **kwargs)
        if when == "before-connect":
            commit_other_value()
        conn = original(path, *args, **kwargs, factory=TestConnection)
        if when == "after-connect":
            commit_other_value()
        return conn

    monkeypatch.setattr(restore.sqlite3, "connect", connect)
    with pytest.raises(RestoreError, match="^database_journal_changed$"):
        replay(settings, bundle)
    if when == "after-exclusive":
        sidecars(settings)[1].unlink()
    assert_no_restore_writes(settings)
    assert read_rows_from_db(settings, "SELECT value FROM audit_wal_marker") == [
        (42 if when == "after-exclusive" else 43,)]


def test_sqlite_exclusive_lock_survives_between_restore_transactions(instance, monkeypatch):
    settings, authority = instance
    first = authority.record("hide", event="first")
    bundle = authority.publish([first, authority.record("hide", previous=first)])
    real = restore._apply_record
    seen = []

    def guarded(conn, settings, record):
        with closing(sqlite3.connect(settings.database, timeout=0)) as client:
            with pytest.raises(sqlite3.OperationalError) as busy:
                client.execute("BEGIN IMMEDIATE")
            assert busy.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
        seen.append(record["seq"])
        return real(conn, settings, record)

    monkeypatch.setattr(restore, "_apply_record", guarded)
    assert replay(settings, bundle)["records_applied"] == 2
    assert seen == ["1", "2"]


def test_wal_resource_limits_at_boundary_and_one_over(monkeypatch):
    page = 4096
    index = 32768
    frame = 24 + page
    byte_limit = 32 + (restore_sqlite.MAX_WAL_BYTES - 32) // frame * frame
    with monkeypatch.context() as scoped:
        scoped.setattr(restore_sqlite, "MAX_WAL_BYTES", byte_limit)
        restore_sqlite._check_wal_size(byte_limit, index, page)
        with pytest.raises(RestoreError, match="^wal_too_large$"):
            restore_sqlite._check_wal_size(byte_limit + 1, index, page)

    page = 512
    max_frames = restore_sqlite.MAX_WAL_FRAMES
    restore_sqlite._check_wal_size(32 + max_frames * (24 + page), index, page)
    with pytest.raises(RestoreError, match="^wal_too_many_frames$"):
        restore_sqlite._check_wal_size(32 + (max_frames + 1) * (24 + page), index, page)
    restore_sqlite._check_wal_size(0, restore_sqlite.MAX_SHM_BYTES, page)
    with pytest.raises(RestoreError, match="^wal_index_too_large$"):
        restore_sqlite._check_wal_size(0, restore_sqlite.MAX_SHM_BYTES + 1, page)


def test_large_wal_refused_without_opening_the_log(instance, monkeypatch):
    settings, authority = instance
    bundle = authority.publish([authority.record("hide")])
    wal_with_commit(settings)
    wal, shm = sidecars(settings)
    with wal.open("r+b") as stream:
        stream.truncate(restore_sqlite.MAX_WAL_BYTES + 1)
    original = Path.open

    def check(path, *args, **kwargs):
        if path in (wal, shm):
            pytest.fail("over-limit sidecar was opened")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", check)
    tracemalloc.start()
    start = time.perf_counter()
    try:
        with pytest.raises(RestoreError, match="^wal_too_large$"):
            restore_sqlite.inspect_journal(settings.database)
        elapsed = time.perf_counter() - start
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert elapsed < 10
    assert peak < 1024 * 1024
    with pytest.raises(RestoreError, match="^wal_too_large$"):
        replay(settings, bundle)
    print(f"Oversize WAL refusal: {elapsed * 1000:.2f} ms; {peak / 1024:.1f} KiB peak Python allocations")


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
    with pytest.raises(RestoreError, match="^wal_requires_delete_mode$"):
        replay(settings, bundle)
    convert_to_delete(settings)
    assert_no_restore_writes(settings)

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


@pytest.mark.parametrize("evidence", ["provenance", "stable-payload"])
def test_shared_retired_batch_retains_the_other_messages_closure(instance, evidence):
    settings, authority = instance
    archive = raw_archive(settings)
    target = insert(archive, text=SHORT)["id"]
    other = insert(archive, "second", source=OTHER, text="second original")["id"]
    batch, _ = pipeline_data(settings, target)
    with Store(settings.database) as store:
        if evidence == "provenance":
            store.conn.execute("INSERT INTO pipeline_route_provenance VALUES (?,?,'{}')", (other, batch))
        else:
            payload = wire({"messages": [{"source": OTHER, "source_event_id": "second",
                                          "content": "second original"}]}).decode()
            store.conn.execute("UPDATE pipeline_batches SET result_json=? WHERE id=?", (payload, batch))
        store.conn.execute("INSERT INTO pipeline_routes VALUES (?,'{}')", (other,))
    a = authority.record("hide")
    assert replay(settings, authority.publish([a]))["startup"]["status"] == "ready"
    before = db_snapshot(settings)
    for source, event in ((SOURCE, EVENT), (OTHER, "second")):
        b = authority.record("privacy_delete", source=source, event=event, previous=a)
        with pytest.raises(RestoreError, match="^pipeline_dependencies_shared$"):
            replay(settings, authority.publish([b]))
        assert db_snapshot(settings) == before
    assert read_rows_from_db(settings, "SELECT applied_seq FROM source_restore_cursor") == [(1,)]
    assert read_rows_from_db(settings, "SELECT seq FROM source_restore_receipts") == [(1,)]
    assert read_rows_from_db(settings, "SELECT source_event_id FROM source_restore_guards") == [(EVENT,)]
    assert read_rows_from_db(settings, "SELECT raw_id FROM pipeline_routes") == [(other,)]
    assert read_rows_from_db(settings, "SELECT text FROM raw_events WHERE id=?", (other,)) == [("second original",)]
    assert read_rows_from_db(settings, "SELECT text FROM raw_events WHERE id=?", (target,)) == [(SHORT,)]


@pytest.mark.parametrize("raw_present,stable_payload,extra_member,erase", [
    pytest.param(True, False, "orphan", False, id="live-orphan"),
    pytest.param(True, True, "orphan", False, id="live-orphan-stable"),
    pytest.param(False, True, None, True, id="missing-single-orphan"),
    pytest.param(False, True, "orphan", False, id="missing-two-orphans"),
    pytest.param(False, True, "separate-batch", False, id="missing-orphans-across-batches"),
    pytest.param(False, False, None, False, id="missing-with-only-saved-membership"),
    pytest.param(True, True, "known", False, id="known-other-member"),
    pytest.param(True, True, None, True, id="exclusive-live-target"),
])
def test_restore_requires_exclusive_ownership_of_orphan_provenance(
    instance, raw_present, stable_payload, extra_member, erase,
):
    from serein.source_lifecycle import LifecycleError

    settings, authority = instance
    archive = raw_archive(settings)
    target = insert(archive, text=SHORT)["id"] if raw_present else 8675
    batch, _ = pipeline_data(settings, target, "pipeline:ownership")
    payload = wire({"messages": [{"source": SOURCE, "source_event_id": EVENT,
                                  "id": target, "content": DERIVED.decode()}]}).decode()
    if extra_member == "known":
        other = insert(archive, "other", source=OTHER, text="unrelated fixture")["id"]
    else:
        other = 9999
    if extra_member == "separate-batch":
        other_batch, _ = pipeline_data(settings, other, "pipeline:second")
    with Store(settings.database) as store, store.transaction(immediate=True):
        conn = store.conn
        if stable_payload:
            conn.execute("UPDATE pipeline_batches SET input_json=? WHERE id=?", (payload, batch))
        if extra_member in {"known", "orphan"}:
            conn.execute("INSERT INTO pipeline_route_provenance VALUES (?,?,'{}')", (other, batch))
        if extra_member == "separate-batch":
            conn.execute("UPDATE pipeline_batches SET input_json=? WHERE id=?", (payload, other_batch))
        if not raw_present and not stable_payload:
            conn.execute("INSERT INTO source_lifecycle_pipeline_proofs VALUES (?,?,'batch',?)",
                         (SOURCE, EVENT, batch))
        orphan_job_history(conn, batch)

    first = authority.record("hide", event="preceding")
    assert replay(settings, authority.publish([first]))["records_applied"] == 1
    rejected_or_erased = authority.record("privacy_delete", previous=first)
    last = authority.record("hide", event="following", previous=rejected_or_erased)
    bundle = authority.publish([rejected_or_erased, last])
    before = db_snapshot(settings, include_locks=True)
    if erase:
        assert replay(settings, bundle)["startup"]["status"] == "ready"
        assert read_rows_from_db(settings, "SELECT applied_seq FROM source_restore_cursor") == [(3,)]
        for table in ("pipeline_attempts", "pipeline_job_failures", "pipeline_jobs", "pipeline_route_provenance"):
            assert not read_rows_from_db(settings, f"SELECT 1 FROM {table}")
        assert read_rows_from_db(settings, "SELECT input_json,result_json FROM pipeline_batches") == [("{}", None)]
        assert not read_rows_from_db(settings, "SELECT 1 FROM raw_events WHERE id=?", (target,))
    else:
        with pytest.raises(RestoreError, match="^pipeline_dependencies_shared$"):
            replay(settings, bundle)
        if raw_present:
            with pytest.raises(LifecycleError, match="^pipeline_dependencies_shared$"):
                record(replace(settings, source_lifecycle=True), online_request("privacy_delete", target))
        assert db_snapshot(settings, include_locks=True) == before
        assert read_rows_from_db(settings, "SELECT applied_seq FROM source_restore_cursor") == [(1,)]
        assert read_rows_from_db(settings, "SELECT seq FROM source_restore_receipts") == [(1,)]
        assert read_rows_from_db(settings, "SELECT source_event_id FROM source_restore_guards") == [("preceding",)]
        assert restore.status(settings)["reason"] == "cursor_behind_head"


@pytest.mark.parametrize("location", ["batch", "job"])
def test_stable_pipeline_identity_with_no_raw_and_stale_provenance(instance, location):
    settings, authority = instance
    insert(raw_archive(settings), "other", source=OTHER, text="retained original")
    missing_raw = 8675
    batch, job = pipeline_data(settings, missing_raw, "pipeline:old")
    payload = wire({"messages": [{"source": SOURCE, "source_event_id": EVENT, "id": missing_raw,
                                 "content": DERIVED.decode()}]}).decode()
    with Store(settings.database) as store:
        conn = store.conn
        add_legacy_tombstone(conn, missing_raw)
        if location == "batch":
            conn.execute("UPDATE pipeline_batches SET input_json=? WHERE id=?", (payload, batch))
        else:
            conn.execute("UPDATE pipeline_jobs SET request_json=? WHERE id=?", (payload, job))
        orphan_job_history(conn, batch)
    bundle = authority.publish([authority.record("privacy_delete")])
    assert replay(settings, bundle)["startup"]["status"] == "ready"
    for table in ("pipeline_attempts", "pipeline_job_failures", "pipeline_jobs",
                  "pipeline_routes", "pipeline_route_provenance"):
        assert not read_rows_from_db(settings, f"SELECT 1 FROM {table}")
    assert read_rows_from_db(settings, "SELECT kind FROM source_lifecycle_pipeline_proofs WHERE kind='complete'") == [
        ("complete",)]
    body_free(settings.database.read_bytes())


@pytest.mark.parametrize("action", ["hide", "privacy_delete"])
@pytest.mark.parametrize("entry", ["online", "replay"])
def test_unrelated_legacy_ambiguity_blocks_startup_but_not_current_action(instance, action, entry):
    settings, authority = instance
    settings = replace(settings, source_lifecycle=True)
    target = insert(raw_archive(settings), text=SHORT)["id"]
    batch, _ = pipeline_data(settings, 9999, "ambiguous-producer")
    with Store(settings.database) as store:
        conn = store.conn
        conn.execute("DELETE FROM pipeline_route_provenance WHERE batch_id=?", (batch,))
        conn.execute("DELETE FROM pipeline_routes WHERE raw_id=9999")
        conn.execute("INSERT INTO source_lifecycle_sources VALUES (9999,?,?,'hidden',NULL,NULL,NULL,'fixture')",
                     (OTHER, "historical"))
    a = authority.record(action)
    if entry == "online":
        record(settings, online_request(action, target))
    result = replay(settings, authority.publish([a]))
    assert result["records_applied"] == 1
    assert result["startup"]["status"] == "blocked"
    assert result["startup"]["reason"] == "pipeline_dependencies_unproven"
    assert restore.verify(settings, authority.publish([a]))["startup_blocker"] == "pipeline_dependencies_unproven"
    repeated = replay(settings, authority.publish([a]))
    assert repeated["records_applied"] == 0
    assert repeated["startup"] == result["startup"]
    assert read_rows_from_db(settings, "SELECT 1 FROM lifecycle_active_raw_events WHERE id=?", (target,)) == []
    assert read_rows_from_db(settings, "SELECT source FROM source_lifecycle_pipeline_proofs WHERE kind='complete'") == [
        (SOURCE,)]
    assert DERIVED not in wire(result)
    payload = wire({"messages": [{"source": OTHER, "source_event_id": "historical", "id": 9999}]}).decode()
    with Store(settings.database) as store:
        store.conn.execute("UPDATE pipeline_batches SET input_json=? WHERE id=?", (payload, batch))
    b = authority.record("privacy_delete", source=OTHER, event="historical", previous=a)
    assert replay(settings, authority.publish([b]))["startup"]["status"] == "ready"
    assert restore.status(settings)["status"] == "ready"


def test_legacy_route_payload_alone_keeps_startup_blocked(instance):
    settings, authority = instance
    initialize_pipeline(settings.database)
    with Store(settings.database) as store:
        conn = store.conn
        add_legacy_tombstone(conn, 987)
        conn.execute("INSERT INTO pipeline_routes VALUES (987,?)",
                     (wire({"rationale": DERIVED.decode()}).decode(),))
    result = replay(settings, authority.publish([]))
    assert result["startup"]["status"] == "blocked"
    assert result["startup"]["reason"] == "pipeline_dependencies_unproven"
    assert DERIVED not in wire(result)
    with Store(settings.database) as store:
        payload = wire({"source": SOURCE, "source_event_id": EVENT, "rationale": DERIVED.decode()}).decode()
        store.conn.execute("UPDATE pipeline_routes SET route_json=?", (payload,))
    a = authority.record("privacy_delete")
    assert replay(settings, authority.publish([a]))["startup"]["status"] == "ready"
    body_free(settings.database.read_bytes())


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


@pytest.mark.parametrize("step", range(12))
def test_v11_each_schema_statement_rolls_back(tmp_path, monkeypatch, step):
    from serein.core import store as module

    path = tmp_path/"v10.db"
    versioned(path, 10)
    initial = sha256(path.read_bytes()).digest()
    ddl = list(module.restore_schema())
    assert len(ddl) == 12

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


@pytest.mark.parametrize("next_action", ["hide", "privacy_delete", "supersede"])
def test_replacement_history_survives_later_target_changes_across_bundles(instance, next_action):
    settings, authority = instance
    archive = raw_archive(settings)
    insert(archive, text=SHORT)
    insert(archive, "replacement", source=OTHER, text="replacement fixture")
    insert(archive, "second", text="second replacement")
    a = authority.record("supersede")
    assert replay(settings, authority.publish([a]))["startup"]["status"] == "ready"
    b = authority.record(next_action, source=OTHER, event="replacement", previous=a)
    if next_action == "supersede":
        b = with_replacement(b, SOURCE, "second")
    assert replay(settings, authority.publish([b]))["startup"]["status"] == "ready"
    c = authority.record("supersede", previous=b)
    bundle = authority.publish([c])
    assert replay(settings, bundle)["records_applied"] == 1
    assert replay(settings, bundle)["records_applied"] == 0
    assert read_rows_from_db(settings, "SELECT source_event_id FROM lifecycle_active_raw_events") == [("second",)]
    edges = read_rows_from_db(settings, "SELECT * FROM source_lifecycle_replacements ORDER BY source")
    expected = [(SOURCE, EVENT, OTHER, "replacement")]
    if next_action == "supersede":
        expected.append((OTHER, "replacement", SOURCE, "second"))
    assert set(edges) == set(expected)
    if next_action == "privacy_delete":
        assert not read_rows_from_db(settings, "SELECT 1 FROM raw_events WHERE source=?", (OTHER,))

    rebound = with_replacement(authority.record("supersede", previous=c), SOURCE, "second")
    before = db_snapshot(settings)
    with pytest.raises(RestoreError, match="^replacement_conflict$"):
        replay(settings, authority.publish([rebound]))
    assert db_snapshot(settings) == before


def test_cross_bundle_cycle_is_rejected_even_through_a_tombstoned_predecessor(instance):
    settings, authority = instance
    archive = raw_archive(settings)
    insert(archive)
    insert(archive, "replacement", source=OTHER)
    insert(archive, "second")
    a = authority.record("supersede")
    b = with_replacement(authority.record("supersede", source=OTHER, event="replacement", previous=a),
                         SOURCE, "second")
    c = authority.record("privacy_delete", previous=b)
    for event in (a, b, c):
        assert replay(settings, authority.publish([event]))["startup"]["status"] == "ready"
    repeated = authority.record("supersede", previous=c)
    assert replay(settings, authority.publish([repeated]))["records_applied"] == 1
    assert read_rows_from_db(settings, "SELECT lifecycle FROM source_restore_guards WHERE source_event_id=?",
                             (EVENT,)) == [("tombstoned",)]
    cycle = with_replacement(authority.record("supersede", event="second", previous=repeated), SOURCE, EVENT)
    before = db_snapshot(settings)
    with pytest.raises(RestoreError, match="^replacement_cycle$"):
        replay(settings, authority.publish([cycle]))
    assert db_snapshot(settings) == before


def test_online_replacement_history_is_shared_with_restore(instance):
    from serein.source_lifecycle import LifecycleError

    settings, authority = instance
    settings = replace(settings, source_lifecycle=True)
    archive = raw_archive(settings)
    a_id = insert(archive, text=SHORT)["id"]
    b_id = insert(archive, "replacement", text="replacement fixture")["id"]
    c_id = insert(archive, "second", text="second replacement")["id"]
    online = online_request("supersede", a_id, b_id)
    receipt, replayed = record(settings, online)
    assert not replayed
    a = authority.record("privacy_delete", event="replacement")
    assert replay(settings, authority.publish([a]))["startup"]["status"] == "ready"
    assert record(settings, online) == (receipt, True)
    assert not record(settings, {**online, "operation_id": "repeat-original-edge"})[1]
    rebind = {**online, "operation_id": "rebind-original-edge",
              "replacement_source_event_id": "second", "replacement_raw_id": c_id}
    with pytest.raises(LifecycleError, match="^replacement_conflict$"):
        record(settings, rebind)
    b = authority.record("privacy_delete", previous=a)
    assert replay(settings, authority.publish([b]))["startup"]["status"] == "ready"
    assert read_rows_from_db(settings, "SELECT * FROM source_lifecycle_replacements") == [
        (SOURCE, EVENT, SOURCE, "replacement")]
    assert read_rows_from_db(settings, "SELECT source_event_id FROM lifecycle_active_raw_events") == [("second",)]


def test_replacement_validation_has_a_depth_limit():
    from serein.core import source_state

    identity = (SOURCE, "start")
    edge = (SOURCE, "0")
    graph = {(SOURCE, str(i)): (SOURCE, str(i + 1)) for i in range(source_state._MAX_REPLACEMENT_DEPTH)}
    with pytest.raises(source_state.ReplacementError, match="^replacement_depth_exceeded$"):
        source_state.check_replacement(identity, edge, edge, edge_of=graph.get, is_active=lambda _: True)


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
