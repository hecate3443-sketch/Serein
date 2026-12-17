"""Managed local search index generation manifests and fail-closed startup verification."""

from collections import Counter
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
from types import SimpleNamespace
from uuid import uuid4

from .core.source_state import active_document_clause, inactive_document_ids
from .core.store import digest, encode
from .recall.index import APPLICATION_ID, check_index, content_stamp, remember_deleted, tokens
from .restore_manifest import (
    GENESIS,
    HEX,
    IDENTIFIER,
    MAX_SEQ,
    SEQ,
    RestoreError,
    _bounded_bytes,
    _canonical_json,
    _matches,
    _open_descriptor,
)
from .restore_sqlite import inspect_journal


INDEX_MANIFEST_VERSION = 1
INDEX_MANIFEST_KIND = "serein_index_generation"
MAX_INDEX_MANIFEST_BYTES = 4096
INDEX_MANIFEST_FIELDS = {
    "manifest_version",
    "kind",
    "generation_id",
    "lineage",
    "ledger_id",
    "epoch",
    "applied_seq",
    "applied_hash",
    "index",
}
INDEX_FILE_FIELDS = {"filename", "sha256", "size_bytes"}
_SIDECAR_SUFFIXES = ("-wal", "-shm", "-journal")


def manifest_path(index_path):
    path = Path(index_path)
    return path.with_name(path.name + ".generation.json")


def _lstat_if_exists(path):
    try:
        return Path(path).lstat()
    except FileNotFoundError:
        return None


def _is_link_or_junction(path):
    info = _lstat_if_exists(path)
    if info is None:
        return False
    if stat.S_ISLNK(info.st_mode):
        return True
    isjunction = getattr(os.path, "isjunction", None)
    return bool(isjunction and isjunction(path))


def _has_linked_component(path):
    current = Path(os.path.abspath(path))
    for candidate in (current, *current.parents):
        if _is_link_or_junction(candidate):
            return True
    return False


def _is_ordinary_file(path):
    info = _lstat_if_exists(path)
    if info is None:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        return None
    return info


def _has_sidecars(path):
    path = Path(path)
    return any(_lstat_if_exists(path.with_name(path.name + suffix)) is not None for suffix in _SIDECAR_SUFFIXES)


def _stream_sha256_file(path):
    path = Path(path)
    before_lstat = _is_ordinary_file(path)
    if before_lstat is None:
        raise RestoreError("index_generation_mismatch")
    hasher = hashlib.sha256()
    total = 0
    try:
        with os.fdopen(_open_descriptor(path), "rb") as file:
            before = os.fstat(file.fileno())
            if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
                    or not os.path.samestat(before, before_lstat)):
                raise RestoreError("index_generation_mismatch")
            while True:
                chunk = file.read(65536)
                if not chunk:
                    break
                hasher.update(chunk)
                total += len(chunk)
            after = os.fstat(file.fileno())
            after_lstat = _is_ordinary_file(path)
            if (after_lstat is None
                    or not os.path.samestat(before, after)
                    or not os.path.samestat(after, after_lstat)
                    or (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns)
                    or total != after.st_size):
                raise RestoreError("index_generation_mismatch")
    except RestoreError:
        raise
    except OSError:
        raise RestoreError("index_generation_mismatch") from None
    return total, hasher.hexdigest()


def _unverified_config_blocker(settings, conn):
    if (settings.embedding or settings.background or settings.source
            or any(settings.recall.get(key) for key in ("routing_file", "germany_policy_file"))):
        return "unverified_derived_storage"
    from .deployment import read_from_store
    saved = read_from_store(SimpleNamespace(conn=conn))
    if saved["assignments"].get("embedding") or any(
            saved["recall"].get(key) for key in ("routing_file", "germany_policy_file")):
        return "unverified_derived_storage"
    return None


def _oauth_schema_only(path):
    journal = inspect_journal(path)
    with closing(sqlite3.connect(journal.readonly_uri(), uri=True, timeout=0)) as conn:
        tables = {row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table','view','trigger')"
        )}
    journal.unchanged()
    return tables == {"oauth_clients", "oauth_codes", "oauth_grants", "oauth_meta"}


def _confirmed_deleted_ids(conn):
    ids = {row[0] for row in conn.execute("SELECT id FROM documents WHERE lifecycle='deleted'")}
    ids.update(row[0] for row in conn.execute(
        "SELECT t.document_id FROM deletions t LEFT JOIN documents d ON d.id=t.document_id WHERE d.id IS NULL"
    ))
    return ids


def _restricted_document_ids(conn):
    return _confirmed_deleted_ids(conn) | inactive_document_ids(conn)


def _index_contains_restricted(index_path, restricted_ids):
    uri = Path(index_path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=0)) as idx:
        check_index(idx)
        if not restricted_ids:
            return False
        tables = {row[0] for row in idx.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        checks = (
            ("documents", "id"),
            ("terms", "id"),
            ("vectors", "id"),
            ("passages", "document_id"),
            ("passage_owners", "document_id"),
            ("entity_observations", "document_id"),
        )
        for table, column in checks:
            if table not in tables:
                continue
            for (doc_id,) in idx.execute(f"SELECT {column} FROM {table}"):
                if doc_id in restricted_ids:
                    return True
    return False


def _read_manifest_file(path):
    info = _is_ordinary_file(path)
    if info is None:
        raise RestoreError("index_generation_mismatch")
    try:
        with os.fdopen(_open_descriptor(path), "rb") as file:
            before = os.fstat(file.fileno())
            if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
                    or not os.path.samestat(before, info)):
                raise RestoreError("index_generation_mismatch")
            data = _bounded_bytes(file, MAX_INDEX_MANIFEST_BYTES, "index_manifest")
            after = os.fstat(file.fileno())
            after_lstat = _is_ordinary_file(path)
            if (after_lstat is None
                    or not os.path.samestat(before, after)
                    or not os.path.samestat(after, after_lstat)
                    or (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns)):
                raise RestoreError("index_generation_mismatch")
    except RestoreError:
        raise
    except OSError:
        raise RestoreError("index_generation_mismatch") from None
    parsed = _canonical_json(data, "index_manifest")
    if not isinstance(parsed, dict) or parsed.keys() != INDEX_MANIFEST_FIELDS:
        raise RestoreError("index_generation_mismatch")
    if (type(parsed["manifest_version"]) is not int or parsed["manifest_version"] != INDEX_MANIFEST_VERSION
            or parsed["kind"] != INDEX_MANIFEST_KIND
            or not all(_matches(IDENTIFIER, parsed[k]) for k in ("generation_id", "lineage", "ledger_id", "epoch"))
            or not _matches(SEQ, parsed["applied_seq"]) or int(parsed["applied_seq"]) > MAX_SEQ
            or not _matches(HEX, parsed["applied_hash"])
            or (parsed["applied_seq"] == "0") != (parsed["applied_hash"] == GENESIS)):
        raise RestoreError("index_generation_mismatch")
    file_obj = parsed["index"]
    if (not isinstance(file_obj, dict) or file_obj.keys() != INDEX_FILE_FIELDS
            or not isinstance(file_obj["filename"], str) or not file_obj["filename"]
            or Path(file_obj["filename"]).name != file_obj["filename"]
            or not _matches(HEX, file_obj["sha256"])
            or type(file_obj["size_bytes"]) is not int or file_obj["size_bytes"] < 0):
        raise RestoreError("index_generation_mismatch")
    return parsed, digest(data)


def check_index_blocker(settings, conn, cursor=None, *, expected_watermark=None):
    """Fail-closed check of derived storage and sealed local search index generation."""
    try:
        blocker = _unverified_config_blocker(settings, conn)
        if blocker:
            return blocker
        db = settings.database.resolve(strict=True)
        allowed = {db.name + suffix for suffix in (
            "", "-wal", "-shm", "-journal", ".lifecycle-restore.lock", ".pipeline-execution.lock",
            ".embedding-index.lock")}
        allowed.add(db.with_suffix(".scene-jobs.lock").name)
        oauth = db.with_name(db.stem + ".oauth.db")
        if oauth.exists() and not oauth.is_symlink() and oauth.is_file() and _oauth_schema_only(oauth):
            allowed.update(oauth.name + suffix for suffix in ("", "-wal", "-shm", "-journal"))
        if settings.config_file is not None and settings.config_file.parent == db.parent:
            allowed.add(settings.config_file.name)

        gen_row = conn.execute("SELECT * FROM source_restore_index_generations WHERE singleton=1").fetchone()
        if settings.index is None:
            if gen_row is not None:
                return "index_generation_missing"
        else:
            index_path = Path(settings.index)
            if gen_row is None:
                return "unverified_derived_storage"
            if expected_watermark is not None:
                watermark = expected_watermark
            elif cursor is not None:
                watermark = (
                    cursor["lineage"],
                    cursor["ledger_id"],
                    cursor["epoch"],
                    cursor["applied_seq"],
                    cursor["applied_hash"],
                )
            else:
                return "cursor_missing"
            stored_watermark = (
                gen_row["lineage"],
                gen_row["ledger_id"],
                gen_row["epoch"],
                gen_row["applied_seq"],
                gen_row["applied_hash"],
            )
            if stored_watermark != watermark:
                return "index_generation_stale"

            if _has_linked_component(index_path) or _is_ordinary_file(index_path) is None or index_path.resolve() == db:
                return "index_generation_mismatch"
            if _has_sidecars(index_path) or index_path.name != gen_row["index_filename"]:
                return "index_generation_mismatch"

            mpath = manifest_path(index_path)
            if _has_linked_component(mpath):
                return "index_generation_mismatch"
            try:
                manifest, actual_manifest_sha = _read_manifest_file(mpath)
            except RestoreError:
                return "index_generation_mismatch"
            if (actual_manifest_sha != gen_row["manifest_sha256"]
                    or manifest["generation_id"] != gen_row["generation_id"]
                    or (manifest["lineage"], manifest["ledger_id"], manifest["epoch"],
                        int(manifest["applied_seq"]), manifest["applied_hash"]) != watermark
                    or manifest["index"]["filename"] != gen_row["index_filename"]
                    or manifest["index"]["sha256"] != gen_row["index_sha256"]
                    or manifest["index"]["size_bytes"] != gen_row["index_size_bytes"]):
                return "index_generation_mismatch"

            try:
                size_bytes, index_sha = _stream_sha256_file(index_path)
            except RestoreError:
                return "index_generation_mismatch"
            if (size_bytes, index_sha) != (gen_row["index_size_bytes"], gen_row["index_sha256"]):
                return "index_generation_mismatch"

            if _index_contains_restricted(index_path, _restricted_document_ids(conn)):
                return "index_contains_restricted_document"

            index_dir = index_path.resolve().parent
            if index_dir == db.parent:
                allowed.add(index_path.name)
                allowed.add(mpath.name)
            else:
                index_allowed = {index_path.name, mpath.name}
                for entry in index_dir.iterdir():
                    if entry.name not in index_allowed or _is_link_or_junction(entry) or not entry.is_file():
                        return "unverified_derived_storage"

        for entry in db.parent.iterdir():
            if entry.name == "sqlite-tmp" and not _is_link_or_junction(entry) and entry.is_dir() and not any(entry.iterdir()):
                continue
            if entry.name not in allowed or _is_link_or_junction(entry) or not entry.is_file():
                return "unverified_derived_storage"
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        return "derived_storage_unverified"
    return None


def _fsync_file(path):
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_BINARY", 0))
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _cleanup_staging(staged_index, staged_manifest):
    targets = [
        staged_index,
        staged_manifest,
        *(staged_index.with_name(staged_index.name + suffix) for suffix in _SIDECAR_SUFFIXES),
    ]
    for tmp in targets:
        if _lstat_if_exists(tmp) is not None:
            tmp.unlink(missing_ok=True)


def build_sealed_index(settings, conn, cursor):
    """Rebuild a clean local search index from the locked canonical snapshot and seal its manifest."""
    if settings.index is None:
        raise RestoreError("index_not_configured")
    if _unverified_config_blocker(settings, conn):
        raise RestoreError("unverified_derived_storage")

    db = settings.database.resolve(strict=True)
    index_path = Path(settings.index)
    mpath = manifest_path(index_path)
    if _has_linked_component(index_path) or _has_linked_component(mpath):
        raise RestoreError("index_path_invalid")
    parent = index_path.parent
    if parent.exists():
        if _is_link_or_junction(parent) or not parent.is_dir():
            raise RestoreError("index_path_invalid")
    else:
        parent.mkdir(parents=True, exist_ok=True)
    if _has_linked_component(index_path) or _has_linked_component(mpath):
        raise RestoreError("index_path_invalid")
    resolved_index = parent.resolve() / index_path.name
    resolved_manifest = parent.resolve() / mpath.name
    if resolved_index == db or resolved_manifest == db:
        raise RestoreError("index_path_invalid")
    for target in (resolved_index, resolved_manifest):
        info = _lstat_if_exists(target)
        if info is not None and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1):
            raise RestoreError("index_path_invalid")
    for suffix in _SIDECAR_SUFFIXES:
        sidecar = resolved_index.with_name(resolved_index.name + suffix)
        info = _lstat_if_exists(sidecar)
        if info is not None and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1):
            raise RestoreError("index_path_invalid")

    generation_id = "gen_" + uuid4().hex
    staged_index = resolved_index.with_name(f".{resolved_index.name}.{generation_id}.tmp")
    staged_manifest = resolved_manifest.with_name(f".{resolved_manifest.name}.{generation_id}.tmp")
    counts = Counter()
    confirmed_deleted = _confirmed_deleted_ids(conn)
    restricted = confirmed_deleted | inactive_document_ids(conn)
    active_clause = active_document_clause(conn, "d.id")

    try:
        with staged_index.open("xb"):
            pass
        idx = sqlite3.connect(staged_index, isolation_level=None)
        try:
            idx.executescript(f"""
                PRAGMA application_id={APPLICATION_ID};
                PRAGMA user_version=1;
                PRAGMA journal_mode=DELETE;
                PRAGMA synchronous=FULL;
                PRAGMA secure_delete=ON;
                CREATE TABLE documents(id TEXT PRIMARY KEY, kind TEXT NOT NULL, stamp TEXT NOT NULL);
                CREATE VIRTUAL TABLE terms USING fts5(id UNINDEXED, title, body);
                CREATE TABLE vectors(id TEXT PRIMARY KEY, embedding TEXT NOT NULL, dimension INTEGER NOT NULL);
                CREATE TABLE settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            """)
            idx.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                "SELECT d.id, d.kind, d.revision, r.title, r.body_md, r.metadata_json "
                "FROM documents d JOIN revisions r ON r.document_id=d.id AND r.number=d.revision "
                f"WHERE d.lifecycle!='deleted' AND {active_clause} ORDER BY d.id"
            ).fetchall()
            for row in rows:
                doc = {
                    "id": row["id"],
                    "kind": row["kind"],
                    "revision": row["revision"],
                    "title": row["title"],
                    "body_md": row["body_md"],
                    "metadata": json.loads(row["metadata_json"]),
                }
                idx.execute("INSERT INTO documents VALUES (?,?,?)", (doc["id"], doc["kind"], content_stamp(doc)))
                idx.execute("INSERT INTO terms VALUES (?,?,?)",
                            (doc["id"], " ".join(tokens(doc["title"] or "")), " ".join(tokens(doc["body_md"]))))
                counts[doc["kind"]] += 1
            remember_deleted(idx, confirmed_deleted)
            idx.execute("INSERT INTO settings VALUES ('build_counts',?)", (encode(dict(counts)),))
            idx.commit()
            idx.execute("VACUUM")
        finally:
            idx.close()

        if _has_sidecars(staged_index):
            raise RestoreError("index_rebuild_failed")
        if _index_contains_restricted(staged_index, restricted):
            raise RestoreError("index_contains_restricted_document")
        size_bytes, index_sha = _stream_sha256_file(staged_index)

        manifest = {
            "manifest_version": INDEX_MANIFEST_VERSION,
            "kind": INDEX_MANIFEST_KIND,
            "generation_id": generation_id,
            "lineage": cursor["lineage"],
            "ledger_id": cursor["ledger_id"],
            "epoch": cursor["epoch"],
            "applied_seq": str(cursor["applied_seq"]),
            "applied_hash": cursor["applied_hash"],
            "index": {
                "filename": resolved_index.name,
                "sha256": index_sha,
                "size_bytes": size_bytes,
            },
        }
        manifest_bytes = encode(manifest).encode("utf-8")
        manifest_sha = digest(manifest_bytes)
        with staged_manifest.open("xb") as file:
            file.write(manifest_bytes)
            file.flush()
            os.fsync(file.fileno())
        _fsync_file(staged_index)

        for suffix in _SIDECAR_SUFFIXES:
            sidecar = resolved_index.with_name(resolved_index.name + suffix)
            if _lstat_if_exists(sidecar) is not None:
                sidecar.unlink()
        os.replace(staged_index, resolved_index)
        os.replace(staged_manifest, resolved_manifest)
    except RestoreError:
        _cleanup_staging(staged_index, staged_manifest)
        raise
    except (OSError, sqlite3.Error, ValueError, TypeError):
        _cleanup_staging(staged_index, staged_manifest)
        raise RestoreError("index_rebuild_failed") from None
    except BaseException:
        _cleanup_staging(staged_index, staged_manifest)
        raise

    return {
        "generation_id": generation_id,
        "manifest_sha256": manifest_sha,
        "index_filename": resolved_index.name,
        "index_sha256": index_sha,
        "index_size_bytes": size_bytes,
        "documents": sum(counts.values()),
    }
