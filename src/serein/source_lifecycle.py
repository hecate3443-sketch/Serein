"""Phase 4E-A receiver for an already archived V4 canonical message."""

from contextlib import ExitStack
import json
import re
import sqlite3

from .core.source_state import (
    ReplacementError, check_replacement, ensure_tombstone_trigger, raw_lifecycle, remember_replacement,
    source_replacement,
)
from .core.store import Store, digest, encode, now
from .extensions.pipeline_config import pipeline_lock
from .source_dependencies import Dependencies, DependenciesUnproven, unproven_legacy_pipeline


DOMAIN = "serein-source-lifecycle-v1"
ACTIONS = {"hide": "hidden", "supersede": "superseded", "privacy_delete": "tombstoned"}
FIELDS = {"version", "operation_id", "action", "source", "source_event_id", "raw_id"}
REPLACEMENT_FIELDS = {"replacement_source_event_id", "replacement_raw_id"}
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/@-]{0,159}")
V4_SOURCE = re.compile(r"v4:[A-Za-z0-9][A-Za-z0-9._:-]{0,76}")


class LifecycleError(ValueError):
    def __init__(self, status, reason):
        self.status = status
        self.reason = reason
        super().__init__(reason)


def _read_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def _identifier(value, pattern=IDENTIFIER):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def tombstone_id(source, source_event_id):
    return "tombstone_" + digest(DOMAIN + "\0tombstone\0" + encode([source, source_event_id]))


def _raw_id(value):
    return type(value) is int and 0 < value < 2**63


def parse_request(body):
    try:
        request = json.loads(body.decode("utf-8"), object_pairs_hook=_read_object)
    except (ValueError, RecursionError):
        raise LifecycleError(400, "invalid_request") from None
    if not isinstance(request, dict):
        raise LifecycleError(400, "invalid_request")
    action = request.get("action")
    if not isinstance(action, str) or action not in ACTIONS:
        raise LifecycleError(400, "invalid_request")
    wants_replacement = action == "supersede"
    expected = FIELDS | REPLACEMENT_FIELDS if wants_replacement else FIELDS
    if (request.keys() != expected
            or type(request["version"]) is not int or request["version"] != 1
            or not _identifier(request["operation_id"])
            or not _identifier(request["source"], V4_SOURCE)
            or not _identifier(request["source_event_id"]) or not _raw_id(request["raw_id"])):
        raise LifecycleError(400, "invalid_request")
    if wants_replacement and (not _identifier(request["replacement_source_event_id"])
                              or not _raw_id(request["replacement_raw_id"])):
        raise LifecycleError(400, "invalid_request")
    return request


def _identity(request, *, replacement=False):
    prefix = "replacement_" if replacement else ""
    return {"source": request["source"], "source_event_id": request[prefix + "source_event_id"],
            "raw_id": request[prefix + "raw_id"]}


def _raw_row(conn, identity, *, body=True):
    if not conn.execute("SELECT 1 FROM main.sqlite_master WHERE type='table' AND name='raw_events'").fetchone():
        return None
    columns = "*" if body else "1"
    return conn.execute(f"SELECT {columns} FROM raw_events WHERE source=? AND source_event_id=? AND id=?",
                        (identity["source"], identity["source_event_id"], identity["raw_id"])).fetchone()


def _receipt(conn, key, fingerprint, *, privacy_identity=None):
    existing = conn.execute(
        "SELECT request_sha256,receipt_json FROM source_lifecycle_operations WHERE operation_key=?", (key,)
    ).fetchone()
    if existing is None:
        return None
    if existing["request_sha256"] != fingerprint:
        raise LifecycleError(409, "operation_conflict")
    if privacy_identity is not None and unproven_legacy_pipeline(conn, identity=privacy_identity):
        # Older versions could acknowledge a deletion after losing its lineage.
        # A retry cannot turn that historical receipt into proof of erasure.
        raise LifecycleError(503, "pipeline_dependencies_unproven")
    return existing["receipt_json"]


_RESTORABLE_JOURNAL_MODES = {"wal", "truncate", "persist", "memory", "off"}


def _prepare_privacy_store(store):
    from .recall.lifecycle import close_monitors
    conn = store.conn
    previous = str(conn.execute("PRAGMA main.journal_mode").fetchone()[0]).lower()
    close_monitors(store.path)
    # A persistent rollback journal could keep the old pages live. A WAL
    # also lacks a crash-atomic commit with attached SQLite databases.
    if previous != "delete" and str(conn.execute("PRAGMA main.journal_mode=DELETE").fetchone()[0]).lower() != "delete":
        raise LifecycleError(503, "cleanup_unavailable")
    conn.execute("PRAGMA main.synchronous=FULL")
    conn.execute("PRAGMA main.secure_delete=ON")
    return previous


def _restore_journal_mode(conn, previous):
    if previous not in _RESTORABLE_JOURNAL_MODES or conn.in_transaction:
        return
    try:
        conn.execute(f"PRAGMA main.journal_mode={previous.upper()}")
    except sqlite3.Error:
        pass


def _precheck_privacy_delete(store, settings, identity):
    conn = store.conn
    raw = _raw_row(conn, identity)
    if raw is None:
        raise LifecycleError(404, "target_not_found")
    if settings.source.get("system") == identity["source"]:
        raise LifecycleError(503, "cleanup_unavailable")
    try:
        dependencies = Dependencies(conn, raw)
        dependencies.discover()
        dependencies.require_pipeline_proof(erase=True)
        dependencies.check_retained_containers()
        from .recall.source_cleanup import _paths
        _paths(store, settings)
    except DependenciesUnproven as exc:
        raise LifecycleError(503, str(exc)) from None
    except (OSError, sqlite3.Error, ValueError):
        raise LifecycleError(503, "cleanup_unavailable") from None


def _change_state(conn, identity, replacement, lifecycle, tombstone, timestamp):
    cursor = conn.execute(
        "INSERT INTO source_lifecycle_sources(raw_id,source,source_event_id,lifecycle,replacement_raw_id,"
        "replacement_source_event_id,tombstone_id,occurred_at) VALUES (?,?,?,?,?,?,?,?) "
        "ON CONFLICT(raw_id) DO UPDATE SET lifecycle=excluded.lifecycle,"
        "replacement_raw_id=excluded.replacement_raw_id,replacement_source_event_id=excluded.replacement_source_event_id,"
        "tombstone_id=excluded.tombstone_id,occurred_at=excluded.occurred_at "
        "WHERE source_lifecycle_sources.source=excluded.source "
        "AND source_lifecycle_sources.source_event_id=excluded.source_event_id",
        (identity["raw_id"], identity["source"], identity["source_event_id"], lifecycle,
         replacement["raw_id"] if replacement else None, replacement["source_event_id"] if replacement else None,
         tombstone, timestamp),
    )
    if cursor.rowcount != 1:
        raise LifecycleError(409, "target_unavailable")


def record(settings, request):
    """Return the exact stored response bytes as text, and whether it was replayed."""
    if not settings.writable or not settings.source_lifecycle:
        raise LifecycleError(404, "receiver_disabled")
    action = request["action"]
    identity = _identity(request)
    replacement = _identity(request, replacement=True) if action == "supersede" else None
    operation_key = digest(DOMAIN + "\0operation\0" + encode([request["source"], request["operation_id"]]))
    fingerprint = digest(DOMAIN + "\0request\0" + encode(request))
    erase = action == "privacy_delete"
    stable = identity["source"], identity["source_event_id"]
    privacy_identity = stable if erase else None

    with Store(settings.database) as store, ExitStack() as locks:
        conn = store.conn
        cached = _receipt(conn, operation_key, fingerprint, privacy_identity=privacy_identity)
        if cached is not None:
            return cached, True
        previous_journal_mode = None
        if erase:
            _precheck_privacy_delete(store, settings, identity)
            previous_journal_mode = _prepare_privacy_store(store)
        else:
            # Retiring a batch rewrites its row. Scrub the previous cell so
            # that a later privacy deletion cannot leave its retired copy.
            conn.execute("PRAGMA main.secure_delete=ON")

        try:
            with store.transaction(immediate=True):
                cached = _receipt(conn, operation_key, fingerprint, privacy_identity=privacy_identity)
                if cached is not None:
                    return cached, True
                raw = _raw_row(conn, identity)
                if raw is None:
                    raise LifecycleError(404, "target_not_found")
                state = raw_lifecycle(conn, *stable)
                existing_edge = source_replacement(conn, stable) if erase or replacement else None
                edge = existing_edge
                repeated = False
                if replacement:
                    edge = replacement["source"], replacement["source_event_id"]
                    repeated = edge == existing_edge
                    check_replacement(
                        stable, edge, existing_edge, edge_of=lambda key: source_replacement(conn, key),
                        is_active=lambda key: raw_lifecycle(conn, *key) == "active"
                        and _raw_row(conn, replacement, body=False) is not None,
                    )
                    if repeated and _raw_row(conn, replacement, body=False) is None and not conn.execute(
                        "SELECT 1 FROM source_lifecycle_sources WHERE raw_id=? "
                        "AND replacement_source_event_id=? AND replacement_raw_id=?",
                        (identity["raw_id"], replacement["source_event_id"], replacement["raw_id"]),
                    ).fetchone():
                        raise LifecycleError(409, "replacement_unavailable")
                if not erase and state != "active" and not (
                    action == "hide" and state == "hidden" or repeated and state == "superseded"
                ):
                    raise LifecycleError(409, "target_unavailable")

                if erase and settings.source.get("system") == identity["source"]:
                    raise LifecycleError(503, "cleanup_unavailable")
                locks.enter_context(pipeline_lock(settings.database))
                if erase and str(conn.execute("PRAGMA main.journal_mode").fetchone()[0]).lower() != "delete":
                    raise LifecycleError(503, "cleanup_unavailable")
                if erase:
                    ensure_tombstone_trigger(conn)
                dependencies = Dependencies(conn, raw)
                dependencies.discover()
                dependencies.persist_pipeline_proof(erase=erase)
                affected = dependencies.documents | dependencies.works
                timestamp = now()
                tombstone = tombstone_id(identity["source"], identity["source_event_id"]) if erase else None
                if edge is not None:
                    remember_replacement(conn, stable, edge)
                _change_state(conn, identity, replacement, ACTIONS[action], tombstone, timestamp)
                conn.executemany(
                    "INSERT OR IGNORE INTO source_lifecycle_documents VALUES (?,?)",
                    ((key, identity["raw_id"]) for key in sorted(affected)),
                )
                if erase:
                    from .recall.index_safety import _lock as index_lock
                    from .recall.source_cleanup import purge_indexes
                    locks.enter_context(index_lock(settings.database))
                    dependencies.erase(timestamp)
                    purge_indexes(store, settings, dependencies)
                else:
                    dependencies.retire_pipeline(erase=False)

                payload = {
                    "status": "recorded", "operation_id": request["operation_id"], "action": action,
                    "target": identity, "replacement": replacement,
                    "affected_document_ids": sorted(affected), "tombstone_id": tombstone,
                    "scope": "active_store",
                }
                receipt = encode({**payload, "receipt_digest": digest(DOMAIN + "\0" + encode(payload))})
                conn.execute(
                    "INSERT INTO source_lifecycle_operations VALUES (?,?,?,?,?,?)",
                    (operation_key, fingerprint, action, identity["raw_id"], receipt, timestamp),
                )
            return receipt, False
        except ReplacementError as exc:
            raise LifecycleError(409, str(exc)) from None
        except DependenciesUnproven as exc:
            raise LifecycleError(503, str(exc)) from None
        finally:
            if erase:
                _restore_journal_mode(conn, previous_journal_mode)
