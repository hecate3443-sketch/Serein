"""Offline, stable-identity replay into the Serein main database."""

from contextlib import ExitStack, closing, contextmanager
from contextvars import ContextVar
import sqlite3
from types import SimpleNamespace

from .core.source_state import RAW_LIFECYCLE_TRIGGERS, RESTORE_GUARD_TRIGGERS, STATE_ORDER
from .core.store import now, restore_schema
from .file_lock import exclusive_lock
from .restore_manifest import GENESIS, RestoreError, read_bundle, read_head
from .restore_sqlite import inspect_journal
from .source_dependencies import Dependencies, DependenciesUnproven, unproven_legacy_pipeline
from .source_lifecycle import ACTIONS


_STOPPED = "SERVICES_STOPPED"
_ADMISSION = ContextVar("restore_business_admission", default=None)
_REQUIRED = {
    "source_restore_cursor": "table", "source_restore_receipts": "table",
    "source_restore_guards": "table", "source_restore_documents": "table",
    "source_lifecycle_sources": "table", "source_lifecycle_documents": "table",
    "source_lifecycle_operations": "table", "lifecycle_active_raw_events": "view",
    "lifecycle_raw_audit": "view",
}
_RECORD_RECEIPT_FIELDS = ("ledger_id", "epoch", "record_hash", "source", "source_event_id",
                          "operation_id", "request_fingerprint", "action")


def _config(settings):
    if settings.restore is None:
        raise RestoreError("restore_disabled")
    return settings.restore


def _journal(settings):
    try:
        return inspect_journal(settings.database.resolve(strict=True))
    except FileNotFoundError:
        raise RestoreError("database_missing") from None
    except (OSError, RuntimeError):
        raise RestoreError("database_unavailable") from None


@contextmanager
def _database(settings, *, writable=False, journal=None):
    try:
        journal = _journal(settings) if journal is None else journal
        uri = journal.path.as_uri() + "?mode=rw" if writable else journal.readonly_uri()
        journal.unchanged()
        with closing(sqlite3.connect(uri, uri=True, timeout=0, isolation_level=None)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys=ON")
            if not writable:
                conn.execute("BEGIN")
            yield conn
            if not writable:
                journal.unchanged()
    except OSError:
        raise RestoreError("database_unavailable") from None
    except sqlite3.Error as exc:
        if (getattr(exc, "sqlite_errorcode", 0) & 255) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise RestoreError("database_busy") from None
        raise RestoreError("database_unavailable") from None


def _check_schema(conn):
    if (conn.execute("PRAGMA main.user_version").fetchone()[0] != 11
            or conn.execute("PRAGMA main.application_id").fetchone()[0] != 0x53524E31):
        raise RestoreError("schema_v11_required")
    schema = {row["name"]: row for row in conn.execute("SELECT name,type,sql FROM main.sqlite_master")}
    if any(name not in schema or schema[name]["type"] != kind for name, kind in _REQUIRED.items()):
        raise RestoreError("schema_v11_incomplete")
    for statement in restore_schema():
        _, marker, definition = statement.partition("CREATE ")
        if marker:
            _, name, *_ = definition.split()
            if schema.get(name) is None or schema[name]["sql"] != marker + definition.strip().rstrip(";"):
                raise RestoreError("schema_v11_incomplete")
    if "raw_events" in schema:
        for name, sql in (RAW_LIFECYCLE_TRIGGERS | RESTORE_GUARD_TRIGGERS).items():
            expected = sql.replace(" IF NOT EXISTS", "").rstrip(";")
            if name not in schema or schema[name]["sql"] != expected:
                raise RestoreError("raw_guard_missing")
        if conn.execute("SELECT 1 FROM raw_events r JOIN ("
                        "SELECT source,source_event_id FROM source_restore_guards WHERE lifecycle='tombstoned' "
                        "UNION SELECT source,source_event_id FROM source_lifecycle_sources WHERE lifecycle='tombstoned'"
                        ") AS deleted USING(source,source_event_id) LIMIT 1").fetchone():
            raise RestoreError("tombstoned_raw_present")


def _cursor(conn, config, *, check_history=False):
    row = conn.execute("SELECT * FROM source_restore_cursor WHERE singleton=1").fetchone()
    if row is None:
        if conn.execute("SELECT 1 FROM source_restore_receipts UNION ALL "
                        "SELECT 1 FROM source_restore_guards UNION ALL "
                        "SELECT 1 FROM source_restore_documents LIMIT 1").fetchone():
            raise RestoreError("cursor_inconsistent")
        return None
    if row["lineage"] != config.lineage:
        raise RestoreError("lineage_mismatch")
    if (row["ledger_id"], row["epoch"]) != (config.ledger_id, config.epoch):
        raise RestoreError("ledger_scope_mismatch")
    if row["state"] not in ("ready", "recovering"):
        raise RestoreError("cursor_inconsistent")
    if check_history:
        seq, record_hash = _position(row)
        tip = conn.execute("SELECT seq,record_hash FROM source_restore_receipts ORDER BY seq DESC LIMIT 1").fetchone()
        if (tuple(tip) if tip else (0, GENESIS)) != (seq, record_hash):
            raise RestoreError("cursor_inconsistent")
        count = conn.execute("SELECT count(*) FROM source_restore_receipts WHERE ledger_id=? AND epoch=?",
                             (config.ledger_id, config.epoch)).fetchone()[0]
        if count != seq:
            raise RestoreError("receipt_history_incomplete")
        if conn.execute(
            "SELECT 1 FROM source_restore_receipts r LEFT JOIN source_restore_guards g USING(source,source_event_id) "
            "WHERE g.seq IS NULL OR g.seq<r.seq LIMIT 1"
        ).fetchone() or conn.execute(
            "SELECT 1 FROM source_restore_guards g LEFT JOIN source_restore_receipts r USING(seq) "
            "WHERE r.seq IS NULL OR (g.source,g.source_event_id,g.ledger_id,g.epoch,g.record_hash,g.lifecycle) "
            "!= (r.source,r.source_event_id,r.ledger_id,r.epoch,r.record_hash,r.result) LIMIT 1"
        ).fetchone() or conn.execute(
            "SELECT 1 FROM source_restore_guards g WHERE NOT EXISTS ("
            "SELECT 1 FROM source_lifecycle_pipeline_proofs p WHERE p.source=g.source "
            "AND p.source_event_id=g.source_event_id AND p.kind='complete') LIMIT 1"
        ).fetchone():
            raise RestoreError("restore_guard_inconsistent")
    return row


def _position(cursor):
    return (cursor["applied_seq"], cursor["applied_hash"]) if cursor else (0, GENESIS)


def _head_position(head):
    return int(head["seq"]), head["record_hash"]


def _check_receipt(conn, record, *, expected):
    seq = int(record["seq"])
    receipt = conn.execute("SELECT * FROM source_restore_receipts WHERE seq=?", (seq,)).fetchone()
    if expected:
        if not receipt or any(receipt[field] != record[field] for field in _RECORD_RECEIPT_FIELDS):
            raise RestoreError("ledger_fork")
        return
    if receipt:
        raise RestoreError("cursor_inconsistent")
    if conn.execute("SELECT 1 FROM source_restore_receipts WHERE source=? AND operation_id=?",
                    (record["source"], record["operation_id"])).fetchone():
        raise RestoreError("operation_conflict")


def _pending(conn, cursor, records, head):
    seq, record_hash = _position(cursor)
    end_seq, end_hash = _head_position(head)
    if seq > end_seq:
        raise RestoreError("head_behind_cursor")
    if seq == end_seq and record_hash != end_hash:
        raise RestoreError("ledger_fork")
    pending = []
    for record in records:
        already_applied = int(record["seq"]) <= seq
        _check_receipt(conn, record, expected=already_applied)
        if not already_applied:
            pending.append(record)
    if pending:
        _require_next((seq, record_hash), pending[0])
    elif (seq, record_hash) != (end_seq, end_hash):
        raise RestoreError("bundle_incomplete")
    return pending


def _require_next(position, record):
    if (position[0] + 1, position[1]) != (int(record["seq"]), record["prev_hash"]):
        raise RestoreError("cursor_chain_mismatch")


def _oauth_schema_only(path):
    # This separate database is created by the existing HTTP OAuth host.
    # Check its catalog without loading clients, grants, or token metadata.
    journal = inspect_journal(path)
    with closing(sqlite3.connect(journal.readonly_uri(), uri=True, timeout=0)) as conn:
        tables = {row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table','view','trigger')"
        )}
    journal.unchanged()
    return tables == {"oauth_clients", "oauth_codes", "oauth_grants", "oauth_meta"}


def _index_blocker(settings, conn):
    # C1-A admits an isolated main store only. A dedicated DB directory lets us
    # detect dormant or unrecognized siblings without opening derived stores.
    if (settings.index or settings.embedding or settings.background or settings.source
            or any(settings.recall.get(key) for key in ("routing_file", "germany_policy_file"))):
        return "unverified_derived_storage"
    try:
        from .deployment import read_from_store
        saved = read_from_store(SimpleNamespace(conn=conn))
        if saved["assignments"].get("embedding") or any(
                saved["recall"].get(key) for key in ("routing_file", "germany_policy_file")):
            return "unverified_derived_storage"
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
        for entry in db.parent.iterdir():
            if entry.name == "sqlite-tmp" and not entry.is_symlink() and entry.is_dir() and not any(entry.iterdir()):
                continue
            if entry.name not in allowed or entry.is_symlink() or not entry.is_file():
                return "unverified_derived_storage"
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        return "derived_storage_unverified"
    return None


def _readiness(settings, conn, cursor, head):
    if cursor is None:
        return "cursor_missing"
    seq, record_hash = _position(cursor)
    end_seq, end_hash = _head_position(head)
    if seq < end_seq:
        return "cursor_behind_head"
    if seq > end_seq:
        return "head_behind_cursor"
    if record_hash != end_hash:
        return "ledger_fork"
    if cursor["state"] != "ready":
        return "recovery_incomplete"
    if unproven_legacy_pipeline(conn):
        return "pipeline_dependencies_unproven"
    return _index_blocker(settings, conn)


def require_ready(settings):
    if settings.restore is None:
        return
    head = read_head(settings)
    with _database(settings) as conn:
        _check_schema(conn)
        cursor = _cursor(conn, settings.restore, check_history=True)
        reason = _readiness(settings, conn, cursor, head)
    if reason:
        raise RestoreError(reason)


def _restore_lock(settings):
    return exclusive_lock(str(settings.database.resolve()) + ".lifecycle-restore.lock")


@contextmanager
def _maintenance_locks(settings, *, replay=False):
    with ExitStack() as stack:
        try:
            stack.enter_context(_restore_lock(settings))
            if replay:
                from .compat.jobs import scene_job_lock
                from .extensions.pipeline_config import pipeline_lock
                from .recall.index_safety import _lock as index_lock
                stack.enter_context(pipeline_lock(settings.database))
                stack.enter_context(index_lock(settings.database))
                stack.enter_context(scene_job_lock(settings))
        except (RuntimeError, OSError):
            raise RestoreError("maintenance_lock_unavailable") from None
        yield


@contextmanager
def business_session(settings, *, reuse=False):
    if settings.restore is None:
        yield
        return
    # CLI MCP assembly and its async lifespan share one OS lock. The lease
    # also becomes invalid in any task that inherited this context on shutdown.
    lease = _ADMISSION.get()
    require_ready(settings)
    if reuse and lease is not None and lease.active and lease.settings is settings:
        yield
        return
    with _maintenance_locks(settings):
        require_ready(settings)
        lease = SimpleNamespace(settings=settings, active=True)
        token = _ADMISSION.set(lease)
        try:
            yield
        finally:
            lease.active = False
            _ADMISSION.reset(token)


def status(settings):
    if settings.restore is None:
        return {"status": "disabled"}
    result = {"status": "blocked"}
    try:
        with _database(settings) as conn:
            _check_schema(conn)
            cursor = _cursor(conn, settings.restore, check_history=True)
            if cursor:
                result["cursor"] = {k: cursor[k] for k in (
                    "lineage", "ledger_id", "epoch", "applied_hash", "state")}
                result["cursor"]["applied_seq"] = str(cursor["applied_seq"])
            head = read_head(settings)
            result["head"] = {k: head[k] for k in ("ledger_id", "epoch", "seq", "record_hash", "key_id")}
            reason = _readiness(settings, conn, cursor, head)
            if reason:
                result["reason"] = reason
            else:
                result["status"] = "ready"
    except RestoreError as exc:
        result["reason"] = str(exc)
    return result


def _inputs(settings, bundle):
    config = _config(settings)
    head = read_head(settings)
    return head, read_bundle(bundle, config, head)


def verify(settings, bundle):
    head, records = _inputs(settings, bundle)
    with _database(settings) as conn:
        _, pending = _plan(conn, settings, records, head)
        blocker = "pipeline_dependencies_unproven" if unproven_legacy_pipeline(conn) else _index_blocker(settings, conn)
    return {"status": "verified", "pending": len(pending), "head_seq": head["seq"],
            "startup_blocker": blocker}


def _put_cursor(conn, config, seq, record_hash, *, last):
    conn.execute(
        "INSERT INTO source_restore_cursor VALUES (1,?,?,?,?,?,?,?) "
        "ON CONFLICT(singleton) DO UPDATE SET applied_seq=excluded.applied_seq, "
        "applied_hash=excluded.applied_hash, state=excluded.state, updated_at=excluded.updated_at",
        (config.lineage, config.ledger_id, config.epoch, seq, record_hash,
         "ready" if last else "recovering", now()),
    )


def _stored_state(conn, identity):
    rows = [tuple(row) for row in conn.execute(
        "SELECT lifecycle,source,replacement_source_event_id,tombstone_id "
        "FROM source_lifecycle_sources WHERE source=? AND source_event_id=? "
        "UNION ALL SELECT lifecycle,replacement_source,replacement_source_event_id,tombstone_id "
        "FROM source_restore_guards WHERE source=? AND source_event_id=?", identity * 2,
    )]
    if len({(source, event) for state, source, event, _ in rows if state == "superseded"}) > 1:
        raise RestoreError("replacement_conflict")
    state, source, event, tombstone = max(rows, key=lambda row: STATE_ORDER[row[0]],
                                         default=("active", None, None, None))
    return state, source if state == "superseded" else None, event, tombstone


def _next_state(conn, record, states):
    def state_of(key):
        if key not in states:
            states[key] = _stored_state(conn, key)
        return states[key]

    identity = record["source"], record["source_event_id"]
    current = state_of(identity)
    action = record["action"]
    state = ACTIONS[action]
    related = (None, None)
    if action == "supersede":
        replacement = record["replacement"]
        related = replacement["source"], replacement["source_event_id"]
        if current[0] == "tombstoned":
            raise RestoreError("replacement_target_unavailable")
        if current[0] == "superseded" and current[1:3] != related:
            raise RestoreError("replacement_conflict")
        visited = {identity}
        target = related
        while True:
            if target in visited:
                raise RestoreError("replacement_cycle")
            visited.add(target)
            target_state = state_of(target)
            if target_state[0] != "superseded":
                break
            target = target_state[1:3]
        if (state_of(related)[0] != "active"
                or not conn.execute("SELECT 1 FROM main.sqlite_master WHERE name='raw_events' AND type='table'").fetchone()
                or len(conn.execute("SELECT 1 FROM raw_events WHERE source=? AND source_event_id=? LIMIT 2",
                                    related).fetchall()) != 1):
            raise RestoreError("replacement_unavailable")

    if STATE_ORDER[current[0]] > STATE_ORDER[state]:
        return current
    return state, *related, record.get("tombstone_id")


def _apply_record(conn, settings, record):
    identity = record["source"], record["source_event_id"]
    if conn.execute("SELECT 1 FROM main.sqlite_master WHERE name='raw_events' AND type='table'").fetchone():
        rows = conn.execute("SELECT * FROM raw_events WHERE source=? AND source_event_id=? LIMIT 2",
                            identity).fetchall()
        if len(rows) > 1:
            raise RestoreError("ambiguous_raw_identity")
        raw = rows[0] if rows else None
    else:
        raw = None
    state, replacement_source, replacement_event, tombstone = _next_state(conn, record, {})
    deps = Dependencies(conn, raw, identity=identity)
    timestamp = now()
    conn.execute(
        "INSERT INTO source_restore_guards VALUES (?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(source,source_event_id) DO UPDATE SET lifecycle=excluded.lifecycle, "
        "replacement_source=excluded.replacement_source, replacement_source_event_id=excluded.replacement_source_event_id, "
        "tombstone_id=excluded.tombstone_id, ledger_id=excluded.ledger_id, epoch=excluded.epoch, seq=excluded.seq, "
        "record_hash=excluded.record_hash",
        (*identity, state, replacement_source, replacement_event, tombstone,
         record["ledger_id"], record["epoch"], int(record["seq"]), record["record_hash"]),
    )
    try:
        deps.discover()
        deps.persist_pipeline_proof()
        affected = deps.documents | deps.works
        conn.executemany("INSERT OR IGNORE INTO source_restore_documents VALUES (?,?,?)",
                         ((key, *identity) for key in sorted(affected)))
        if state == "tombstoned":
            if settings.source.get("system") == identity[0]:
                raise RestoreError("source_retained_externally")
            deps.erase(timestamp)
        else:
            deps.retire_pipeline(erase=False)
    except RestoreError:
        raise
    except DependenciesUnproven:
        raise RestoreError("pipeline_dependencies_unproven") from None
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError):
        raise RestoreError("main_store_cleanup_blocked") from None
    conn.execute(
        "INSERT INTO source_restore_receipts VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (int(record["seq"]), *(record[k] for k in _RECORD_RECEIPT_FIELDS), state, len(affected), timestamp),
    )


@contextmanager
def _transaction(conn):
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def _replay(conn, settings, pending, head):
    config = settings.restore
    conn.execute("PRAGMA main.synchronous=FULL")
    if conn.execute("PRAGMA main.journal_mode").fetchone()[0] != "delete":
        raise RestoreError("durable_journal_unavailable")
    conn.execute("PRAGMA main.secure_delete=ON")
    for record in pending:
        with _transaction(conn):
            _require_next(_position(_cursor(conn, config)), record)
            _check_receipt(conn, record, expected=False)
            _apply_record(conn, settings, record)
            _put_cursor(conn, config, int(record["seq"]), record["record_hash"], last=record["seq"] == head["seq"])
    if not pending:
        # Persist the lineage for a signed empty ledger.
        with _transaction(conn):
            _put_cursor(conn, config, 0, GENESIS, last=True)


def apply(settings, bundle, *, confirmation):
    if confirmation != _STOPPED:
        raise RestoreError("confirm_services_stopped")
    head, records = _inputs(settings, bundle)
    # Inspect before even creating maintenance lock files. Once the lock is
    # held, reject changes to that snapshot and plan against SQLite's view.
    journal = _journal(settings)
    with _maintenance_locks(settings, replay=True):
        with _database(settings, journal=journal) as conn:
            cursor, pending = _plan(conn, settings, records, head)
        if pending or cursor is None or journal.mode == "delete":
            with _database(settings, writable=True, journal=journal) as conn:
                if journal.mode != "delete":
                    # Use SQLite's normal shared-memory connection for the
                    # checkpoint. Exclusive WAL mode bypasses the existing
                    # SHM mapping and can strand it after switching to DELETE.
                    if read_head(settings) != head:
                        raise RestoreError("head_changed")
                    _plan(conn, settings, records, head)
                    conn.execute("PRAGMA main.synchronous=FULL")
                    if conn.execute("PRAGMA main.journal_mode=DELETE").fetchone()[0] != "delete":
                        raise RestoreError("durable_journal_unavailable")
                conn.execute("PRAGMA locking_mode=EXCLUSIVE")
                conn.execute("BEGIN EXCLUSIVE")
                conn.rollback()
                if read_head(settings) != head:
                    raise RestoreError("head_changed")
                cursor, pending = _plan(conn, settings, records, head)
                if pending or cursor is None:
                    _replay(conn, settings, pending, head)
        result = status(settings)
    return {"status": "applied", "records_applied": len(pending), "startup": result}


def _plan(conn, settings, records, head):
    _check_schema(conn)
    cursor = _cursor(conn, settings.restore, check_history=True)
    pending = _pending(conn, cursor, records, head)
    if not pending:
        if cursor is not None and cursor["state"] != "ready":
            raise RestoreError("recovery_incomplete")
        if unproven_legacy_pipeline(conn):
            raise RestoreError("pipeline_dependencies_unproven")
    states = {}
    for record in pending:
        identity = record["source"], record["source_event_id"]
        states[identity] = _next_state(conn, record, states)
    return cursor, pending
