"""Offline, stable-identity replay into the Serein main database."""

from contextlib import ExitStack, closing, contextmanager
from contextvars import ContextVar
import sqlite3
from types import SimpleNamespace

from .core.source_state import (
    RAW_LIFECYCLE_TRIGGERS, RESTORE_GUARD_TRIGGERS, STATE_ORDER, ReplacementError,
    check_replacement, remember_replacement, source_replacement,
)
from .core.store import now, restore_schema, restore_v12_schema
from .file_lock import exclusive_lock
from .restore_index import build_sealed_index, check_index_blocker
from .restore_manifest import (
    GENESIS, RestoreError, read_bundle, read_epoch_transition, read_head,
)
from .restore_sqlite import inspect_journal
from .source_dependencies import Dependencies, DependenciesUnproven, unproven_legacy_pipeline
from .source_lifecycle import ACTIONS


_STOPPED = "SERVICES_STOPPED"
_ADMISSION = ContextVar("restore_business_admission", default=None)
_REQUIRED = {
    "source_restore_cursor": "table", "source_restore_receipts": "table",
    "source_restore_guards": "table", "source_restore_documents": "table",
    "source_restore_epoch_transitions": "table", "source_restore_index_generations": "table",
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
        if writable and journal.mode != "delete":
            raise RestoreError("wal_requires_delete_mode")
        uri = journal.path.as_uri() + "?mode=rw" if writable else journal.readonly_uri()
        journal.unchanged()
        with closing(sqlite3.connect(uri, uri=True, timeout=0, isolation_level=None)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys=ON")
            if writable:
                journal.unchanged()
                conn.execute("PRAGMA locking_mode=EXCLUSIVE")
                conn.execute("BEGIN EXCLUSIVE")
                journal.unchanged()
                if conn.execute("PRAGMA main.journal_mode").fetchone()[0] != "delete":
                    raise RestoreError("durable_journal_unavailable")
            else:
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


def _normalize_create_sql(sql, name):
    return sql.replace(f'CREATE TABLE "{name}"', f"CREATE TABLE {name}", 1)


def _expected_v12_ddl():
    expected = {}
    replaced = {"source_restore_receipts", "source_restore_guards"}
    for statement in restore_schema():
        _, marker, definition = statement.partition("CREATE ")
        if marker:
            _, name, *_ = definition.split()
            if name not in replaced:
                expected[name] = marker + definition.strip().rstrip(";")
    renames = {
        "source_restore_receipts_v12": "source_restore_receipts",
        "source_restore_guards_v12": "source_restore_guards",
    }
    for statement in restore_v12_schema():
        _, marker, definition = statement.partition("CREATE ")
        if marker:
            _, name, *_ = definition.split()
            final_name = renames.get(name, name)
            sql = marker + definition.strip().rstrip(";")
            if name in renames:
                sql = sql.replace(f"CREATE TABLE {name}", f"CREATE TABLE {final_name}", 1)
            expected[final_name] = sql
    return expected


def _check_schema(conn):
    if (conn.execute("PRAGMA main.user_version").fetchone()[0] != 12
            or conn.execute("PRAGMA main.application_id").fetchone()[0] != 0x53524E31):
        raise RestoreError("schema_v12_required")
    schema = {row["name"]: row for row in conn.execute("SELECT name,type,sql FROM main.sqlite_master")}
    if any(name not in schema or schema[name]["type"] != kind for name, kind in _REQUIRED.items()):
        raise RestoreError("schema_v12_incomplete")
    for name, expected_sql in _expected_v12_ddl().items():
        entry = schema.get(name)
        if entry is None or _normalize_create_sql(entry["sql"], name) != expected_sql:
            raise RestoreError("schema_v12_incomplete")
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


def _epoch_ranks(conn, lineage, ledger_id, current_epoch):
    rows = conn.execute("SELECT * FROM source_restore_epoch_transitions").fetchall()
    by_to = {}
    for row in rows:
        if (row["lineage"], row["ledger_id"]) != (lineage, ledger_id):
            raise RestoreError("epoch_history_inconsistent")
        if row["from_epoch"] == current_epoch:
            raise RestoreError("epoch_history_inconsistent")
        by_to[row["to_epoch"]] = row
    chain = [current_epoch]
    visited = {current_epoch}
    cursor_epoch = current_epoch
    while cursor_epoch in by_to:
        row = by_to[cursor_epoch]
        prev_epoch = row["from_epoch"]
        if prev_epoch in visited:
            raise RestoreError("epoch_history_inconsistent")
        tip = conn.execute(
            "SELECT seq,record_hash FROM source_restore_receipts WHERE ledger_id=? AND epoch=? ORDER BY seq DESC LIMIT 1",
            (ledger_id, prev_epoch),
        ).fetchone()
        if (tuple(tip) if tip else (0, GENESIS)) != (row["from_final_seq"], row["from_final_hash"]):
            raise RestoreError("cursor_inconsistent")
        count = conn.execute(
            "SELECT count(*) FROM source_restore_receipts WHERE ledger_id=? AND epoch=?",
            (ledger_id, prev_epoch),
        ).fetchone()[0]
        if count != row["from_final_seq"]:
            raise RestoreError("receipt_history_incomplete")
        visited.add(prev_epoch)
        chain.append(prev_epoch)
        cursor_epoch = prev_epoch
    if len(chain) - 1 != len(rows):
        raise RestoreError("epoch_history_inconsistent")
    chain.reverse()
    return {epoch: idx for idx, epoch in enumerate(chain)}


def _cursor(conn, config, *, check_history=False, expected_epoch=None):
    target_epoch = config.epoch if expected_epoch is None else expected_epoch
    row = conn.execute("SELECT * FROM source_restore_cursor WHERE singleton=1").fetchone()
    if row is None:
        if conn.execute("SELECT 1 FROM source_restore_receipts UNION ALL "
                        "SELECT 1 FROM source_restore_guards UNION ALL "
                        "SELECT 1 FROM source_restore_documents UNION ALL "
                        "SELECT 1 FROM source_restore_epoch_transitions UNION ALL "
                        "SELECT 1 FROM source_restore_index_generations LIMIT 1").fetchone():
            raise RestoreError("cursor_inconsistent")
        return None
    if row["lineage"] != config.lineage:
        raise RestoreError("lineage_mismatch")
    if (row["ledger_id"], row["epoch"]) != (config.ledger_id, target_epoch):
        raise RestoreError("ledger_scope_mismatch")
    if row["state"] not in ("ready", "recovering"):
        raise RestoreError("cursor_inconsistent")
    if check_history:
        ranks = _epoch_ranks(conn, config.lineage, config.ledger_id, target_epoch)
        if conn.execute("SELECT 1 FROM source_restore_receipts WHERE ledger_id!=? LIMIT 1",
                        (config.ledger_id,)).fetchone():
            raise RestoreError("cursor_inconsistent")
        receipt_epochs = {
            r[0] for r in conn.execute("SELECT DISTINCT epoch FROM source_restore_receipts")
        }
        if not receipt_epochs.issubset(ranks):
            raise RestoreError("cursor_inconsistent")
        seq, record_hash = _position(row)
        tip = conn.execute(
            "SELECT seq,record_hash FROM source_restore_receipts WHERE ledger_id=? AND epoch=? ORDER BY seq DESC LIMIT 1",
            (config.ledger_id, target_epoch),
        ).fetchone()
        if (tuple(tip) if tip else (0, GENESIS)) != (seq, record_hash):
            raise RestoreError("cursor_inconsistent")
        count = conn.execute("SELECT count(*) FROM source_restore_receipts WHERE ledger_id=? AND epoch=?",
                             (config.ledger_id, target_epoch)).fetchone()[0]
        if count != seq:
            raise RestoreError("receipt_history_incomplete")
        if conn.execute(
            "SELECT 1 FROM source_restore_guards g LEFT JOIN source_restore_receipts r USING(epoch, seq) "
            "WHERE r.seq IS NULL OR (g.source,g.source_event_id,g.ledger_id,g.epoch,g.record_hash,g.lifecycle) "
            "!= (r.source,r.source_event_id,r.ledger_id,r.epoch,r.record_hash,r.result) LIMIT 1"
        ).fetchone() or conn.execute(
            "SELECT 1 FROM source_restore_guards g WHERE NOT EXISTS ("
            "SELECT 1 FROM source_lifecycle_pipeline_proofs p WHERE p.source=g.source "
            "AND p.source_event_id=g.source_event_id AND p.kind='complete') LIMIT 1"
        ).fetchone():
            raise RestoreError("restore_guard_inconsistent")
        for pair in conn.execute(
            "SELECT r.epoch AS r_epoch, r.seq AS r_seq, g.epoch AS g_epoch, g.seq AS g_seq "
            "FROM source_restore_receipts r LEFT JOIN source_restore_guards g USING(source, source_event_id)"
        ):
            if pair["g_seq"] is None or pair["g_epoch"] not in ranks:
                raise RestoreError("restore_guard_inconsistent")
            if (ranks[pair["g_epoch"]], pair["g_seq"]) < (ranks[pair["r_epoch"]], pair["r_seq"]):
                raise RestoreError("restore_guard_inconsistent")
    return row


def _position(cursor):
    return (cursor["applied_seq"], cursor["applied_hash"]) if cursor else (0, GENESIS)


def _head_position(head):
    return int(head["seq"]), head["record_hash"]


def _check_receipt(conn, record, *, expected):
    seq = int(record["seq"])
    receipt = conn.execute(
        "SELECT * FROM source_restore_receipts WHERE epoch=? AND seq=?",
        (record["epoch"], seq),
    ).fetchone()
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


def _index_blocker(settings, conn, cursor=None, *, expected_watermark=None):
    return check_index_blocker(settings, conn, cursor, expected_watermark=expected_watermark)


def _core_readiness(conn, cursor, head):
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
    return None


def _readiness(settings, conn, cursor, head):
    core = _core_readiness(conn, cursor, head)
    if core:
        return core
    return _index_blocker(settings, conn, cursor)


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
        cursor, pending = _plan(conn, settings, records, head)
        expected_watermark = (
            settings.restore.lineage,
            head["ledger_id"],
            head["epoch"],
            int(head["seq"]),
            head["record_hash"],
        )
        blocker = ("pipeline_dependencies_unproven" if unproven_legacy_pipeline(conn)
                   else _index_blocker(settings, conn, cursor, expected_watermark=expected_watermark))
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
    rows = conn.execute(
        "SELECT lifecycle,tombstone_id FROM source_lifecycle_sources WHERE source=? AND source_event_id=? "
        "UNION ALL SELECT lifecycle,tombstone_id FROM source_restore_guards WHERE source=? AND source_event_id=?",
        identity * 2,
    ).fetchall()
    state, tombstone = max(rows, key=lambda row: STATE_ORDER[row[0]], default=("active", None))
    return state, source_replacement(conn, identity), tombstone


def _next_state(conn, record, states):
    def state_of(key):
        if key not in states:
            states[key] = _stored_state(conn, key)
        return states[key]

    def is_active(key):
        return (state_of(key)[0] == "active"
                and conn.execute("SELECT 1 FROM main.sqlite_master WHERE name='raw_events' AND type='table'").fetchone()
                and len(conn.execute("SELECT 1 FROM raw_events WHERE source=? AND source_event_id=? LIMIT 2",
                                     key).fetchall()) == 1)

    identity = record["source"], record["source_event_id"]
    action = record["action"]
    state = ACTIONS[action]
    try:
        current = state_of(identity)
        edge = current[1]
        if action == "supersede":
            replacement = record["replacement"]
            related = replacement["source"], replacement["source_event_id"]
            if current[0] == "tombstoned" and edge is None:
                raise RestoreError("replacement_target_unavailable")
            check_replacement(identity, related, edge, edge_of=lambda key: state_of(key)[1], is_active=is_active)
            edge = related
    except ReplacementError as exc:
        raise RestoreError(str(exc)) from None

    if STATE_ORDER[current[0]] > STATE_ORDER[state]:
        return current
    return state, edge, record.get("tombstone_id")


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
    state, edge, tombstone = _next_state(conn, record, {})
    erase = state == "tombstoned"
    deps = Dependencies(conn, raw, identity=identity)
    timestamp = now()
    try:
        deps.discover()
        deps.persist_pipeline_proof(erase=erase)
        if erase:
            if settings.source.get("system") == identity[0]:
                raise RestoreError("source_retained_externally")
            deps.erase(timestamp)
        else:
            deps.retire_pipeline(erase=False)
    except RestoreError:
        raise
    except DependenciesUnproven as exc:
        raise RestoreError(str(exc)) from None
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError):
        raise RestoreError("main_store_cleanup_blocked") from None

    if edge is not None:
        remember_replacement(conn, identity, edge)
    replacement = edge if state == "superseded" else (None, None)
    conn.execute(
        "INSERT INTO source_restore_guards VALUES (?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(source,source_event_id) DO UPDATE SET lifecycle=excluded.lifecycle, "
        "replacement_source=excluded.replacement_source, replacement_source_event_id=excluded.replacement_source_event_id, "
        "tombstone_id=excluded.tombstone_id, ledger_id=excluded.ledger_id, epoch=excluded.epoch, seq=excluded.seq, "
        "record_hash=excluded.record_hash",
        (*identity, state, *replacement, tombstone,
         record["ledger_id"], record["epoch"], int(record["seq"]), record["record_hash"]),
    )
    affected = deps.documents | deps.works
    conn.executemany("INSERT OR IGNORE INTO source_restore_documents VALUES (?,?,?)",
                     ((key, *identity) for key in sorted(affected)))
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
                if read_head(settings) != head:
                    raise RestoreError("head_changed")
                cursor, pending = _plan(conn, settings, records, head)
                # In DELETE mode this connection retains its exclusive
                # SQLite lock between the per-record transactions.
                conn.rollback()
                journal.unchanged()
                if pending or cursor is None:
                    _replay(conn, settings, pending, head)
        result = status(settings)
    return {"status": "applied", "records_applied": len(pending), "startup": result}


def _check_transition_preconditions(conn, config, cert):
    _check_schema(conn)
    cursor = _cursor(conn, config, check_history=True, expected_epoch=cert["from_epoch"])
    if cursor is None:
        raise RestoreError("cursor_missing")
    if cursor["state"] != "ready":
        raise RestoreError("recovery_incomplete")
    seq, record_hash = _position(cursor)
    final_seq, final_hash = int(cert["from_final_seq"]), cert["from_final_hash"]
    if seq < final_seq:
        raise RestoreError("cursor_behind_head")
    if seq > final_seq:
        raise RestoreError("head_behind_cursor")
    if record_hash != final_hash:
        raise RestoreError("ledger_fork")
    if unproven_legacy_pipeline(conn):
        raise RestoreError("pipeline_dependencies_unproven")
    to_epoch = cert["to_epoch"]
    if conn.execute(
        "SELECT 1 FROM source_restore_epoch_transitions WHERE from_epoch=? OR to_epoch=? "
        "UNION ALL SELECT 1 FROM source_restore_receipts WHERE epoch=? LIMIT 1",
        (to_epoch, to_epoch, to_epoch),
    ).fetchone():
        raise RestoreError("epoch_already_used")
    return cursor


def transition_epoch(settings, certificate, *, confirmation):
    if confirmation != _STOPPED:
        raise RestoreError("confirm_services_stopped")
    config = _config(settings)
    cert, cert_sha256 = read_epoch_transition(certificate, config)
    journal = _journal(settings)
    with _maintenance_locks(settings, replay=True):
        with _database(settings, journal=journal) as conn:
            _check_transition_preconditions(conn, config, cert)
        with _database(settings, writable=True, journal=journal) as conn:
            rechecked, rechecked_sha = read_epoch_transition(certificate, config)
            if (rechecked, rechecked_sha) != (cert, cert_sha256):
                raise RestoreError("transition_changed")
            _check_transition_preconditions(conn, config, cert)
            conn.rollback()
            journal.unchanged()
            conn.execute("PRAGMA main.synchronous=FULL")
            if conn.execute("PRAGMA main.journal_mode").fetchone()[0] != "delete":
                raise RestoreError("durable_journal_unavailable")
            conn.execute("PRAGMA main.secure_delete=ON")
            timestamp = now()
            with _transaction(conn):
                _check_transition_preconditions(conn, config, cert)
                conn.execute(
                    "INSERT INTO source_restore_epoch_transitions VALUES (?,?,?,?,?,?,?,?,?)",
                    (
                        cert["from_epoch"],
                        cert["to_epoch"],
                        cert["lineage"],
                        cert["ledger_id"],
                        int(cert["from_final_seq"]),
                        cert["from_final_hash"],
                        cert_sha256,
                        cert["key_id"],
                        timestamp,
                    ),
                )
                updated = conn.execute(
                    "UPDATE source_restore_cursor SET epoch=?, applied_seq=0, applied_hash=?, "
                    "state='ready', updated_at=? "
                    "WHERE singleton=1 AND lineage=? AND ledger_id=? AND epoch=? "
                    "AND applied_seq=? AND applied_hash=?",
                    (
                        cert["to_epoch"],
                        GENESIS,
                        timestamp,
                        cert["lineage"],
                        cert["ledger_id"],
                        cert["from_epoch"],
                        int(cert["from_final_seq"]),
                        cert["from_final_hash"],
                    ),
                )
                if updated.rowcount != 1:
                    raise RestoreError("cursor_inconsistent")
        result = status(settings)
    return {
        "status": "transitioned",
        "lineage": cert["lineage"],
        "ledger_id": cert["ledger_id"],
        "from_epoch": cert["from_epoch"],
        "to_epoch": cert["to_epoch"],
        "from_final_seq": cert["from_final_seq"],
        "from_final_hash": cert["from_final_hash"],
        "certificate_sha256": cert_sha256,
        "startup": result,
    }


def rebuild_index(settings, *, confirmation):
    if confirmation != _STOPPED:
        raise RestoreError("confirm_services_stopped")
    config = _config(settings)
    if settings.index is None:
        raise RestoreError("index_not_configured")
    head = read_head(settings)
    journal = _journal(settings)
    with _maintenance_locks(settings, replay=True):
        with _database(settings, journal=journal) as conn:
            _check_schema(conn)
            cursor = _cursor(conn, config, check_history=True)
            core = _core_readiness(conn, cursor, head)
            if core:
                raise RestoreError(core)
        with _database(settings, writable=True, journal=journal) as conn:
            if read_head(settings) != head:
                raise RestoreError("head_changed")
            _check_schema(conn)
            cursor = _cursor(conn, config, check_history=True)
            core = _core_readiness(conn, cursor, head)
            if core:
                raise RestoreError(core)
            built = build_sealed_index(settings, conn, cursor)
            conn.rollback()
            journal.unchanged()
            conn.execute("PRAGMA main.synchronous=FULL")
            if conn.execute("PRAGMA main.journal_mode").fetchone()[0] != "delete":
                raise RestoreError("durable_journal_unavailable")
            conn.execute("PRAGMA main.secure_delete=ON")
            with _transaction(conn):
                cursor = _cursor(conn, config, check_history=True)
                core = _core_readiness(conn, cursor, head)
                if core:
                    raise RestoreError(core)
                conn.execute(
                    "INSERT OR REPLACE INTO source_restore_index_generations VALUES (1,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        built["generation_id"],
                        cursor["lineage"],
                        cursor["ledger_id"],
                        cursor["epoch"],
                        cursor["applied_seq"],
                        cursor["applied_hash"],
                        built["manifest_sha256"],
                        built["index_filename"],
                        built["index_sha256"],
                        built["index_size_bytes"],
                        now(),
                    ),
                )
        result = status(settings)
    return {
        "status": "rebuilt",
        "generation_id": built["generation_id"],
        "index_sha256": built["index_sha256"],
        "manifest_sha256": built["manifest_sha256"],
        "documents": built["documents"],
        "startup": result,
    }


def _plan(conn, settings, records, head):
    _check_schema(conn)
    cursor = _cursor(conn, settings.restore, check_history=True)
    pending = _pending(conn, cursor, records, head)
    if not pending and cursor is not None and cursor["state"] != "ready":
        raise RestoreError("recovery_incomplete")
    states = {}
    for record in pending:
        identity = record["source"], record["source_event_id"]
        states[identity] = _next_state(conn, record, states)
    return cursor, pending
